"""Runs one plan: start the cluster, load with history, inject faults on a schedule, then stop
the load, heal everything, read every key and check the history.

A plan is JSON:
  name, duration_s (load and faults), warmup_s, seed,
  cluster: overrides of `Cluster` (ping_interval_ms, down_after_ms, primary_lease_ms, groups),
  load: see `workload.start`,
  faults: {interval_s: [min, max], down_s: [min, max], kinds: [...], netem: "delay 100ms ...",
           recovery_timeout_s, sequence: [{kind, group, host, down}, ...] run first, in order},
  metrics_interval_s, status_interval_s, artifact_interval_s, rss_min_window_s,
  rss_warn_percent_per_hour.

Every `artifact_interval_s` (default 600) the events and metrics go to Blob gzipped, and before
the history check the whole history does too, so a controller that dies or a VM deleted early
never takes the run's evidence with it.

`restart_as`: "replica" (default) or "configured", see `Runner.start`.

Fault kinds: kill-primary, kill-replica, stall-replica, kill-coordinator-leader, kill-host,
isolate-host, netem, partition-coordinator-leader (the leader's Raft port cut from the other
coordinators), migrate-slots (`COORDINATOR MOVE` of `faults.migrate_range` from the group that
holds it to the other one, and back the next time), slot-churn (`faults.churn_moves` moves of
`faults.migrate_range`'s pieces to the other group and back, one after another), rebalance-slots
(`faults.rebalance_skew` slots moved to the other group, then `COORDINATOR REBALANCE` evens them
out), restart-all-data (every data node killed at
once, then started again). A kind the backend cannot inject is recorded as skipped.

Schedule: faults are injected only between `faults.start_s` and `faults.stop_s` (seconds after
the load started; default the whole run), `faults.sequence` first, and `faults.at`
([{at_s, kind, ...}]) at fixed times wherever they fall, so a run can keep fault-free windows
at both ends to measure memory and latency without faults.

`restart_as`: "replica" (default), "configured" or "mixed" (each restart picks one at random).

Also per plan: `load.background` (see `background.py`), `history_segment_s` (default 3600),
`log_interval_s` (default 3600: each process's log since the last copy, uploaded),
`check_buckets` (default 1)."""

from __future__ import annotations

import gzip
import json
import random
import re
import signal
import threading
import time
from pathlib import Path

from . import history as checker
from . import report as reporter
from . import workload
from . import primitives, primitives_check, workload
from .backends import Unsupported
from .background import Background
from .cluster import COORDINATOR, Cluster
from .latency import Flusher, Recorder
from .metrics import Collector, node_info
from .resp import ReplyError, Unknown, call_once, key_slot
from .status import Status

# Log levels as tracing prints them, after the colour codes are taken out; a panic message is
# "thread '...' panicked at ...".
ANSI = re.compile(r"\x1b\[[0-9;]*m")
LOG_LEVELS = (("panic", re.compile(r"panicked at")), ("error", re.compile(r"\bERROR\b")), ("warn", re.compile(r"\bWARN\b")))


def probe_key(slots: str) -> str:
    """A key in the group's slot range, for the health check's write."""
    first, last = (int(x) for x in slots.split("-"))
    for n in range(100000):
        key = f"soak:probe:{n}"
        if first <= key_slot(key) <= last:
            return key
    raise ValueError(f"no probe key for slots {slots}")


def _status_fields(reply) -> dict[str, str]:
    """`COORDINATOR STATUS` as a dict: it answers `key value` lines, or a flat key/value array."""
    text = _text(reply)
    fields: dict[str, str] = {}
    words = text.replace("\n", " ").replace("=", " ").split()
    for i in range(len(words) - 1):
        fields.setdefault(words[i], words[i + 1])
    return fields


def _text(reply) -> str:
    """A reply as readable text (bytes decoded, arrays joined)."""
    if isinstance(reply, bytes):
        return reply.decode(errors="replace")
    if isinstance(reply, list):
        return " ".join(_text(item) for item in reply)
    return str(reply)


class Runner:
    def __init__(self, plan: dict, cluster: Cluster, backend, directory: Path, run_id: str, uploader=None, log=print):
        self.plan, self.cluster, self.backend, self.directory = plan, cluster, backend, directory
        self.run_id, self.uploader, self.log = run_id, uploader, log
        self.random = random.Random(plan.get("seed", 1))
        self.down: set[tuple[int, str]] = set()
        self.status = Status(directory, run_id, plan, backend.name, uploader)
        self.events = open(directory / "events.jsonl", "a", buffering=1)
        self.stop_load = threading.Event()
        self.stop_metrics = threading.Event()
        faults = plan.get("faults", {})
        self.recovery_timeout = float(faults.get("recovery_timeout_s", 60))
        self.workers: list = []
        self.background = None
        self.log_since: dict[tuple[int, str], float] = {}
        self.log_offsets: dict[tuple[int, str], int] = {}
        self.log_counts: dict[str, dict[str, int]] = {}
        self.uploaded_segments: set[str] = set()

    # --- cluster state -------------------------------------------------------------------
    def event(self, name: str, **fields) -> None:
        # `mono` is the clock of the history file's `t`, so events and operations line up.
        entry = {"t": round(time.time(), 3), "mono": time.monotonic_ns(), "event": name, **fields}
        self.events.write(json.dumps(entry) + "\n")
        self.log(f"[{time.strftime('%H:%M:%S')}] {name} {fields if fields else ''}")

    def coordinator_primary(self, coordinator: int, group: str) -> int | None:
        try:
            reply = call_once(
                self.cluster.address(coordinator, COORDINATOR),
                "SENTINEL", "get-master-addr-by-name", group,
                password=self.cluster.secret,
            )
        except (OSError, ReplyError, Unknown):
            return None
        if not reply or len(reply) != 2:
            return None
        return self.cluster.host_of(group, f"{reply[0].decode()}:{reply[1].decode()}")

    def primary(self, group: str) -> int | None:
        """The primary every answering coordinator names, if they agree."""
        named = {self.coordinator_primary(c, group) for c in range(len(self.cluster.hosts)) if (c, COORDINATOR) not in self.down}
        named.discard(None)
        return named.pop() if len(named) == 1 else None

    def leader(self) -> int | None:
        leaders = []
        for c in range(len(self.cluster.hosts)):
            info = node_info(self.cluster, c, COORDINATOR)
            if info and info.get("is_leader") == "1":
                leaders.append(c)
        return leaders[0] if len(leaders) == 1 else None

    def healthy(self) -> str | None:
        """None when every process runs, one coordinator leads, the coordinators agree on each
        group's primary, that member reports `replication_role:primary` and every other member
        `replica`. Otherwise the first thing that is not so."""
        for host, role in self.cluster.processes():
            if not self.backend.running(host, role):
                return f"host{host} {role} not running"
        if self.leader() is None:
            return "no single coordinator leader"
        for g in self.cluster.groups:
            primary = self.primary(g.name)
            if primary is None:
                return f"coordinators do not agree on {g.name}'s primary"
            owner = self.cluster.address(primary, g.name)
            first_slot = int(g.slots.split("-")[0]) if g.slots.startswith("0-") else int(g.slots.split("-")[1])
            for host in range(len(self.cluster.hosts)):
                info = node_info(self.cluster, host, g.name)
                role = info.get("replication_role") if info else None
                if role != ("primary" if host == primary else "replica"):
                    return f"host{host} {g.name} reports role {role}"
                advertised = self.slot_owner(host, g.name, first_slot)
                if advertised != owner:
                    return f"host{host} {g.name} names {advertised} for slot {first_slot}, the coordinators {owner}"
            try:
                reply = call_once(owner, "SET", probe_key(g.slots), "1", password=self.cluster.password)
            except (OSError, ReplyError, Unknown) as error:
                reply = str(error)
            if reply != "OK":
                return f"{g.name}'s primary {owner} refuses a write: {reply}"
        return None

    def slot_owner(self, host: int, group: str, slot: int) -> str | None:
        """The primary that member `host` of `group` names for `slot` in `CLUSTER SLOTS`."""
        try:
            ranges = call_once(self.cluster.address(host, group), "CLUSTER", "SLOTS", password=self.cluster.password)
        except (OSError, ReplyError, Unknown):
            return None
        for entry in ranges or []:
            if entry[0] <= slot <= entry[1]:
                return f"{entry[2][0].decode()}:{entry[2][1]}"
        return None

    def wait_healthy(self, timeout: float) -> tuple[bool, float, str]:
        start = time.monotonic()
        reason = "not checked"
        while time.monotonic() - start < timeout:
            reason = self.healthy()
            if reason is None:
                return True, time.monotonic() - start, ""
            time.sleep(0.25)
        return False, time.monotonic() - start, reason

    def start(self, host: int, role: str, restart: bool = True) -> None:
        """Starts a process. With the plan's `restart_as` = "replica" (the default), a data node
        that comes back starts as a replica of its group's agreed primary, as an operator would
        start it after a failover; "configured" starts it in the role its first start had (a
        restarted first primary then starts as a primary)."""
        follow = None
        as_primary = False
        mode = self.plan.get("restart_as", "replica")
        if mode == "mixed":
            mode = self.random.choice(["replica", "configured"])
        if restart and role != COORDINATOR:
            self.event("restart", host=host, role=role, mode=mode)
        if restart and role != COORDINATOR and mode == "replica":
            primary = None
            deadline = time.monotonic() + 10
            while primary is None and time.monotonic() < deadline:
                primary = self.primary(role)
                if primary is None:
                    time.sleep(0.2)
            if primary is not None and primary != host:
                follow = self.cluster.replication_address(primary, role)
            elif primary == host:
                as_primary = True
        self.backend.start(host, role, follow, as_primary)
        self.down.discard((host, role))
        self.collector.restarted(host, role)

    def check_processes(self) -> None:
        """A process that is not running and was not stopped on purpose exited by itself."""
        for host, role in self.cluster.processes():
            if (host, role) not in self.down and not self.backend.running(host, role):
                self.status.problem(f"host{host} {role} exited unexpectedly")
                self.event("unexpected-exit", host=host, role=role)
                self.start(host, role)

    # --- faults ----------------------------------------------------------------------------
    def inject(self, kind: str, group: str | None = None, host: int | None = None, down: float | None = None) -> bool:
        """Injects one fault and heals it; returns False when the backend cannot. `group`,
        `host` and `down` are chosen at random unless given (a plan's `sequence`)."""
        if not self.backend.supports(kind):
            self.event("fault-skipped", kind=kind, reason="backend")
            self.status.fault(kind, injected=False)
            return False
        faults = self.plan.get("faults", {})
        low, high = faults.get("down_s", [2, 8])
        down = self.random.uniform(low, high) if down is None else float(down)
        hosts = list(range(len(self.cluster.hosts)))
        chosen = host
        group = group or self.random.choice(self.cluster.groups).name
        killed: list[tuple[int, str]] = []
        stalled: list[tuple[int, str]] = []
        network_host = None
        if kind in ("kill-primary", "kill-replica", "stall-replica"):
            primary = self.primary(group)
            if primary is None:
                self.event("fault-skipped", kind=kind, reason=f"no agreed primary for {group}")
                self.status.fault(kind, injected=False)
                return False
            if kind == "kill-primary":
                host = primary
            elif chosen is not None and chosen != primary:
                host = chosen
            else:
                host = self.random.choice([h for h in hosts if h != primary])
            (stalled if kind == "stall-replica" else killed).append((host, group))
        elif kind == "kill-coordinator-leader":
            leader = self.leader()
            if leader is None:
                self.event("fault-skipped", kind=kind, reason="no single leader")
                self.status.fault(kind, injected=False)
                return False
            killed.append((leader, COORDINATOR))
        elif kind == "kill-host":
            host = self.random.choice(hosts) if chosen is None else chosen
            killed.extend((host, role) for role in self.cluster.roles())
        elif kind in ("isolate-host", "netem"):
            network_host = self.random.choice(hosts) if chosen is None else chosen
        elif kind == "partition-coordinator-leader":
            network_host = self.leader()
            if network_host is None:
                self.event("fault-skipped", kind=kind, reason="no single leader")
                self.status.fault(kind, injected=False)
                return False
        elif kind == "restart-all-data":
            killed.extend((h, g.name) for h in hosts for g in self.cluster.groups)
        elif kind == "migrate-slots":
            return self.migrate(kind)
        elif kind == "slot-churn":
            return self.churn(kind)
        elif kind == "rebalance-slots":
            return self.rebalance(kind)
        else:
            raise ValueError(f"unknown fault kind {kind}")

        watchdog = int(down + self.recovery_timeout + 60)
        try:
            self.event("fault", kind=kind, group=group, killed=killed, stalled=stalled, host=network_host, down_s=round(down, 2))
            for host, role in killed:
                self.down.add((host, role))
                self.backend.signal(host, role, signal.SIGKILL)
            for host, role in stalled:
                self.backend.signal(host, role, signal.SIGSTOP)
            if kind == "isolate-host":
                self.backend.isolate(network_host, watchdog)
            elif kind == "netem":
                self.backend.netem(network_host, faults.get("netem", "delay 100ms 20ms loss 2%"), watchdog)
            elif kind == "partition-coordinator-leader":
                self.backend.partition_coordinator(network_host, watchdog)
        except Unsupported as error:
            self.event("fault-skipped", kind=kind, reason=str(error))
            self.status.fault(kind, injected=False)
            return False
        started = time.monotonic()
        self.stop_load.wait(down)
        for host, role in stalled:
            self.backend.signal(host, role, signal.SIGCONT)
        if network_host is not None:
            self.backend.heal(network_host)
        if kind == "restart-all-data":
            # Every member of a group is down: the coordinators still name the last primary,
            # which starts first and as the primary, then the others follow it.
            agreed = {g.name: self.primary(g.name) for g in self.cluster.groups}
            killed.sort(key=lambda hr: hr[0] != agreed.get(hr[1]))
        for host, role in killed:
            self.start(host, role)
        ok, took, reason = self.wait_healthy(self.recovery_timeout)
        recovery = time.monotonic() - started
        self.status.fault(kind, injected=True, recovery_s=recovery)
        self.event("healed" if ok else "not-healed", kind=kind, recovery_s=round(recovery, 2), reason=reason)
        if not ok:
            self.status.problem(f"{kind}: the cluster did not recover within {self.recovery_timeout:.0f}s after the heal ({reason})")
        return ok

    def migrate(self, kind: str) -> bool:
        """`COORDINATOR MOVE` of the plan's range to the group that does not hold its first slot
        now (shard 0); healed once every member of both groups names the new owner and the usual
        health check passes."""
        faults = self.plan.get("faults", {})
        first, last = (int(x) for x in faults.get("migrate_range", "4096-4607").split("-"))
        source = self.owner_group(first)
        if source is None or self.leader() is None or self.primary(source) is None:
            self.event("fault-skipped", kind=kind, reason="no single leader or no agreed owner")
            self.status.fault(kind, injected=False)
            return False
        target = next(g.name for g in self.cluster.groups if g.name != source)
        started = time.monotonic()
        self.event("fault", kind=kind, group=target, killed=[], stalled=[], host=None, down_s=0,
                   range=f"{first}-{last}", source=source, target=target)
        ok, reason, took, seen = self.move_range(first, last, target, started + self.recovery_timeout)
        self.event("slot-move", kind=kind, range=f"{first}-{last}", to=target, ok=ok, s=round(took, 2), **seen)
        return self.finish_slot_fault(kind, started, ok, reason if not ok else "", range=f"{first}-{last}")

    def redirects(self) -> dict[str, int]:
        """MOVED and ASK replies the workers' clients followed so far (the official client's
        workers keep their own count and are not included)."""
        clients = [w.client for w in self.workers if hasattr(w.client, "moved")]
        return {"moved": sum(c.moved for c in clients), "ask": sum(c.asked for c in clients),
                "retries": sum(c.retries for c in clients)}

    def owner_group(self, slot: int) -> str | None:
        """The group whose primary the first member names as `slot`'s owner."""
        owner = self.slot_owner(0, self.cluster.groups[0].name, slot)
        for g in self.cluster.groups:
            primary = self.primary(g.name)
            if primary is not None and owner == self.cluster.address(primary, g.name):
                return g.name
        return None

    def move_range(self, first: int, last: int, target: str, deadline: float) -> tuple[bool, str, float, dict]:
        """`COORDINATOR MOVE first last target 0`, then waits until every member of every group
        names the target's primary as the owner of `first` and `last`. Returns (moved, reason,
        seconds, the redirects the clients followed meanwhile)."""
        started = time.monotonic()
        before = self.redirects()
        leader = self.leader()
        if leader is None:
            return False, "no single leader", 0.0, {}
        try:
            reply = call_once(self.cluster.address(leader, COORDINATOR), "COORDINATOR", "MOVE", first, last, target, 0,
                              password=self.cluster.secret)
        except (OSError, ReplyError, Unknown) as error:
            return False, f"MOVE {first}-{last} refused: {error}", 0.0, {}
        groups = [g.name for g in self.cluster.groups]
        while time.monotonic() < deadline and not self.stop_load.is_set():
            primary = self.primary(target)
            owner = self.cluster.address(primary, target) if primary is not None else None
            if owner and all(self.slot_owner(h, g, slot) == owner
                             for h in range(len(self.cluster.hosts)) for g in groups for slot in (first, last)):
                took = time.monotonic() - started
                after = self.redirects()
                seen = {k: after[k] - before[k] for k in after}
                # Clients must have recovered 5 s after the move landed: count the operations
                # that fail or end unknown between 5 s and 7 s after it.
                failed = lambda: self.history.counts["fail"] + self.history.counts["info"]  # noqa: E731
                self.stop_load.wait(5.0)
                late = failed()
                self.stop_load.wait(2.0)
                seen["fails_after_5s"] = failed() - late
                return True, _text(reply), took, seen
            time.sleep(0.25)
        return False, f"MOVE {first}-{last} to {target} did not land", time.monotonic() - started, {}

    def finish_slot_fault(self, kind: str, started: float, ok: bool, reason: str, **fields) -> bool:
        deadline = started + self.recovery_timeout
        if ok:
            ok, _, reason = self.wait_healthy(max(1.0, deadline - time.monotonic()))
        recovery = time.monotonic() - started
        self.status.fault(kind, injected=True, recovery_s=recovery)
        self.event("healed" if ok else "not-healed", kind=kind, recovery_s=round(recovery, 2), reason=reason, **fields)
        if not ok:
            self.status.problem(f"{kind}: not healed within {self.recovery_timeout:.0f}s ({reason})")
        return ok

    def churn(self, kind: str) -> bool:
        """`faults.churn_moves` (default 4) pieces of `faults.migrate_range`, each moved to the
        other group, one after another, then each moved back; healed once the usual health check
        passes. Every move must land within the recovery timeout."""
        faults = self.plan.get("faults", {})
        first, last = (int(x) for x in faults.get("migrate_range", "4096-4607").split("-"))
        pieces = int(faults.get("churn_moves", 4))
        size = (last - first + 1) // pieces
        ranges = [(first + i * size, first + (i + 1) * size - 1 if i + 1 < pieces else last) for i in range(pieces)]
        groups = [g.name for g in self.cluster.groups]
        started = time.monotonic()
        self.event("fault", kind=kind, group=None, killed=[], stalled=[], host=None, down_s=0, ranges=ranges)
        trips, moves = [], []
        for low, high in ranges:
            home = self.owner_group(low)
            if home is None:
                return self.finish_slot_fault(kind, started, False, f"no owner for slot {low}")
            trips.append((low, high, home, next(n for n in groups if n != home)))
        for low, high, home, away in trips + [(l, h, a, hm) for l, h, hm, a in reversed(trips)]:
            # The second half swaps the two: `away` there is the group the range came from.
            ok, reason, took, seen = self.move_range(low, high, away, started + self.recovery_timeout * 2)
            moves.append({"range": f"{low}-{high}", "to": away, "ok": ok, "s": round(took, 2), **seen})
            self.event("slot-move", kind=kind, **moves[-1])
            if not ok:
                return self.finish_slot_fault(kind, started, False, reason, moves=moves)
        return self.finish_slot_fault(kind, started, True, "", moves=moves)

    def rebalance(self, kind: str) -> bool:
        """Moves `faults.rebalance_skew` (default 512) slots at the start of `migrate_range`'s
        owner to the other group, then runs `COORDINATOR REBALANCE` and waits until `rebalance`
        is `done` and every group holds its configured number of slots again."""
        faults = self.plan.get("faults", {})
        first = int(faults.get("migrate_range", "4096-4607").split("-")[0])
        skew = int(faults.get("rebalance_skew", 512))
        groups = [g.name for g in self.cluster.groups]
        home = self.owner_group(first)
        started = time.monotonic()
        self.event("fault", kind=kind, group=None, killed=[], stalled=[], host=None, down_s=0, skew=skew)
        if home is None:
            return self.finish_slot_fault(kind, started, False, f"no owner for slot {first}")
        away = next(n for n in groups if n != home)
        ok, reason, took, seen = self.move_range(first, first + skew - 1, away, started + self.recovery_timeout)
        self.event("slot-move", kind=kind, range=f"{first}-{first + skew - 1}", to=away, ok=ok, s=round(took, 2), **seen)
        if not ok:
            return self.finish_slot_fault(kind, started, False, reason)
        leader = self.leader()
        before = self.redirects()
        try:
            planned = call_once(self.cluster.address(leader, COORDINATOR), "COORDINATOR", "REBALANCE", password=self.cluster.secret)
        except (OSError, ReplyError, Unknown, TypeError) as error:
            return self.finish_slot_fault(kind, started, False, f"REBALANCE refused: {error}")
        status = {}
        deadline = started + self.recovery_timeout * 2
        done = False
        while time.monotonic() < deadline and not self.stop_load.is_set():
            try:
                reply = call_once(self.cluster.address(leader, COORDINATOR), "COORDINATOR", "STATUS", password=self.cluster.secret)
                status = _status_fields(reply)
            except (OSError, ReplyError, Unknown):
                status = {}
            if status.get("rebalance") in ("done", "failed", "cancelled", "stopped"):
                done = status["rebalance"] == "done"
                break
            time.sleep(0.5)
        counts = self.slot_counts()
        want = {g.name: sum(int(b) - int(a) + 1 for a, b in [g.slots.split("-")]) for g in self.cluster.groups}
        balanced = counts == want
        after = self.redirects()
        seen = {k: after[k] - before[k] for k in after}
        reason = "" if done and balanced else f"rebalance={status.get('rebalance')} left={status.get('rebalance_left')} slots={counts} want={want}"
        return self.finish_slot_fault(kind, started, done and balanced, reason, planned=_text(planned),
                                      rebalance_moves=status.get("rebalance_moves"), redirects=seen)

    def slot_counts(self) -> dict[str, int]:
        """Slots each group holds, by its primary's address in the first member's CLUSTER SLOTS."""
        try:
            ranges = call_once(self.cluster.address(0, self.cluster.groups[0].name), "CLUSTER", "SLOTS", password=self.cluster.password)
        except (OSError, ReplyError, Unknown):
            return {}
        counts: dict[str, int] = {}
        by_address = {}
        for g in self.cluster.groups:
            primary = self.primary(g.name)
            if primary is not None:
                by_address[self.cluster.address(primary, g.name)] = g.name
        for entry in ranges or []:
            name = by_address.get(f"{entry[2][0].decode()}:{entry[2][1]}")
            if name:
                counts[name] = counts.get(name, 0) + entry[1] - entry[0] + 1
        return counts

    @staticmethod
    def in_range(slots: str, slot: int) -> bool:
        low, high = (int(x) for x in slots.split("-"))
        return low <= slot <= high

    def collect_logs(self, final: bool = False) -> None:
        """Copies each process's log since the last copy into `logs/`, counts panics, errors
        and warnings, and uploads the logs."""
        directory = self.directory / "logs"
        directory.mkdir(exist_ok=True)
        now = time.time()
        for host, role in self.cluster.processes():
            name = f"host{host}-{role}"
            since = self.log_since.get((host, role), self.status.started - 60)
            try:
                text = self.backend.logs(host, role, since)
            except Exception as error:  # logs are evidence, never a reason to stop the run
                text = f"(log copy failed: {error!r})\n"
            if self.backend.name == "local":
                offset = self.log_offsets.get((host, role), 0)
                self.log_offsets[(host, role)] = len(text)
                text = text[offset:]
            self.log_since[(host, role)] = now
            counts = self.log_counts.setdefault(name, {level: 0 for level, _ in LOG_LEVELS})
            text = ANSI.sub("", text)
            for line in text.splitlines():
                for level, pattern in LOG_LEVELS:
                    if pattern.search(line):
                        counts[level] += 1
                        if level == "panic":
                            self.status.problem(f"{name} logged a panic: {line[:200]}")
                        break
            with open(directory / f"{name}.log", "a") as file:
                file.write(text)
        if final and hasattr(self.backend, "system_log"):
            for host in range(len(self.cluster.hosts)):
                try:
                    text = self.backend.system_log(host, self.status.started - 3600)
                except Exception as error:
                    text = f"(log copy failed: {error!r})\n"
                (directory / f"host{host}-system.log").write_text(text)
        self.status.data["log_counts"] = self.log_counts
        if self.uploader:
            for path in sorted(directory.glob("*.log")):
                self.upload_file(path, f"logs/{path.name}.gz")

    def upload_file(self, path: Path, name: str) -> bool:
        """Gzips `path` to a temporary file in chunks and uploads it as `name`."""
        if not self.uploader or not path.exists():
            return False
        packed = path.with_name(path.name + ".upload.gz")
        with open(path, "rb") as source, gzip.open(packed, "wb", compresslevel=6) as target:
            while chunk := source.read(1 << 20):
                target.write(chunk)
        try:
            ok = self.uploader.put(name, packed.read_bytes(), "application/gzip")
        finally:
            packed.unlink(missing_ok=True)
        self.note_upload(name, ok)
        return ok

    def note_upload(self, name: str, ok: bool) -> None:
        confirmed = self.__dict__.setdefault("confirmed", {})
        confirmed[name] = ok

    def missing_uploads(self) -> list[str]:
        """Files of the run whose last upload did not succeed, retried once more here; empty
        means Blob holds everything (the condition for deleting the VMs)."""
        if not self.uploader:
            return ["(no upload configured)"]
        self.upload_segments(include_current=True)
        names = ["events.jsonl", "metrics.jsonl", "hosts.jsonl", "info.jsonl", "latency.jsonl", "findings.jsonl",
                 *sorted(p.name for p in self.directory.glob("background-latency-*.jsonl"))]
        for name in names:
            if not self.__dict__.get("confirmed", {}).get(name + ".gz") and (self.directory / name).exists():
                self.upload(name)
        for name in ("check.json", "report.json", "report.md"):
            if not self.__dict__.get("confirmed", {}).get(name) and (self.directory / name).exists():
                self.upload(name)
        return sorted(n for n, ok in self.__dict__.get("confirmed", {}).items() if not ok)

    def upload_segments(self, include_current: bool = False) -> None:
        """Uploads every closed history segment not uploaded yet (and the open one at the end)."""
        paths = self.history.paths()
        if not include_current:
            paths = [p for p in paths if p != self.history.path]
        for path in paths:
            if path.name in self.uploaded_segments:
                continue
            if self.upload_file(path, path.name + ".gz") and path != self.history.path:
                self.uploaded_segments.add(path.name)

    # --- the run ---------------------------------------------------------------------------
    def save_status(self, phase: str | None = None) -> None:
        if phase:
            self.status.data["phase"] = phase
        self.status.data["operations"] = dict(self.history.counts)
        self.status.data["redirects"] = self.redirects()
        window = float(self.plan.get("rss_min_window_s", 1800))
        slopes = self.collector.rss_slopes(window)
        charged = self.collector.charged_slopes(window)
        self.status.data["rss_slope_percent_per_hour"] = slopes
        self.status.data["charged_slope_percent_per_hour"] = charged
        self.status.data["anon_slope_kib_per_hour"] = self.collector.anon_slopes_kib(window)
        self.status.data["metric_gap_fraction"] = self.collector.gap_fraction()
        self.status.data["latency_last_minute"] = dict(self.latency.last)
        if self.background is not None:
            self.status.data["background_processes_alive"] = self.background.alive()
        limit = float(self.plan.get("rss_warn_percent_per_hour", 1.0))
        for name, slope in slopes.items():
            if slope > limit and self.status.data["phase"] in ("load", "final"):
                data = f", data {charged[name]:.2f}%/h" if name in charged else ""
                self.status.problem(f"{name}: RSS grows {slope:.2f}%/h{data}", severity="warn")
        self.status.save()

    def upload(self, *names: str) -> None:
        """Uploads run files to Blob, `.jsonl` gzipped. A copy is taken first, so the writers keep
        appending while it uploads."""
        if not self.uploader:
            return
        for name in names:
            path = self.directory / name
            if not path.exists():
                continue
            if name.endswith(".jsonl"):
                self.upload_file(path, name + ".gz")
            else:
                self.note_upload(name, self.uploader.put(name, path.read_bytes()))

    def run(self) -> dict:
        plan = self.plan
        self.history = workload.History(self.directory)
        self.latency = Recorder(self.directory / "latency.jsonl", source="checked")
        self.collector = Collector(self.cluster, self.backend, self.directory / "metrics.jsonl",
                                   float(plan.get("metrics_interval_s", 10)), self.stop_metrics,
                                   int(plan.get("full_info_every", 6)), lambda: set(self.down))
        self.status.data["cluster"] = self.cluster.public()
        try:
            self.status.save()
            self.event("deploy")
            self.backend.deploy()
            for host, role in self.cluster.processes():
                if role != COORDINATOR:
                    self.start(host, role, restart=False)
            for host in range(len(self.cluster.hosts)):
                self.start(host, COORDINATOR, restart=False)
            ok, took, reason = self.wait_healthy(float(plan.get("startup_timeout_s", 90)))
            if not ok:
                self.status.problem(f"the cluster did not start: {reason}")
                self.save_status("failed")
                return self.status.data
            self.event("cluster-up", seconds=round(took, 2))
            background = plan.get("load", {}).get("background")
            if background:
                # Forked before any other thread of this process starts.
                self.background = Background(self.cluster.seeds(), self.cluster.password, background, self.directory)
                self.background.start()
                self.event("background-started", processes=len(self.background.processes))
            self.collector.start()
            Flusher(self.latency, self.stop_metrics).start()
            self.workers = workers = workload.start(self.history, self.cluster.seeds(), self.cluster.password,
                                     plan.get("load", {}), self.stop_load, self.run_id.replace("-", ""), self.latency)
            workers += primitives.start(self.history, self.cluster.seeds(), self.cluster.password,
                                        plan.get("load", {}), self.stop_load, self.run_id.replace("-", ""))
            self.save_status("warmup")
            self.stop_load.wait(float(plan.get("warmup_s", 10)))
            self.save_status("load")
            self.fault_loop()
            self.stop_load.set()
            for worker in workers:
                worker.join(timeout=30)
            if self.background is not None:
                self.background.stop()
                self.event("background-stopped")
            self.final()
        except KeyboardInterrupt:
            self.status.problem("interrupted", severity="warn")
            self.stop_load.set()
            self.save_status("interrupted")
        except Exception as error:
            self.status.problem(f"controller error: {error!r}")
            self.stop_load.set()
            self.save_status("failed")
            raise
        finally:
            self.stop_load.set()
            if self.background is not None:
                self.background.stop()
            self.stop_metrics.set()
            self.backend.stop_all()
            self.history.close()
            self.events.close()
        return self.status.data

    def fault_loop(self) -> None:
        plan = self.plan
        faults = plan.get("faults", {})
        kinds = faults.get("kinds", [])
        low, high = faults.get("interval_s", [60, 120])
        end = time.monotonic() + float(plan.get("duration_s", 60))
        status_every = float(plan.get("status_interval_s", 60))
        next_status = time.monotonic() + status_every
        artifacts_every = float(plan.get("artifact_interval_s", 600))
        next_artifacts = time.monotonic() + artifacts_every
        load_start = time.monotonic()
        self.event("load-start", fault_start_s=float(faults.get("start_s", 0)),
                   fault_stop_s=float(faults.get("stop_s", plan.get("duration_s", 60))))
        window_start = load_start + float(faults.get("start_s", 0))
        window_stop = load_start + float(faults.get("stop_s", plan.get("duration_s", 60)))
        next_fault = max(time.monotonic(), window_start) + self.random.uniform(low, high)
        sequence = list(faults.get("sequence", []))
        fixed = sorted((dict(step) for step in faults.get("at", [])), key=lambda step: step["at_s"])
        segment_every = float(plan.get("history_segment_s", 3600))
        next_segment = time.monotonic() + segment_every
        logs_every = float(plan.get("log_interval_s", 3600))
        next_logs = time.monotonic() + logs_every
        stopped = False
        while time.monotonic() < end:
            self.check_processes()
            now = time.monotonic()
            step = None
            if fixed and now >= load_start + fixed[0]["at_s"]:
                step = fixed.pop(0)
                step.pop("at_s")
            elif (sequence or kinds) and window_start <= now < window_stop and now >= next_fault:
                step = sequence.pop(0) if sequence else {"kind": self.random.choice(kinds)}
            if step is not None and not stopped:
                if not self.inject(**step) and self.status.data["verdict"] == "fail":
                    self.event("faults-stopped", reason="the cluster did not recover")
                    kinds, sequence, fixed, stopped = [], [], [], True
                next_fault = time.monotonic() + self.random.uniform(low, high)
            if time.monotonic() >= next_segment:
                self.history.rotate()
                self.upload_segments()
                next_segment = time.monotonic() + segment_every
            if time.monotonic() >= next_logs:
                self.collect_logs()
                next_logs = time.monotonic() + logs_every
            if time.monotonic() >= next_status:
                self.history.flush()
                self.save_status()
                next_status = time.monotonic() + status_every
            if time.monotonic() >= next_artifacts:
                self.events.flush()
                self.upload("events.jsonl", "metrics.jsonl", "hosts.jsonl", "info.jsonl", "latency.jsonl",
                            *sorted(p.name for p in self.directory.glob("background-latency-*.jsonl")))
                next_artifacts = time.monotonic() + artifacts_every
            time.sleep(0.5)

    def final(self) -> None:
        self.event("load-stop")
        self.save_status("final")
        for host in range(len(self.cluster.hosts)):
            self.backend.heal(host)
        for host, role in list(self.down):
            self.start(host, role)
        ok, _, reason = self.wait_healthy(self.recovery_timeout)
        if not ok:
            self.status.problem(f"the cluster was not healthy before the final reads: {reason}")
        unread = workload.final_reads(self.history, self.cluster.seeds(), self.cluster.password)
        if self.plan.get("load", {}).get("primitives"):
            unread += primitives.final_reads(self.history, self.cluster.seeds(), self.cluster.password)
        self.event("final-reads", unread=unread)
        self.events.flush()
        # The evidence goes out before the check, which is the slowest step and the one most
        # likely to run out of memory on a long history.
        self.save_status("uploading")
        self.history.flush()
        self.latency.flush(final=True)
        self.collect_logs(final=True)
        self.upload_segments(include_current=True)
        self.upload("events.jsonl", "metrics.jsonl", "hosts.jsonl", "info.jsonl", "latency.jsonl",
                    *sorted(p.name for p in self.directory.glob("background-latency-*.jsonl")))
        self.save_status("checking")
        started = time.monotonic()
        try:
            result = checker.check_files(self.history.paths(), int(self.plan.get("check_buckets", 1)), self.directory)
        except MemoryError:
            self.status.problem("the history check ran out of memory; run `run.py check` on the uploaded history")
            self.save_status("done")
            return
        result["attribution"] = checker.attribute(result, checker.fault_windows(self.directory / "events.jsonl"))
        findings = result.pop("findings", [])
        if self.plan.get("load", {}).get("primitives"):
            extra = primitives_check.check_history(self.history.paths())
            (self.directory / "check-primitives.json").write_text(json.dumps(extra, indent=2))
            result["problems"] += [f"primitives: {text}" for text in extra["problems"]]
            result["primitives"] = extra
            order = ("ok", "warn", "fail")
            if order.index(extra["verdict"]) > order.index(result["verdict"]):
                result["verdict"] = extra["verdict"]
            self.upload("check-primitives.json")
        self.event("checked", seconds=round(time.monotonic() - started, 1), operations=result["operations"])
        (self.directory / "check.json").write_text(json.dumps(result, indent=2))
        with open(self.directory / "findings.jsonl", "w") as file:
            for finding in findings:
                file.write(json.dumps(finding) + "\n")
        self.status.data["check"] = {k: result[k] for k in ("verdict", "problems", "operations")}
        self.status.data["check"]["profiles"] = result["profiles"]
        self.status.data["check"]["attribution"] = result["attribution"]
        for profile, counts in result["attribution"].items():
            for count, slot in counts.items():
                if slot["unexplained"]:
                    # A finding no injected fault explains is a defect in every profile.
                    self.status.problem(f"{profile}: {slot['unexplained']} {count} outside every fault window")
        self.status.raise_verdict(result["verdict"])
        for problem in result["problems"]:
            self.status.problem(problem, severity=result["verdict"] if result["verdict"] != "ok" else "warn")
        self.save_status("reporting")
        try:
            report = reporter.write(self.directory, float(self.plan.get("report_settle_s", 3600)))
            self.status.data["report"] = {"verdict": report["verdict"],
                                          "criteria": {r["id"]: r["status"] for r in report["criteria"]}}
        except Exception as error:  # the report is derived; the evidence is already uploaded
            self.status.problem(f"the report failed: {error!r}", severity="warn")
        self.upload("check.json", "events.jsonl", "findings.jsonl", "report.json", "report.md")
        self.save_status("done")
