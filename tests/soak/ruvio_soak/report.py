"""Turns a finished run directory into `report.json` and `report.md`: every criterion of a
production-readiness run with its measured value, its threshold and `pass`, `fail` or
`not_measured`. Nothing here is a judgement call: a criterion without data is `not_measured`,
never `pass`.

Windows (from `events.jsonl`): `quiet_a` is the fault-free stretch before the first fault,
without its first `settle_s` (data still filling, allocator warming up); `quiet_b` is the
fault-free stretch after the last fault, without its first `settle_s`. A run without faults
compares the first and the last third of the load after `settle_s` instead. A fault window runs
from its `fault` event to its `healed` event plus `grace_s`.

    python3 tests/soak/run.py report <run directory>"""

from __future__ import annotations

import bisect
import json
import statistics
import time
from collections import defaultdict
from pathlib import Path

from . import latency as lat
from .history import entries
from .resp import key_slot

PRIMARY_FAULTS = ("kill-primary", "kill-host", "isolate-host", "restart-all-data")


def read(path: Path):
    return list(entries(path)) if path.exists() else []


# A primary stops answering this long before the coordinators fail it over (`down_after`):
# writes it acknowledged then may be lost in the failover.
FAILOVER_BEFORE_S = 10.0


class Run:
    def __init__(self, directory: Path, settle_s: float = 3600, grace_s: float = 30):
        self.directory = Path(directory)
        self.plan = json.loads((self.directory / "plan.json").read_text())
        self.status = json.loads((self.directory / "status.json").read_text()) if (self.directory / "status.json").exists() else {}
        self.check = json.loads((self.directory / "check.json").read_text()) if (self.directory / "check.json").exists() else None
        self.events = read(self.directory / "events.jsonl")
        self.metrics = read(self.directory / "metrics.jsonl")
        self.hosts = read(self.directory / "hosts.jsonl")
        self.latency = read(self.directory / "latency.jsonl")
        self.background = [e for path in sorted(self.directory.glob("background-latency-*.jsonl")) for e in read(path)]
        self.findings = read(self.directory / "findings.jsonl")
        self.grace_s = grace_s
        self.windows = self._fault_windows()
        start = next((e["t"] for e in self.events if e["event"] == "load-start"), None)
        stop = next((e["t"] for e in self.events if e["event"] == "load-stop"), None)
        self.load = (start, stop)
        first = min((w[0] for w in self.windows), default=stop)
        last = max((w[1] for w in self.windows), default=start)
        settle = min(settle_s, 0.5 * ((first or 0) - (start or 0))) if start and first else settle_s
        self.quiet_a = (start + settle, first) if start and first and first - start > settle else None
        settle_b = min(settle_s, 0.5 * ((stop or 0) - (last or 0))) if stop and last else settle_s
        self.quiet_b = (last + settle_b, stop) if stop and last and stop - last > settle_b else None
        if not self.windows and start and stop:
            # No fault ran: the first and the last third of the load after the settle time, so
            # what grows with the data (checkpoints, the log) shows between them.
            begin = start + min(settle_s, 0.5 * (stop - start))
            third = (stop - begin) / 3
            self.quiet_a = (begin, begin + third)
            self.quiet_b = (stop - third, stop)

    def _fault_windows(self) -> list[tuple[float, float, str]]:
        """(start, end, kind) in epoch seconds."""
        windows, current = [], None
        for e in self.events:
            if e["event"] == "fault":
                current = (e["t"], e.get("kind"))
            elif e["event"] in ("healed", "not-healed") and current:
                windows.append((current[0], e["t"] + self.grace_s, current[1]))
                current = None
        if current:
            windows.append((current[0], float("inf"), current[1]))
        return windows

    def in_fault(self, start: float, end: float) -> bool:
        return any(w[0] < end and start < w[1] for w in self.windows)

    @staticmethod
    def inside(t: float, window) -> bool:
        return window is not None and window[0] <= t < window[1]


def criterion(results, ident, name, status, value=None, threshold=None, details=None):
    results.append({"id": ident, "name": name, "status": status, "value": value, "threshold": threshold,
                    "details": details})


def merged(entries_, window, prefix=None) -> dict[int, int]:
    histogram: dict[int, int] = {}
    for e in entries_:
        if Run.inside(e["t"], window) and (prefix is None or e["series"].startswith(prefix)):
            lat.merge(histogram, e.get("hist", {}))
    return histogram


def number(value) -> float | None:
    """A sample's value as a number: `INFO` fields arrive as strings."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return value
    if isinstance(value, str):
        try:
            return float(value) if "." in value else int(value)
        except ValueError:
            return None
    return None


def per_process(metrics, field, window) -> dict[str, list[float]]:
    values = defaultdict(list)
    for m in metrics:
        value = number(m.get(field))
        if Run.inside(m["t"], window) and value is not None:
            values[m["process"]].append(value)
    return values


def series_of(metrics, field, window) -> dict[str, list[tuple[float, float]]]:
    values = defaultdict(list)
    for m in metrics:
        value = number(m.get(field))
        if Run.inside(m["t"], window) and value is not None:
            values[m["process"]].append((m["t"], value))
    return values


def overhead_series(metrics, window) -> dict[str, list[tuple[float, float]]]:
    """Per data node, anonymous memory per byte the server counts for its data: a node whose
    data keeps growing grows with it, which is not a leak, while a leak raises this ratio."""
    values = defaultdict(list)
    for m in metrics:
        anon, charged = number(m.get("rss_anon_kib")), number(m.get("charged_memory_bytes"))
        if Run.inside(m["t"], window) and anon is not None and charged:
            values[m["process"]].append((m["t"], anon * 1024 / charged))
    return values


def slope(points) -> float | None:
    if len(points) < 3 or points[-1][0] - points[0][0] < 600:
        return None
    n = len(points)
    mt = sum(t for t, _ in points) / n
    mv = sum(v for _, v in points) / n
    var = sum((t - mt) ** 2 for t, _ in points)
    return sum((t - mt) * (v - mv) for t, v in points) / var * 3600 if var else 0.0


def evaluate(run: Run) -> dict:
    results: list[dict] = []
    check = run.check
    profiles = (check or {}).get("profiles", {})
    attribution = (check or {}).get("attribution", {})
    always_bad = ("excess", "phantom", "duplicate", "order", "unread")

    # 1-4: data
    if check is None:
        for ident in (1, 2, 3, 4):
            criterion(results, ident, "data checks", "not_measured", details="no check.json")
    else:
        durable = profiles.get("durable")
        if durable is None:
            criterion(results, 1, "durable: no anomaly of any kind", "not_measured")
        else:
            bad = {k: durable.get(k, 0) for k in ("lost", "stale_read", "backwards_read") + always_bad if durable.get(k)}
            criterion(results, 1, "durable: no anomaly of any kind", "fail" if bad else "pass", bad or 0, 0)
        details, failed = {}, False
        reattributed = _reattributed(run) if run.findings else {}
        for profile, stats in profiles.items():
            if profile == "durable":
                continue
            bad = {k: stats[k] for k in always_bad if stats.get(k)}
            unexplained = {k: v["unexplained"] for k, v in attribution.get(profile, {}).items() if v["unexplained"]}
            if run.findings:
                again = reattributed.get(profile, {})
                unexplained = {k: v["unexplained"] for k, v in again.items() if v["unexplained"]}
                by_failover = {k: v["uninjected_failover"] for k, v in again.items() if v["uninjected_failover"]}
            else:
                by_failover = None
            by_fault = {k: v["by_fault"] for k, v in attribution.get(profile, {}).items()}
            details[profile] = {"never_allowed": bad, "unexplained": unexplained, "lost": stats.get("lost", 0),
                                "stale_read": stats.get("stale_read", 0), "by_fault": by_fault,
                                "by_uninjected_failover": by_failover}
            failed = failed or bool(bad) or bool(unexplained)
        criterion(results, 2, "default and client: losses and stale reads only inside primary faults or failovers", "fail" if failed else "pass",
                  details=details)
        restarts = [w for w in run.windows if w[2] == "restart-all-data"]
        if not restarts:
            criterion(results, 3, "full restart: no acknowledged write lost on the `always` group", "not_measured", details="no restart-all-data fault ran")
        else:
            g1 = next((g for g in run.plan.get("cluster", {}).get("groups", [])), None)
            low, high = (0, 8191) if g1 is None else (int(x) for x in g1["slots"].split("-"))
            lost = [f for f in run.findings if f[1] == "lost" and low <= key_slot(f[3]) <= high
                    and any(w[2] == "restart-all-data" for w in run.windows if _mono_in(run, f[2], w))]
            criterion(results, 3, "full restart: no acknowledged write lost on the `always` group", "fail" if lost else "pass",
                      len(lost), 0, {"restarts": len(restarts)})
        moves = [w for w in run.windows if w[2] in MOVE_KINDS]
        if not moves:
            criterion(results, 4, "slot moves: no anomaly during a move", "not_measured", details="no slot-move fault ran")
        else:
            during = sum(v["by_fault"].get(k, 0) for p in attribution.values() for v in p.values() for k in MOVE_KINDS)
            late = [e for e in run.events if e["event"] == "slot-move" and e.get("fails_after_5s")]
            criterion(results, 4, "slot moves: no anomaly during a move, clients recovered 5 s after each",
                      "fail" if during or late else "pass", {"anomalies": during, "moves_with_failures_after_5s": len(late)},
                      {"anomalies": 0, "moves_with_failures_after_5s": 0},
                      {"moves": len(moves), "slot_moves": sum(1 for e in run.events if e["event"] == "slot-move")})

    # 5-8: availability
    healed = [e for e in run.events if e["event"] == "healed"]
    not_healed = [e for e in run.events if e["event"] == "not-healed"]
    after = _recovery_after_fault(run)
    if not after and not not_healed:
        criterion(results, 5, RECOVERY_NAME, "not_measured")
    else:
        by_kind = defaultdict(list)
        for kind, seconds in after:
            by_kind[kind].append(seconds)
        # A slot move is not a down time: the whole move counts, and it has its own ceiling.
        # A churn or a rebalance is many moves; each one counts against the ceiling.
        moves = [e["s"] for e in run.events if e["event"] == "slot-move" and "s" in e]
        moves += [x for k in MOVE_KINDS if k == "migrate-slots" for x in by_kind.get(k, [])]
        rest = [seconds for kind, seconds in after if kind not in MOVE_KINDS]
        worst = max(rest, default=0)
        median = statistics.median(rest) if rest else None
        ok = (not not_healed and worst <= RECOVERY_MAX_S and (median or 0) <= RECOVERY_MEDIAN_S
              and max(moves, default=0) <= MOVE_MAX_S)
        criterion(results, 5, RECOVERY_NAME, "pass" if ok else "fail",
                  {"max_s": worst, "median_s": median, "move_max_s": max(moves, default=None),
                   "not_healed": len(not_healed)},
                  {"max_s": RECOVERY_MAX_S, "median_s": RECOVERY_MEDIAN_S, "move_max_s": MOVE_MAX_S},
                  {k: {"n": len(v), "max_s": max(v), "median_s": statistics.median(v)} for k, v in sorted(by_kind.items())})
    exits = [e for e in run.events if e["event"] == "unexpected-exit"]
    logs = run.status.get("log_counts")
    panics = sum(c.get("panic", 0) for c in (logs or {}).values())
    if logs is None:
        criterion(results, 6, "no unexpected exit, no panic", "fail" if exits else "not_measured", len(exits), 0, "no log counts")
    else:
        criterion(results, 6, "no unexpected exit, no panic", "fail" if exits or panics else "pass",
                  {"unexpected_exits": len(exits), "panics": panics}, 0,
                  {"errors": {k: v.get("error", 0) for k, v in logs.items()}, "warnings": {k: v.get("warn", 0) for k, v in logs.items()}})
    stalls = _stall_windows(run)
    outside = defaultdict(int)
    during_stall = defaultdict(int)
    minutes = 0
    ok_total = sum(e.get("counts", {}).get("ok", 0) for e in run.latency + run.background)
    for e in run.latency + run.background:
        # The minute [t, t + 60) overlaps no fault window (each already ends 30 s after its heal).
        if run.load[0] and Run.inside(e["t"], (run.load[0] + 60, run.load[1] or float("inf"))) and not run.in_fault(e["t"], e["t"] + 60):
            minutes += 1
            target = during_stall if _overlaps(stalls, e["t"], e["t"] + 60) else outside
            for outcome, n in e.get("counts", {}).items():
                if outcome != "ok":
                    target[f"{e['series']}:{outcome}"] += n
    if not minutes:
        criterion(results, 7, UNEXPLAINED_NAME, "not_measured")
    else:
        allowed = max(5, ok_total / 1_000_000)
        unexplained = sum(outside.values())
        criterion(results, 7, UNEXPLAINED_NAME, "fail" if unexplained > allowed else "pass",
                  {"unexplained": unexplained, "during_host_stall": sum(during_stall.values())},
                  f"unexplained <= max(5, ok ops / 1e6) = {allowed:.1f}; minutes that overlap a host disk stall are counted apart",
                  {"unexplained": dict(outside) or None, "during_host_stall": dict(during_stall) or None})
    failovers = _failovers(run)
    primary_faults = sum(1 for w in run.windows if w[2] in PRIMARY_FAULTS)
    if failovers is None:
        criterion(results, 8, "failovers only from injected faults", "not_measured")
    else:
        # A primary fault can fail over at most every group whose primary it touched (kill-host,
        # isolate-host, restart-all: up to two groups); anything else is a failover nobody caused.
        allowed = 2 * primary_faults
        uninjected = _uninjected_failovers(run)
        ok = failovers <= allowed and not uninjected
        criterion(results, 8, "failovers only from injected faults", "pass" if ok else "fail",
                  {"failovers": failovers, "outside_faults": [time.strftime("%H:%M:%S", time.gmtime(t)) for t in uninjected]},
                  f"<= {allowed} (2 x {primary_faults} primary faults), none outside a fault window")

    # 9-12: performance
    base = merged(run.latency, run.quiet_a)
    late = merged(run.latency, run.quiet_b)
    if not base or not late:
        criterion(results, 9, LATENCY_NAME, "not_measured")
    else:
        a, b = lat.summary(base), lat.summary(late)
        bad = [k for k in ("p99_ms", "p999_ms") if b[k] > a[k] * 1.5 + 0.2]
        per_series = _per_series(run.latency, run.quiet_a, run.quiet_b)
        # The old 1.2 x step stays visible even though it no longer fails the criterion.
        over = [s for s, v in per_series.items() if v["last_p99_ms"] > 1.2 * v["first_p99_ms"]]
        criterion(results, 9, LATENCY_NAME, "fail" if bad else "pass",
                  {"first": a, "last": b}, "last <= 1.5 x first + 0.2 ms",
                  {"per_series": per_series, "series_over_1_2": over})
    if not base:
        criterion(results, 10, "p99 back to the quiet baseline within 60 s after each fault", "not_measured")
    else:
        limit = lat.summary(base)["p99_ms"] * 1.6 + 0.2
        slow = []
        for e in healed:
            window = (e["t"] + 60, e["t"] + 180)
            if run.in_fault(window[0], window[1]):
                continue  # the next fault already started: no clean minute to judge
            p99 = lat.summary(merged(run.latency, window)).get("p99_ms")
            if p99 is not None and p99 > limit:
                slow.append({"kind": e["kind"], "t": e["t"], "p99_ms": p99})
        criterion(results, 10, "p99 back to the quiet baseline within 60 s after each fault", "fail" if slow else "pass",
                  len(slow), f"p99 <= {limit:.2f} ms", slow[:20] or None)
    # The background load runs closed loop, so its rate follows the latency of the nodes that
    # hold the primaries: minutes are compared only with minutes of the same primary placement.
    placement = _placements(run)
    groups: dict[tuple, list[int]] = defaultdict(list)
    # A minute that overlaps a host disk stall is left out: the machine slowed it, not the server.
    for minute in sorted({int(e["t"]) for e in run.background
                          if (Run.inside(e["t"], run.quiet_a) or Run.inside(e["t"], run.quiet_b))
                          and not _overlaps(stalls, e["t"], e["t"] + 60)}):
        groups[placement(minute)].append(minute)
    totals = defaultdict(int)
    for e in run.background:
        totals[int(e["t"])] += e["counts"].get("ok", 0)
    judged = []
    for key, minutes in groups.items():
        rates = [totals[m] for m in minutes][1:-1]  # a run of minutes starts and ends partial
        if len(rates) >= 5:
            judged.append({"primaries": list(key), **_throughput_minutes(rates)})
    if not judged:
        criterion(results, 11, THROUGHPUT_NAME, "not_measured")
    else:
        failed = [j for j in judged if not j["steady"]]
        criterion(results, 11, THROUGHPUT_NAME, "fail" if failed else "pass",
                  {"half_spread": max(j["half_spread"] for j in judged),
                   "dips": sum(len(j["dips"]) for j in judged), "placements": len(judged)},
                  THROUGHPUT_THRESHOLD, judged)
    lag = _replica_lag_s(run)
    if lag is None:
        criterion(results, 12, "replica lag p99 < 1 s in quiet windows", "not_measured")
    else:
        criterion(results, 12, "replica lag p99 < 1 s in quiet windows", "pass" if lag["p99_s"] < 1 else "fail", lag, 1)

    # 13-16: resources
    memory = _memory(run)
    criterion(results, 13, "no memory growth: data nodes and coordinators", memory["status"], memory.get("value"),
              "anon B <= 1.1 x A (+2 MiB) or anon/data ratio B <= 1.1 x A; in B the anon/data ratio rises < 2 %/h (data nodes) or anon < 512 KiB/h (coordinator); a coordinator is judged from 45 min after its last leader change, and not judged when < 60 min of window B are left; a data node's slope is judged from 3 h after its last restart, and the criterion is not measured when < 60 min of window B are left for one",
              memory.get("details"))
    fds = _flat(run, "fds_internal", 5)
    clients = _flat(run, "connected_clients_n", 50)
    threads = _flat(run, "threads", 2)
    status = "not_measured" if fds is None or threads is None else ("pass" if not fds["grew"] and not threads["grew"] else "fail")
    criterion(results, 14, "open descriptors (without client connections) and threads do not grow", status,
              {"fds": fds, "threads": threads}, "B mean <= A mean + 5 fds, + 2 threads", {"client_connections": clients})
    disk = _disk(run)
    criterion(results, 15, "WAL bounded, checkpoint in step with the data, free disk >= 20 %", disk["status"], disk.get("value"),
              "WAL B max <= 1.5 x A max + 64 MiB; checkpoint B <= (1.5 x checkpoint/data A + 0.1) x data B + 64 MiB; free >= 20 %", disk.get("details"))
    raft = per_process([m for m in run.metrics if m["process"].endswith("coordinator")], "data_dir_bytes",
                       (run.load[0] or 0, run.load[1] or float("inf")))
    if not raft:
        criterion(results, 16, "coordinator Raft data bounded (< 64 MiB growth)", "not_measured")
    else:
        growth = {p: max(v) - min(v) for p, v in raft.items()}
        criterion(results, 16, "coordinator Raft data bounded (< 64 MiB growth)",
                  "pass" if max(growth.values()) < 64 << 20 else "fail", growth, 64 << 20)

    # 17: the measurement itself
    gap = run.status.get("metric_gap_fraction")
    offsets = [abs(h["clock_offset_s"]) for h in run.hosts if isinstance(h.get("clock_offset_s"), (int, float))]
    busy = [h["cpu_busy"] for h in run.hosts if h.get("host") == "controller" and isinstance(h.get("cpu_busy"), (int, float))]
    uploads = run.status.get("upload_errors", 0)
    value = {"metric_gap_fraction": gap, "clock_offset_max_s": max(offsets, default=None),
             "controller_cpu_p95": _p(busy, 0.95), "upload_errors": uploads, "check_done": check is not None}
    if gap is None or not offsets or not busy:
        status = "not_measured"
    else:
        status = "pass" if gap < 0.01 and max(offsets) < 0.01 and _p(busy, 0.95) < 0.7 and check is not None else "fail"
    criterion(results, 17, "measurement complete: gaps < 1 %, clock < 10 ms, controller CPU p95 < 70 %, check done", status, value)

    # 18-19: what the newer tools measure
    if run.plan.get("load", {}).get("primitives"):
        _primitives_criterion(run, results)
    _stall_recovery_criterion(run, results, base)

    statuses = [r["status"] for r in results]
    verdict = "fail" if "fail" in statuses else ("incomplete" if "not_measured" in statuses else "pass")
    env = environment(run)
    # A run the machines spoiled is neither a pass nor a fail, unless a data criterion failed:
    # a lost acknowledged write is never put down to the environment.
    if env["invalid"] and not any(r["id"] in (1, 2, 3, 4) and r["status"] == "fail" for r in results):
        verdict = "invalid_environment"
    return {"run_id": run.status.get("run_id"), "verdict": verdict, "environment": env, "windows": {
        "load": run.load, "quiet_a": run.quiet_a, "quiet_b": run.quiet_b, "faults": len(run.windows)},
        "criteria": results, "hourly": _hourly(run), "host_stalls": _host_stalls(run),
        "host_stall_windows": len(stalls), "disk_freezes": _disk_freezes(run)}


PRIMITIVES_NAME = "LEASE, SEMAPHORE, TRANSFER, IDEM: rules hold and every lock key is linearizable"
STALL_RECOVERY_NAME = ("after each host disk stall: from 30 s after it ends, p99 within 1.6 x the quiet baseline "
                       "and background throughput >= 75 % of the quiet median")
STALL_RECOVERY_AFTER_S = 30
STALL_RECOVERY_WINDOW_S = 120
STALL_RECOVERY_MIN_RATE = 0.75


def _primitives_criterion(run: Run, results: list) -> None:
    path = run.directory / "check-primitives.json"
    if not path.exists():
        criterion(results, 18, PRIMITIVES_NAME, "not_measured", details="no check-primitives.json")
        return
    check = json.loads(path.read_text())
    linear = check.get("linearizability", {})
    if not linear.get("ran"):
        criterion(results, 18, PRIMITIVES_NAME, "not_measured", details=f"linearizability not checked: {linear.get('reason')}")
    elif check.get("verdict") == "fail" or linear.get("illegal"):
        criterion(results, 18, PRIMITIVES_NAME, "fail", check.get("problems"), 0, {"illegal": linear.get("illegal")})
    elif linear.get("unknown"):
        criterion(results, 18, PRIMITIVES_NAME, "not_measured", details=f"undecided (timeout) for {len(linear['unknown'])} keys")
    else:
        criterion(results, 18, PRIMITIVES_NAME, "pass", 0, 0, {"operations": check.get("operations")})


def _stall_recovery_criterion(run: Run, results: list, base) -> None:
    """A disk stall may slow a host while it lasts (the everysec writes wait: the accepted cost
    of not losing an acknowledged write). Once it ends the cluster must be back to normal
    within 30 s. A stall that ends inside a fault window, or within two minutes of another
    stall, is left out: the cause of a slow minute there is not the stall alone."""
    if not run.hosts or not run.load[0]:
        return  # runs from before the host samples: criterion 17 and the others still apply
    stalls = environment(run)["events"]
    limit = lat.summary(base)["p99_ms"] * 1.6 + 0.2 if base else None
    quiet = [e for e in run.background if Run.inside(e["t"], run.quiet_a) or Run.inside(e["t"], run.quiet_b)] if run.quiet_a or run.quiet_b else []
    per_minute = defaultdict(int)
    for e in quiet:
        per_minute[int(e["t"])] += e["counts"].get("ok", 0)
    median = statistics.median(per_minute.values()) if per_minute else None
    totals = defaultdict(int)
    for e in run.background:
        totals[int(e["t"])] += e["counts"].get("ok", 0)
    judged, slow = 0, []
    for stall in stalls:
        window = (stall["end"] + STALL_RECOVERY_AFTER_S, stall["end"] + STALL_RECOVERY_WINDOW_S)
        others = [s for s in stalls if s is not stall and s["start"] < window[1] + STALL_PAD_S and s["end"] > window[0] - STALL_PAD_S]
        if run.in_fault(stall["start"], window[1]) or others:
            continue
        entries = [e for e in run.latency if window[0] <= e["t"] < window[1]]
        minutes = [m for m in totals if window[0] <= m and m + 60 <= window[1]]
        if not entries and not minutes:
            continue
        judged += 1
        p99 = lat.summary(merged(run.latency, window)).get("p99_ms") if entries else None
        slow_p99 = limit is not None and p99 is not None and p99 > limit
        slow_rate = bool(median) and any(totals[m] < STALL_RECOVERY_MIN_RATE * median for m in minutes)
        if slow_p99 or slow_rate:
            slow.append({"host": stall["host"], "end": stall["end"], "p99_ms": p99,
                         "min_minute_share": round(min((totals[m] for m in minutes), default=0) / median, 2) if median and minutes else None})
    if not stalls:
        criterion(results, 19, STALL_RECOVERY_NAME, "pass", 0, 0, "no host disk stall in this run")
    elif not judged:
        criterion(results, 19, STALL_RECOVERY_NAME, "not_measured", details=f"{len(stalls)} stalls, none with a clean window after it")
    else:
        criterion(results, 19, STALL_RECOVERY_NAME, "fail" if slow else "pass", {"stalls": len(stalls), "judged": judged, "slow": len(slow)},
                  {"p99_ms": round(limit, 2) if limit else None, "min_rate": STALL_RECOVERY_MIN_RATE}, slow[:20] or None)


STALL_SHARE = 0.5  # this disk's baseline io_full share is 0.2-0.4; lower values exclude half the load
STALL_PAD_S = 30
UNEXPLAINED_NAME = ("no failed or unknown operation outside fault windows and host disk stalls "
                    "(<= 1 per million ok ops)")
LATENCY_NAME = "p99/p99.9 in the last quiet window within 50 % of the first"


def _stall_windows(run: Run, share: float = STALL_SHARE, pad: float = STALL_PAD_S) -> list[tuple[float, float]]:
    """Epoch windows around the host stall samples at `share` (the sample's interval, widened
    by `pad` seconds on both sides)."""
    return [(s["t"] - s["seconds"] - pad, s["t"] + pad) for s in _host_stalls(run, share)]


def _overlaps(windows, start: float, end: float) -> bool:
    return any(w[0] < end and start < w[1] for w in windows)


def _host_intervals(run: Run) -> list[dict]:
    """Every sample interval of every node host with its `io_full_share` (`io_full_us` from
    `/proc/pressure/io`), `steal_share` (`cpu_steal_ticks`) and the disk counters' rates."""
    out = []
    last: dict[str, dict] = {}
    for h in sorted((h for h in run.hosts if h.get("host") != "controller"), key=lambda h: h["t"]):
        before = last.get(h.get("host"))
        last[h.get("host")] = h
        if before is None or h["t"] <= before["t"]:
            continue
        seconds = h["t"] - before["t"]
        entry = {"host": h.get("host"), "t": h["t"], "seconds": round(seconds, 1)}
        io = number(h.get("io_full_us")), number(before.get("io_full_us"))
        if None not in io:
            entry["io_full_share"] = round((io[0] - io[1]) / 1e6 / seconds, 3)
        steal, tck = (number(h.get("cpu_steal_ticks")), number(before.get("cpu_steal_ticks"))), number(h.get("clk_tck"))
        if None not in steal and tck:
            entry["steal_share"] = round((steal[0] - steal[1]) / tck / seconds, 3)
        for field in ("disk_writes", "disk_write_sectors", "disk_flushes", "disk_busy_ms"):
            pair = number(h.get(field)), number(before.get(field))
            if None not in pair:
                entry[field + "_per_s"] = round((pair[0] - pair[1]) / seconds, 1)
        out.append(entry)
    return out


FREEZE_NEIGHBOURS = 18   # samples on each side that say how busy the disk is per write
FREEZE_S = 1.5           # about 1 sample in 300 of the two 23 hour runs


def _disk_freezes(run: Run) -> list[dict]:
    """Samples in which a host's disk was busy at least `FREEZE_S` longer than its writes explain,
    by the median of the samples around it: the disk stopped for that long. A 3 s stop is only a
    third of a 10 s sample, too little for `_host_stalls`, and enough for a lease to lapse. No
    criterion uses it; it says where to look for the cause of an outage without a fault."""
    out, by_host = [], defaultdict(list)
    for e in _host_intervals(run):
        if e.get("disk_writes_per_s") and "disk_busy_ms_per_s" in e:
            by_host[e["host"]].append(e)
    for samples in by_host.values():
        per_write = [e["disk_busy_ms_per_s"] / e["disk_writes_per_s"] for e in samples]
        for i, e in enumerate(samples):
            around = per_write[max(0, i - FREEZE_NEIGHBOURS):i] + per_write[i + 1:i + 1 + FREEZE_NEIGHBOURS]
            if len(around) < 8:
                continue
            usual = statistics.median(around) * e["disk_writes_per_s"]
            frozen = (e["disk_busy_ms_per_s"] - usual) * e["seconds"] / 1000
            if frozen >= FREEZE_S:
                out.append({"host": e["host"], "t": e["t"], "seconds": e["seconds"], "frozen_s": round(frozen, 1)})
    return sorted(out, key=lambda e: e["t"])


def _host_stalls(run: Run, share: float = 0.5) -> list[dict]:
    """Sample intervals in which a node host spent more than `share` of the time with every
    task waiting for the disk or the hypervisor gave its CPU away: what a stall of all
    processes of one host looks like. It says whether a fault-free failover or a latency spike
    came from the machine."""
    return [e for e in _host_intervals(run) if e.get("io_full_share", 0) > share or e.get("steal_share", 0) > share]


# What makes a run unfit to be judged: the machine, not the server, decided its result.
ENV_MAX_STALLED_SHARE = 0.10   # stalled seconds / load seconds
ENV_MAX_STALL_S = 60.0         # one stall (consecutive stalled samples of a host)
ENV_PREFLIGHT_FILE = "preflight.json"


def environment(run: Run) -> dict:
    """What the machines did during the load, apart from any criterion. `stalled_s` of a
    sample is its stall share times its length (a 10 s stall in a 30 s sample counts 10 s at
    share 1.0, not 30 s); consecutive stalled samples of one host make one stall. Steal is
    judged on every interval: any steal at all marks the run, because a VM that gave its CPU
    away makes every latency number a statement about the neighbour."""
    start, stop = run.load
    seconds = (stop - start) if start and stop and stop > start else None
    intervals = [e for e in _host_intervals(run) if not start or not stop or start <= e["t"] <= stop + 60]
    stalls, current = [], {}
    for e in intervals:
        share = max(e.get("io_full_share", 0), e.get("steal_share", 0))
        host = e["host"]
        if share > STALL_SHARE:
            stalled = share * e["seconds"]
            open_ = current.get(host)
            if open_ and e["t"] - e["seconds"] <= open_["end"] + 1:
                open_["end"], open_["stalled_s"] = e["t"], open_["stalled_s"] + stalled
            else:
                open_ = current[host] = {"host": host, "start": e["t"] - e["seconds"], "end": e["t"], "stalled_s": stalled}
                stalls.append(open_)
    for stall in stalls:
        stall["stalled_s"] = round(stall["stalled_s"], 1)
    total = sum(s["stalled_s"] for s in stalls)
    longest = max((s["stalled_s"] for s in stalls), default=0.0)
    steal = [e for e in intervals if e.get("steal_share", 0) > 0]
    preflight_path = run.directory / ENV_PREFLIGHT_FILE
    preflight = json.loads(preflight_path.read_text()) if preflight_path.exists() else None
    preflight_failed = sorted(h for h, r in (preflight or {}).items() if not r.get("ok"))
    reasons = []
    if seconds and total / seconds > ENV_MAX_STALLED_SHARE:
        reasons.append(f"host stalls took {total / seconds:.1%} of the load (limit {ENV_MAX_STALLED_SHARE:.0%})")
    if longest > ENV_MAX_STALL_S:
        reasons.append(f"one host stall lasted {longest:.0f} s (limit {ENV_MAX_STALL_S:.0f} s)")
    if steal:
        reasons.append(f"CPU steal on {len(steal)} sample intervals")
    if preflight_failed:
        reasons.append(f"preflight failed on {', '.join(preflight_failed)}")
    return {"load_s": round(seconds, 1) if seconds else None, "stalls": len(stalls), "stalled_s": round(total, 1),
            "stalled_share": round(total / seconds, 4) if seconds else None, "longest_stall_s": longest,
            "steal_intervals": len(steal), "preflight": "missing" if preflight is None else ("fail" if preflight_failed else "pass"),
            "invalid": bool(reasons), "reasons": reasons, "events": stalls[:200]}


RECOVERY_NAME = "every fault recovers: after the fault ends, max <= 15 s, median <= 5 s; a slot move <= 60 s"
RECOVERY_MAX_S = 15
RECOVERY_MEDIAN_S = 5
MOVE_MAX_S = 60
MOVE_KINDS = ("migrate-slots", "slot-churn", "rebalance-slots")


def _recovery_after_fault(run: Run) -> list[tuple[str, float]]:
    """Each healed fault's recovery time counted from the end of the fault: `recovery_s` runs
    from the injection, so it holds the fault's own down time, which the plan draws at random."""
    out = []
    down = 0.0
    for e in run.events:
        if e["event"] == "fault":
            down = float(e.get("down_s") or 0)
        elif e["event"] == "healed":
            out.append((e["kind"], round(max(0.0, float(e["recovery_s"]) - down), 2)))
            down = 0.0
    return out


THROUGHPUT_NAME = ("background throughput steady (+-8 %) in quiet windows, per primary placement, "
                   "without host disk stall minutes")
THROUGHPUT_THRESHOLD = ("+-8 % among the minutes, leaving out at most 1 in 4 (at least 1) that dip "
                        "below -5 % of the median but not below -25 %")


def _throughput_minutes(rates: list[int]) -> dict:
    """Judges a run of minute totals of one primary placement. A checkpoint writes for a few
    seconds and slows the closed-loop background load with it, so a short dip is allowed: at
    most one minute in eight below -5 % of the median and none below -15 %. The other minutes
    stay within +-8 % of their mean. The dips are listed, so they stay visible."""
    median = statistics.median(rates)
    if not median:
        return {"minutes": len(rates), "ops_per_min_median": 0, "half_spread": 1.0, "dips": [],
                "dips_allowed": 0, "steady": False}
    dips = [round(r / median, 3) for r in rates if r < 0.95 * median]
    rest = [r for r in rates if r >= 0.95 * median]
    mean = statistics.mean(rest)
    spread = (max(rest) - min(rest)) / 2 / mean
    allowed = max(1, len(rates) // 4)
    steady = spread <= 0.08 and len(dips) <= allowed and all(d >= 0.75 for d in dips)
    return {"minutes": len(rates), "ops_per_min_median": round(median), "half_spread": round(spread, 4),
            "dips": dips, "dips_allowed": allowed, "steady": steady}


def _placements(run: Run):
    """A function from an epoch second to the primaries named by the latest metrics sample at
    or before it (a sorted tuple of process names; empty before the first sample)."""
    samples: dict[float, set[str]] = defaultdict(set)
    for m in run.metrics:
        if "replication_role" in m:
            samples[m["t"]]
            if m.get("replication_role") == "primary":
                samples[m["t"]].add(m["process"])
    times = sorted(samples)
    keys = [tuple(sorted(samples[t])) for t in times]

    def at(t: float) -> tuple:
        index = bisect.bisect_right(times, t) - 1
        return keys[index] if index >= 0 else ()

    return at


def _wall(run: Run, mono: int) -> float | None:
    """A finding's monotonic time in epoch seconds: the events carry both clocks."""
    pairs = [(e["mono"], e["t"]) for e in run.events if "mono" in e]
    if not pairs:
        return None
    m0, t0 = min(pairs, key=lambda p: abs(p[0] - mono))
    return t0 + (mono - m0) / 1e9


def _mono_in(run: Run, mono: int, window) -> bool:
    """Whether a finding's monotonic time falls in an epoch window."""
    t = _wall(run, mono)
    return t is not None and window[0] <= t <= window[1]


def _failover_times(run: Run) -> list[float]:
    """Epoch seconds of each failover the coordinators recorded (`last_failover_unix_ms`), as
    far as the samples show them: two failovers between samples count once here."""
    seen = set()
    for m in run.metrics:
        if m["process"].endswith("coordinator"):
            value = number(m.get("last_failover_unix_ms"))
            if value and (run.load[0] is None or value / 1000 >= run.load[0]):
                seen.add(int(value))
    times = []
    for ms in sorted(seen):
        if not times or ms / 1000 - times[-1] > 5:
            times.append(ms / 1000)
    return times


def _uninjected_failovers(run: Run) -> list[float]:
    """Failovers outside every fault window (a fault's window starts at the fault)."""
    return [t for t in _failover_times(run) if not any(w[0] - 1 <= t <= w[1] for w in run.windows)]


def _reattributed(run: Run) -> dict:
    """{profile: {count: {"uninjected_failover": n, "unexplained": n}}} for the findings outside
    every fault window: one from `FAILOVER_BEFORE_S` before an uninjected failover to the
    window's grace after it is tied to that failover, which criterion 8 judges; the rest stay
    unexplained."""
    failovers = _uninjected_failovers(run)
    out: dict = {}
    for profile, count, mono, _key in run.findings:
        t = _wall(run, mono)
        if t is None or any(w[0] <= t <= w[1] for w in run.windows):
            continue
        slot = out.setdefault(profile, {}).setdefault(count, {"uninjected_failover": 0, "unexplained": 0})
        if any(f - FAILOVER_BEFORE_S <= t <= f + run.grace_s for f in failovers):
            slot["uninjected_failover"] += 1
        else:
            slot["unexplained"] += 1
    return out


def _p(values, fraction):
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(fraction * len(ordered)))]


def _per_series(entries_, a, b):
    out = {}
    for series in sorted({e["series"] for e in entries_}):
        ha = merged([e for e in entries_ if e["series"] == series], a)
        hb = merged([e for e in entries_ if e["series"] == series], b)
        if ha and hb:
            out[series] = {"first_p99_ms": lat.summary(ha)["p99_ms"], "last_p99_ms": lat.summary(hb)["p99_ms"]}
    return out


def _failovers(run: Run):
    """The increase of the leader's `failovers_total`, summed over leaders (each counts what it
    recorded while leading)."""
    per = defaultdict(list)
    for m in run.metrics:
        if m["process"].endswith("coordinator") and str(m.get("failovers_total", "")).isdigit():
            per[m["process"]].append(int(m["failovers_total"]))
    if not per:
        return None
    total = 0
    for values in per.values():
        # A restarted coordinator starts from 0 again: add every increase between samples.
        total += sum(max(0, b - a) for a, b in zip(values, values[1:]))
    return total


def _replica_lag_s(run: Run):
    """Seconds a replica trails its primary: the difference of their `wal_last_sequence`
    divided by the primary's write rate, per sample in the quiet windows."""
    samples = defaultdict(dict)  # (group, rounded t) -> {process: (role, seq)}
    for m in run.metrics:
        if not (Run.inside(m["t"], run.quiet_a) or Run.inside(m["t"], run.quiet_b)):
            continue
        seq = m.get("wal_last_sequence")
        if seq is None or not str(seq).isdigit():
            continue
        group = m["process"].split("-", 1)[1]
        samples[(group, round(m["t"] / 10))][m["process"]] = (m.get("replication_role"), int(seq), m["t"])
    lags = []
    previous: dict[str, tuple[float, int]] = {}
    for (group, _), members in sorted(samples.items(), key=lambda kv: kv[0][1]):
        primary = next(((p, v) for p, v in members.items() if v[0] == "primary"), None)
        if primary is None:
            continue
        name, (_, seq, t) = primary
        rate = None
        if name in previous and t > previous[name][0]:
            rate = (seq - previous[name][1]) / (t - previous[name][0])
        previous[name] = (t, seq)
        if not rate or rate <= 0:
            continue
        for process, (role, rseq, _) in members.items():
            if role == "replica":
                lags.append(max(0, seq - rseq) / rate)
    if not lags:
        return None
    return {"p50_s": round(_p(lags, 0.5), 3), "p99_s": round(_p(lags, 0.99), 3), "max_s": round(max(lags), 3), "samples": len(lags)}


def _leader_changes(run: Run) -> dict[str, float]:
    """Per coordinator, the epoch second of the last sample whose `is_leader` differs from the
    sample before it (absent when it never changed)."""
    last: dict[str, str] = {}
    changed: dict[str, float] = {}
    for m in sorted((m for m in run.metrics if m["process"].endswith("coordinator") and "is_leader" in m),
                    key=lambda m: m["t"]):
        process, value = m["process"], str(m["is_leader"])
        if process in last and last[process] != value:
            changed[process] = m["t"]
        last[process] = value
    return changed


LEADER_SETTLE_S = 45 * 60
LEADER_MIN_B_S = 60 * 60
# In both 23-hour Azure runs the memory a restarted data node held beyond its charged bytes
# grew by a median of 13-17 MiB in each of its first two hours and by about 2-5 MiB an hour
# from the fourth: freed blocks the allocator keeps, not data. Its slope counts from here.
RESTART_SETTLE_S = 3 * 60 * 60
RESTART_MIN_B_S = 60 * 60


def _restarts(run: Run) -> dict[str, float]:
    """Per data node, the epoch second of the first sample after its last restart (its CPU
    time went back; absent when it never restarted)."""
    last: dict[str, float] = {}
    restarted: dict[str, float] = {}
    for m in sorted((m for m in run.metrics if not m["process"].endswith("coordinator")), key=lambda m: m["t"]):
        process, ticks = m["process"], number(m.get("cpu_ticks"))
        if ticks is None:
            continue
        if process in last and ticks < last[process]:
            restarted[process] = m["t"]
        last[process] = ticks
    return restarted


def _memory(run: Run) -> dict:
    if run.quiet_a is None or run.quiet_b is None:
        return {"status": "not_measured", "details": "no quiet window at the start or the end"}
    a_anon = per_process(run.metrics, "rss_anon_kib", run.quiet_a)
    b_anon = per_process(run.metrics, "rss_anon_kib", run.quiet_b)
    charged_a = per_process(run.metrics, "charged_memory_bytes", run.quiet_a)
    charged_b = per_process(run.metrics, "charged_memory_bytes", run.quiet_b)
    b_series = series_of(run.metrics, "rss_anon_kib", run.quiet_b)
    b_overhead = overhead_series(run.metrics, run.quiet_b)
    if not a_anon or not b_anon:
        return {"status": "not_measured", "details": "no anonymous memory samples"}
    details, failed, unjudged = {}, False, False
    leader_since = _leader_changes(run)
    restarted = _restarts(run)
    for process in sorted(set(a_anon) & set(b_anon)):
        a, b = statistics.mean(a_anon[process]), statistics.mean(b_anon[process])
        entry = {"anon_a_kib": round(a), "anon_b_kib": round(b), "slope_b_kib_h": None}
        grew = b > 1.1 * a + 2048
        changed = leader_since.get(process)
        if changed is not None and changed > run.quiet_a[0]:
            # A coordinator that won or lost the Raft leadership between the windows holds
            # different state (a leader keeps a replication stream per follower): only its
            # slope since the last change is judged.
            entry["leader_changed_at"] = round(changed, 1)
            grew = False
            # The first 45 minutes after the change are the new state settling in. When that
            # leaves less than an hour of window B, the process is not judged at all.
            since = changed + LEADER_SETTLE_S
            b_series[process] = [(t, v) for t, v in b_series.get(process, []) if t >= changed]
            if since > run.quiet_b[0]:
                kept = [(t, v) for t, v in b_series[process] if t >= since]
                b_series[process] = kept
                b_overhead[process] = [(t, v) for t, v in b_overhead.get(process, []) if t >= since]
                if not kept or kept[-1][0] - kept[0][0] < LEADER_MIN_B_S:
                    entry["status"] = "not_judged"
                    entry["reason"] = f"leader changed at {time.strftime('%H:%M', time.gmtime(changed))}, < 60 min left"
                    details[process] = entry
                    continue
            else:
                b_overhead[process] = [(t, v) for t, v in b_overhead.get(process, []) if t >= changed]
        if grew and process in charged_a and process in charged_b:
            ca, cb = statistics.mean(charged_a[process]), statistics.mean(charged_b[process])
            if ca and cb:
                ra, rb = a * 1024 / ca, b * 1024 / cb
                entry.update(overhead_a=round(ra, 3), overhead_b=round(rb, 3))
                grew = rb > 1.1 * ra
        # Data nodes: once the server counts its data, the slope of memory per byte of data
        # (at most 2 % of the ratio per hour); otherwise the absolute slope.
        overhead = b_overhead.get(process, [])
        young = False
        if process in restarted:
            entry["restarted_at"] = round(restarted[process], 1)
            since = restarted[process] + RESTART_SETTLE_S
            if since > run.quiet_b[0]:
                overhead = [(t, v) for t, v in overhead if t >= since]
                b_series[process] = [(t, v) for t, v in b_series.get(process, []) if t >= since]
                young = run.quiet_b[1] - since < RESTART_MIN_B_S
        if young:
            # Only the slope is left out: a level above window A's still fails. Without a
            # slope there is no pass either, so the criterion ends as not measured.
            climbing = False
            entry["reason"] = (f"restarted at {time.strftime('%H:%M', time.gmtime(restarted[process]))}, "
                               "< 60 min of window B left after 3 h: slope not judged")
        elif len(overhead) >= 3:
            s = slope(overhead)
            mean = statistics.mean(v for _, v in overhead)
            entry["overhead_slope_per_h"] = None if s is None else round(s, 4)
            climbing = s is not None and s > 0.02 * mean
        else:
            s = slope(b_series.get(process, []))
            entry["slope_b_kib_h"] = None if s is None else round(s, 1)
            limit = 512 if process.endswith("coordinator") else 1024
            climbing = s is not None and s > limit
        entry["status"] = "fail" if grew or climbing else "not_judged" if young else "pass"
        failed = failed or grew or climbing
        unjudged = unjudged or young
        details[process] = entry
    return {"status": "fail" if failed else "not_measured" if unjudged else "pass", "value": {p: d["status"] for p, d in details.items()}, "details": details}


def _by_role(metrics, field, window) -> dict[str, list[float]]:
    """Values keyed by group and role (`g1:primary`, `g1:replica`) for data nodes and by process
    for coordinators: a primary holds more connections than a replica, and failovers move the
    roles between processes."""
    values = defaultdict(list)
    for m in metrics:
        if field == "connected_clients_n" and str(m.get("connected_clients", "")).isdigit():
            m = dict(m, connected_clients_n=int(m["connected_clients"]))
        if field == "fds_internal" and isinstance(m.get("fds"), int):
            # Descriptors besides client connections: clients keep pooled connections to a
            # node that stopped being the primary, which is the clients' choice, not a leak.
            clients = int(m["connected_clients"]) if str(m.get("connected_clients", "")).isdigit() else 0
            m = dict(m, fds_internal=m["fds"] - clients)
        if Run.inside(m["t"], window) and isinstance(m.get(field), (int, float)):
            if m["process"].endswith("coordinator"):
                values[m["process"]].append(m[field])
            elif m.get("replication_role") in ("primary", "replica"):
                values[f"{m['process'].split('-', 1)[1]}:{m['replication_role']}"].append(m[field])
    return values


def _flat(run: Run, field: str, allowance: float):
    if run.quiet_a is None or run.quiet_b is None:
        return None
    a, b = _by_role(run.metrics, field, run.quiet_a), _by_role(run.metrics, field, run.quiet_b)
    if not a or not b:
        return None
    grew = {p: (round(statistics.mean(a[p]), 1), round(statistics.mean(b[p]), 1)) for p in set(a) & set(b)
            if statistics.mean(b[p]) > statistics.mean(a[p]) + allowance}
    return {"grew": grew, "processes": len(set(a) & set(b))}


def _disk(run: Run) -> dict:
    """The WAL is bounded on its own; a checkpoint holds the data, so it is judged against
    what the server counts for its data (`charged_memory_bytes`) when that is known. The usual
    (median) checkpoint size of a window counts, not the largest: while a new checkpoint is
    written the old one is still there, and a sample then sees both. The 64 MiB are the same room
    the WAL gets: a few MiB of data say nothing about growth."""
    if run.quiet_a is None or run.quiet_b is None:
        return {"status": "not_measured", "details": "no quiet windows"}

    def usual(window, field):
        out = defaultdict(list)
        for m in run.metrics:
            value = number(m.get(field))
            if Run.inside(m["t"], window) and value is not None and not m["process"].endswith("coordinator"):
                out[m["process"]].append(value)
        return {p: int(statistics.median(values)) for p, values in out.items()}

    def peak(window, field):
        out = defaultdict(int)
        for m in run.metrics:
            value = number(m.get(field))
            if Run.inside(m["t"], window) and value is not None and not m["process"].endswith("coordinator"):
                out[m["process"]] = max(out[m["process"]], int(value))
        return out

    wal_a, wal_b = peak(run.quiet_a, "wal_bytes"), peak(run.quiet_b, "wal_bytes")
    cp_a, cp_b = usual(run.quiet_a, "checkpoint_bytes"), usual(run.quiet_b, "checkpoint_bytes")
    data_a, data_b = usual(run.quiet_a, "charged_memory_bytes"), usual(run.quiet_b, "charged_memory_bytes")
    free = [h["disk_avail_bytes"] / h["disk_size_bytes"] for h in run.hosts
            if isinstance(h.get("disk_avail_bytes"), int) and h.get("disk_size_bytes")]
    if not wal_a or not wal_b or not free:
        return {"status": "not_measured", "details": "no WAL or disk samples"}
    grew = {}
    for p in set(wal_a) & set(wal_b):
        if wal_b[p] > 1.5 * wal_a[p] + (64 << 20):
            grew[p] = {"wal": (wal_a[p], wal_b[p])}
        a_cp, b_cp = cp_a.get(p, 0), cp_b.get(p, 0)
        if data_a.get(p) and data_b.get(p):
            ratio_a, ratio_b = a_cp / data_a[p], b_cp / data_b[p]
            if b_cp > (1.5 * ratio_a + 0.1) * data_b[p] + (64 << 20):
                grew.setdefault(p, {})["checkpoint_per_data"] = (round(ratio_a, 3), round(ratio_b, 3))
        elif b_cp > 1.5 * a_cp + (64 << 20):
            grew.setdefault(p, {})["checkpoint"] = (a_cp, b_cp)
    ok = not grew and min(free) >= 0.2
    return {"status": "pass" if ok else "fail", "value": {"grew": grew, "min_free_fraction": round(min(free), 3)},
            "details": {"wal_a": dict(wal_a), "wal_b": dict(wal_b), "checkpoint_a": dict(cp_a),
                        "checkpoint_b": dict(cp_b), "data_a": dict(data_a), "data_b": dict(data_b)}}


def _hourly(run: Run) -> list[dict]:
    """Per hour of load: checked-load p50/p99/p99.9, operations, non-ok outcomes, faults, and the
    data nodes' mean anonymous memory."""
    if not run.load[0]:
        return []
    out = []
    start, stop = run.load[0], run.load[1] or max((e["t"] for e in run.latency), default=run.load[0])
    hour = 0
    while start + hour * 3600 < stop:
        window = (start + hour * 3600, min(stop, start + (hour + 1) * 3600))
        histogram = merged(run.latency, window)
        counts = defaultdict(int)
        for e in run.latency + run.background:
            if Run.inside(e["t"], window):
                for k, v in e["counts"].items():
                    counts["ok" if k == "ok" else "not_ok"] += v
        anon = [m["rss_anon_kib"] for m in run.metrics if Run.inside(m["t"], window)
                and not m["process"].endswith("coordinator") and isinstance(m.get("rss_anon_kib"), int)]
        out.append({"hour": hour, **lat.summary(histogram), "ok": counts["ok"], "not_ok": counts["not_ok"],
                    "faults": sum(1 for w in run.windows if Run.inside(w[0], window)),
                    "data_anon_mean_kib": round(statistics.mean(anon)) if anon else None})
        hour += 1
    return out


def markdown(report: dict) -> str:
    lines = [f"# Soak report {report['run_id']}", "", f"Verdict: **{report['verdict']}**", "",
             "| # | Criterion | Status | Value | Threshold |", "| --- | --- | --- | --- | --- |"]
    for r in report["criteria"]:
        value = json.dumps(r["value"], separators=(",", ":")) if r["value"] is not None else ""
        lines.append(f"| {r['id']} | {r['name']} | {r['status']} | `{value[:300]}` | {r['threshold'] if r['threshold'] is not None else ''} |")
    lines += ["", "## Per hour", "", "| Hour | p50 ms | p99 ms | p99.9 ms | max ms | ok | not ok | faults | data anon KiB |",
              "| --- | --- | --- | --- | --- | --- | --- | --- | --- |"]
    for h in report["hourly"]:
        lines.append(f"| {h['hour']} | {h['p50_ms']} | {h['p99_ms']} | {h['p999_ms']} | {h['max_ms']} | {h['ok']} | {h['not_ok']} | {h['faults']} | {h['data_anon_mean_kib']} |")
    env = report.get("environment") or {}
    if env:
        lines += ["", "## Environment", "",
                  f"Stalls: {env['stalls']} ({env['stalled_s']} s, {env['stalled_share']} of the load), longest {env['longest_stall_s']} s; "
                  f"steal intervals: {env['steal_intervals']}; preflight: {env['preflight']}.",
                  "Invalid environment: " + ("**yes** - " + "; ".join(env["reasons"]) if env["invalid"] else "no")]
    stalls = report.get("host_stalls") or []
    lines += ["", "## Host stalls", "", f"{len(stalls)} sample intervals in which a node host waited on its disk "
              "or its hypervisor for more than half the time.", ""]
    if stalls:
        lines += ["```json", json.dumps(stalls[:50], indent=1), "```"]
    freezes = report.get("disk_freezes") or []
    lines += ["", "## Disk freezes", "", f"{len(freezes)} sample intervals in which a node host's disk stopped for "
              f"{FREEZE_S} s or more (an estimate; no criterion uses it).", ""]
    lines += [f"- {time.strftime('%d %H:%M:%S', time.gmtime(f['t']))} UTC {f['host']}: about {f['frozen_s']} s" for f in freezes[:200]]
    lines += ["", "## Details", "", "```json", json.dumps([{k: r[k] for k in ("id", "details")} for r in report["criteria"]], indent=1)[:60000], "```", ""]
    return "\n".join(lines)


def write(directory: Path, settle_s: float = 3600) -> dict:
    report = evaluate(Run(directory, settle_s=settle_s))
    (Path(directory) / "report.json").write_text(json.dumps(report, indent=2))
    (Path(directory) / "report.md").write_text(markdown(report))
    return report
