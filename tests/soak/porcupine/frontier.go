package main

import (
	"sort"
	"strconv"
	"strings"
	"time"
)

// linearizable reports whether the history of one key has a legal order. It reads the calls and
// returns in time order and keeps every state the key can be in, instead of searching over the
// whole history: a day of operations on one key takes seconds, because few are open at a time.
//
// An operation takes effect as late as it may, at the return of the first operation that needs
// it. The two things that can happen at any later time are therefore decided only when needed:
//   - a token past its time to live, or named by a release of unknown outcome, may be gone. It is
//     dropped when a grant needs the room or a release answered 0;
//   - a grant of unknown outcome may hold a place under a token nobody saw. It is counted when a
//     refusal needs one more holder, and leaves after its time to live.
//
// Keeping such a token is never worse than dropping it early, so no legal order is missed. Which
// one was dropped or counted does not matter either once it may go at any time, so a state only
// counts those.
// Past `deadline` it gives up and `decided` is false.
func linearizable(ops []*op, deadline time.Time) (legal, decided bool) {
	k := key{goneFrom: map[int64]int64{}, released: map[int64]bool{}, zero: map[int64]bool{}}
	var events []event
	for _, o := range ops {
		if o.typ == "fail" {
			continue // certainly not applied
		}
		known := o.typ == "ok"
		switch {
		case o.in.Kind == "grant" && !known:
			k.phantoms = append(k.phantoms, phantom{from: o.start, goneFrom: o.start + o.ttlNs})
			continue
		case o.in.Kind == "release" && !known:
			k.mayGo(o.in.Token, o.start)
			continue
		case o.in.Kind == "grant" && o.out.Token != 0:
			k.mayGo(o.out.Token, o.start+o.ttlNs)
		case o.in.Kind == "release" && o.out.Ret == 1:
			k.released[o.in.Token] = true
		case o.in.Kind == "release":
			k.zero[o.in.Token] = true
		}
		id := len(k.ops)
		k.ops = append(k.ops, o)
		events = append(events, event{o.start, false, id}, event{o.end, true, id})
	}
	// A call at the same instant as a return overlaps it.
	sort.SliceStable(events, func(a, b int) bool {
		if events[a].t != events[b].t {
			return events[a].t < events[b].t
		}
		return !events[a].ret && events[b].ret
	})

	// Phantoms in the order in which they may leave: past ones are only counted.
	sort.SliceStable(k.phantoms, func(a, b int) bool { return k.phantoms[a].goneFrom < k.phantoms[b].goneFrom })
	past := 0
	configs := []config{{}}
	open := []int{}
	for i, e := range events {
		if i%1024 == 0 && time.Now().After(deadline) {
			return false, false
		}
		if !e.ret {
			open = append(open, e.id)
			continue
		}
		for ; past < len(k.phantoms) && k.phantoms[past].goneFrom <= e.t; past++ {
			for i := range configs {
				configs[i].expire(int64(past))
			}
		}
		seen, reached := map[string]bool{}, map[string][]config{}
		for _, c := range configs {
			k.settle(&c, e.t)
			k.finish(c, e.id, open, e.t, seen, func(done config) {
				done.done = remove(done.done, int64(e.id))
				name := done.name()
				reached[name] = keepBest(reached[name], done)
			})
		}
		next := []config{}
		for _, best := range reached {
			next = append(next, best...)
		}
		if len(next) == 0 {
			return false, true
		}
		configs = next
		for i, id := range open {
			if id == e.id {
				open = append(open[:i], open[i+1:]...)
				break
			}
		}
	}
	return true, true
}

type event struct {
	t   int64
	ret bool
	id  int
}

type phantom struct{ from, goneFrom int64 }

// key is what the history says about one key as a whole.
type key struct {
	ops      []*op
	phantoms []phantom
	goneFrom map[int64]int64 // token: from when it may be gone without a known release
	released map[int64]bool  // token: a release answered 1, so it was held until then
	zero     map[int64]bool  // token: a release answered 0
}

func (k *key) mayGo(token, from int64) {
	if at, ok := k.goneFrom[token]; !ok || from < at {
		k.goneFrom[token] = from
	}
}

func (k *key) canGo(token, now int64) bool {
	from, ok := k.goneFrom[token]
	return ok && from <= now && !k.released[token]
}

// config is one state the key can be in: the largest token granted, the tokens held, the open
// operations that already took effect, the phantoms that hold a place and cannot leave yet, how
// many holders may leave at any time, and how many phantoms past their time never held a place.
type config struct {
	last              int64
	held, done, there []int64
	leaving, unused   int
}

// name tells apart the states that only a longer or shorter supply of phantoms cannot make up for.
func (c config) name() string {
	var b strings.Builder
	b.WriteString(strconv.FormatInt(c.last, 10))
	for _, list := range [][]int64{c.held, c.done, c.there} {
		b.WriteByte('|')
		for _, v := range list {
			b.WriteString(strconv.FormatInt(v, 10))
			b.WriteByte(',')
		}
	}
	return b.String()
}

// covers reports whether `c` can do all that `other`, of the same name, can: an unused phantom
// can stand in for a holder that may leave, not the other way round.
func (c config) covers(other config) bool {
	return c.unused >= other.unused && c.unused+c.leaving >= other.unused+other.leaving
}

func keepBest(best []config, c config) []config {
	kept := []config{}
	for _, b := range best {
		if b.covers(c) {
			return best
		}
		if !c.covers(b) {
			kept = append(kept, b)
		}
	}
	return append(kept, c)
}

// expire moves a phantom whose time to live is over to the counted ones.
func (c *config) expire(id int64) {
	if has(c.there, id) {
		c.there = remove(c.there, id)
		c.leaving++
	} else {
		c.unused++
	}
}

// settle moves the held tokens that may leave, and that no later answer names, to the counted ones.
func (k *key) settle(c *config, now int64) {
	for _, token := range c.held {
		if k.canGo(token, now) && !k.zero[token] {
			c.held = remove(c.held, token)
			c.leaving++
		}
	}
}

// finish passes every state in which `want` has just taken effect to `found`.
func (k *key) finish(c config, want int, open []int, now int64, seen map[string]bool, found func(config)) {
	if has(c.done, int64(want)) {
		found(c)
		return
	}
	name := c.name() + "|" + strconv.Itoa(c.leaving) + "|" + strconv.Itoa(c.unused)
	if seen[name] {
		return
	}
	seen[name] = true
	for _, id := range open {
		if has(c.done, int64(id)) {
			continue
		}
		for _, after := range k.apply(c, k.ops[id], now) {
			after.done = insert(after.done, int64(id))
			k.finish(after, want, open, now, seen, found)
		}
	}
}

func (k *key) apply(c config, o *op, now int64) []config {
	holders := len(c.held) + len(c.there) + c.leaving
	if o.in.Kind == "release" {
		token := o.in.Token
		held := has(c.held, token)
		if o.out.Ret == 1 && !held || o.out.Ret == 0 && held && !k.canGo(token, now) {
			return nil
		}
		c.held = remove(c.held, token)
		return []config{c}
	}
	if o.out.Token == 0 {
		return k.fill(c, o.in.Max-holders, now)
	}
	if o.out.Token <= c.last {
		return nil
	}
	out := []config{}
	for _, room := range k.makeRoom(c, holders-o.in.Max+1, now) {
		room.held = insert(room.held, o.out.Token)
		room.last = o.out.Token
		out = append(out, room)
	}
	return out
}

// makeRoom drops `need` holders that may be gone, in every way that differs.
func (k *key) makeRoom(c config, need int, now int64) []config {
	if need <= 0 {
		return []config{c}
	}
	out := []config{}
	if c.leaving > 0 {
		next := c
		next.leaving--
		out = append(out, k.makeRoom(next, need-1, now)...)
	}
	for _, token := range c.held {
		if k.canGo(token, now) {
			next := c
			next.held = remove(c.held, token)
			out = append(out, k.makeRoom(next, need-1, now)...)
		}
	}
	return out
}

// fill makes `need` grants of unknown outcome count as holders, in every way that differs.
func (k *key) fill(c config, need int, now int64) []config {
	if need <= 0 {
		return []config{c}
	}
	out := []config{}
	if c.unused > 0 {
		next := c
		next.unused--
		next.leaving++
		out = append(out, k.fill(next, need-1, now)...)
	}
	first := sort.Search(len(k.phantoms), func(i int) bool { return k.phantoms[i].goneFrom > now })
	for id := first; id < len(k.phantoms); id++ {
		if k.phantoms[id].from > now || has(c.there, int64(id)) {
			continue
		}
		next := c
		next.there = insert(c.there, int64(id))
		out = append(out, k.fill(next, need-1, now)...)
	}
	return out
}

func has(list []int64, v int64) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

// insert and remove copy: configs share their lists.
func insert(list []int64, v int64) []int64 {
	out := make([]int64, 0, len(list)+1)
	at := sort.Search(len(list), func(i int) bool { return list[i] >= v })
	return append(append(append(out, list[:at]...), v), list[at:]...)
}

func remove(list []int64, v int64) []int64 {
	out := make([]int64, 0, len(list))
	for _, x := range list {
		if x != v {
			out = append(out, x)
		}
	}
	return out
}
