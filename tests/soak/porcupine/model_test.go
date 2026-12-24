package main

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"
)

// state is "last|token,token|phantoms".
type state struct {
	last     int64
	held     []int64
	phantoms int
}

func decode(s interface{}) state {
	parts := strings.Split(s.(string), "|")
	st := state{}
	st.last, _ = strconv.ParseInt(parts[0], 10, 64)
	if parts[1] != "" {
		for _, t := range strings.Split(parts[1], ",") {
			v, _ := strconv.ParseInt(t, 10, 64)
			st.held = append(st.held, v)
		}
	}
	st.phantoms, _ = strconv.Atoi(parts[2])
	return st
}

func (st state) encode() string {
	sort.Slice(st.held, func(i, j int) bool { return st.held[i] < st.held[j] })
	strs := make([]string, len(st.held))
	for i, v := range st.held {
		strs[i] = strconv.FormatInt(v, 10)
	}
	return fmt.Sprintf("%d|%s|%d", st.last, strings.Join(strs, ","), st.phantoms)
}

func (st state) index(token int64) int {
	for i, v := range st.held {
		if v == token {
			return i
		}
	}
	return -1
}

func (st state) without(token int64) state {
	next := state{last: st.last, phantoms: st.phantoms}
	for _, v := range st.held {
		if v != token {
			next.held = append(next.held, v)
		}
	}
	return next
}

func (st state) with(token int64) state {
	next := state{last: st.last, phantoms: st.phantoms, held: append(append([]int64{}, st.held...), token)}
	if token > next.last {
		next.last = token
	}
	return next
}

func step(s, i, o interface{}) []interface{} {
	st, in, out := decode(s), i.(input), o.(output)
	holders := len(st.held) + st.phantoms
	switch in.Kind {
	case "grant":
		if out.Unknown {
			// Not applied, or applied with a token nobody saw.
			next := st
			next.phantoms++
			return []interface{}{st.encode(), next.encode()}
		}
		if out.Token == 0 {
			if holders >= in.Max {
				return []interface{}{st.encode()}
			}
			return nil
		}
		if holders < in.Max && out.Token > st.last {
			return []interface{}{st.with(out.Token).encode()}
		}
		return nil
	case "release":
		held := st.index(in.Token) >= 0
		if out.Unknown {
			if held {
				return []interface{}{st.encode(), st.without(in.Token).encode()}
			}
			return []interface{}{st.encode()}
		}
		if out.Ret == 1 && held {
			return []interface{}{st.without(in.Token).encode()}
		}
		if out.Ret == 0 && !held {
			return []interface{}{st.encode()}
		}
		return nil
	case "expire":
		if in.Token == 0 {
			if st.phantoms > 0 {
				next := st
				next.phantoms--
				return []interface{}{st.encode(), next.encode()}
			}
			return []interface{}{st.encode()}
		}
		if st.index(in.Token) >= 0 {
			return []interface{}{st.encode(), st.without(in.Token).encode()}
		}
		return []interface{}{st.encode()}
	}
	return nil
}

var nondeterministic = porcupine.NondeterministicModel{
	Init:  func() []interface{} { return []interface{}{"0||0"} },
	Step:  step,
	Equal: func(a, b interface{}) bool { return a.(string) == b.(string) },
}

var model = nondeterministic.ToModel()

// history is the operations of one key as the general checker takes them.
func history(ops []*op) []porcupine.Operation {
	var out []porcupine.Operation
	client := map[string]int{}
	id := func(name string) int {
		if _, ok := client[name]; !ok {
			client[name] = len(client)
		}
		return client[name]
	}
	for _, o := range ops {
		if o.typ == "fail" {
			continue
		}
		out = append(out, porcupine.Operation{ClientId: id(o.client), Input: o.in, Call: o.start, Output: o.out, Return: o.end})
		if o.in.Kind == "grant" && (o.typ != "ok" || o.out.Token != 0) {
			token := o.out.Token
			if o.typ != "ok" {
				token = 0
			}
			out = append(out, porcupine.Operation{ClientId: id("expiry"), Input: input{Kind: "expire", Token: token},
				Call: o.start + o.ttlNs, Output: output{}, Return: math.MaxInt64})
		}
	}
	return out
}

// random makes a history of a correct server, then spoils one answer in half of them. At most
// one grant has an unknown outcome: the general model lets any phantom expire for any other.
func random(r *rand.Rand) []*op {
	const clients, ttl = 3, 40
	max := 1 + r.Intn(2)
	kinds := []string{"ok", "ok", "ok", "ok", "ok", "info"}
	held := map[int64]int64{} // token: expiry
	mine := make([]int64, clients)
	free := make([]int64, clients)
	last, phantom := int64(0), false
	var ops []*op
	type point struct {
		at int64
		o  *op
		c  int
	}
	for n := 4 + r.Intn(9); n > 0; n-- {
		c := r.Intn(clients)
		start := free[c] + int64(1+r.Intn(12))
		o := &op{start: start, client: strconv.Itoa(c), typ: kinds[r.Intn(len(kinds))], ttlNs: ttl}
		ops = append(ops, o)
		o.end = start + int64(1+r.Intn(15))
		free[c] = o.end
		o.in = input{Kind: "grant", Max: max}
		if r.Intn(2) == 0 {
			o.in = input{Kind: "release"}
		}
	}
	points := []point{}
	for _, o := range ops {
		c, _ := strconv.Atoi(o.client)
		points = append(points, point{o.start + r.Int63n(o.end-o.start+1), o, c})
	}
	sort.SliceStable(points, func(a, b int) bool { return points[a].at < points[b].at })
	for _, p := range points {
		for token, until := range held {
			if until <= p.at {
				delete(held, token)
			}
		}
		if p.o.in.Kind == "grant" {
			if p.o.typ == "info" && phantom {
				p.o.typ = "ok"
			}
			if len(held) < max {
				last += int64(1 + r.Intn(3))
				held[last] = p.at + ttl
				p.o.out.Token = last
				if p.o.typ == "ok" {
					mine[p.c] = last
				}
			}
			phantom = phantom || p.o.typ == "info"
		} else {
			p.o.in.Token = mine[p.c]
			if mine[p.c] == 0 {
				p.o.in.Token = 9999
			}
			if _, ok := held[p.o.in.Token]; ok {
				p.o.out.Ret = 1
				delete(held, p.o.in.Token)
			}
		}
		if p.o.typ == "info" {
			p.o.out, p.o.end = output{Unknown: true}, math.MaxInt64
		}
	}
	if o := ops[r.Intn(len(ops))]; r.Intn(2) == 0 && o.typ == "ok" {
		if o.in.Kind == "release" {
			o.out.Ret = 1 - o.out.Ret
		} else if o.out.Token != 0 {
			o.out.Token = 0
		} else {
			o.out.Token = 1 + r.Int63n(last+2)
		}
	}
	return ops
}

func TestAgreesWithTheGeneralChecker(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	verdicts := map[bool]int{}
	for i := 0; i < 20000; i++ {
		ops := random(r)
		sort.SliceStable(ops, func(a, b int) bool { return ops[a].start < ops[b].start })
		want := porcupine.CheckOperations(model, history(ops))
		got, decided := linearizable(ops, time.Now().Add(time.Minute))
		if !decided || got != want {
			for _, o := range ops {
				t.Logf("%+v", *o)
			}
			t.Fatalf("history %d: linearizable %v (decided %v), the general checker says %v", i, got, decided, want)
		}
		verdicts[got]++
	}
	if verdicts[true] < 1000 || verdicts[false] < 1000 {
		t.Fatalf("too few of one kind: %v", verdicts)
	}
	t.Log(verdicts)
}
