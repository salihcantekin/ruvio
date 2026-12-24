// Command porcupine checks that the history of every LEASE and SEMAPHORE key written by the soak
// tool is linearizable (see ../ruvio_soak/primitives.py for the format).
//
//	go run . timeout_seconds history.jsonl [more segments in time order...]
//
// It prints one JSON object: keys checked, keys that are not linearizable (`illegal`) and keys
// the search did not finish for (`unknown`). Exit status 0 unless a key is illegal.
//
// The model of one key: a set of held tokens and the largest token granted so far. A grant that
// answered a token needs fewer holders than `max` and a token above every earlier one; a refused
// grant needs `max` holders; a release answering 1 needs the token held, answering 0 needs it
// not held. An operation whose outcome is unknown may or may not have happened. A holder that
// never released expires, which the model allows to happen at any time after its time to live;
// that is looser than the server, so it can miss a violation but never invent one.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"time"
)

type entry struct {
	P    string          `json:"p"`
	I    int             `json:"i"`
	Type string          `json:"type"`
	F    string          `json:"f"`
	K    string          `json:"k"`
	V    json.RawMessage `json:"v"`
	T    int64           `json:"t"`
}

type input struct {
	Kind  string // grant, release, expire
	Max   int
	Token int64 // release and expire; 0 for a phantom (a grant of unknown outcome)
}

type output struct {
	Unknown bool
	Token   int64 // grant: 0 means refused
	Ret     int   // release: 1 or 0
}

type op struct {
	start, end int64
	client     string
	in         input
	out        output
	typ        string
	ttlNs      int64
}

func asInt(raw json.RawMessage) (int64, bool) {
	var v *int64
	if json.Unmarshal(raw, &v) != nil || v == nil {
		return 0, false
	}
	return *v, true
}

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: porcupine timeout_seconds history.jsonl...")
		os.Exit(2)
	}
	timeout := 120 * time.Second
	if s, err := strconv.Atoi(os.Args[1]); err == nil {
		timeout = time.Duration(s) * time.Second
	}

	open := map[string]*op{}
	keyOf := map[string]string{}
	perKey := map[string][]*op{}
	for _, name := range os.Args[2:] {
		file, err := os.Open(name)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		read(file, open, keyOf, perKey)
		file.Close()
	}
	check(perKey, timeout)
}

func read(file *os.File, open map[string]*op, keyOf map[string]string, perKey map[string][]*op) {
	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 1<<20), 1<<26)
	for scanner.Scan() {
		var e entry
		if json.Unmarshal(scanner.Bytes(), &e) != nil {
			continue
		}
		if e.F != "lease" && e.F != "semaphore" && e.F != "release" {
			continue
		}
		id := e.P + "/" + strconv.Itoa(e.I)
		if e.Type == "invoke" {
			o := &op{start: e.T, end: math.MaxInt64, client: e.P, typ: "info"}
			if e.F == "release" {
				token, _ := asInt(e.V)
				o.in = input{Kind: "release", Token: token}
			} else {
				var args []int64
				_ = json.Unmarshal(e.V, &args)
				o.in = input{Kind: "grant", Max: int(args[0])}
				o.ttlNs = args[1] * 1_000_000
			}
			o.out = output{Unknown: true}
			open[id], keyOf[id] = o, e.K
			perKey[e.K] = append(perKey[e.K], o)
			continue
		}
		o := open[id]
		if o == nil {
			continue
		}
		o.typ, o.end = e.Type, e.T
		if e.Type == "ok" {
			v, present := asInt(e.V)
			if o.in.Kind == "grant" {
				o.out = output{Token: v}
				_ = present
			} else {
				o.out = output{Ret: int(v)}
			}
		}
	}

}

func check(perKey map[string][]*op, timeout time.Duration) {
	result := map[string]interface{}{"illegal": []string{}, "unknown": []string{}}
	illegal, unknown := []string{}, []string{}
	keys := make([]string, 0, len(perKey))
	for k := range perKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		legal, decided := linearizable(perKey[key], time.Now().Add(timeout))
		switch {
		case !decided:
			unknown = append(unknown, key)
		case !legal:
			illegal = append(illegal, key)
		}
	}
	result["keys"], result["illegal"], result["unknown"] = len(keys), illegal, unknown
	out, _ := json.Marshal(result)
	fmt.Println(string(out))
	if len(illegal) > 0 {
		os.Exit(1)
	}
}
