// Package checker verifies recorded operation histories for linearizability.
//
// Linearizability is a local property, so the history is checked one key at a
// time with a Wing–Gong style backtracking search over the per-key history:
// an operation may be linearized next only when every operation that finished
// before it started has already been linearized, and its recorded result
// must match the state machine's behaviour at that point.
package checker

import (
	"fmt"
	"strings"
)

// Op is one recorded client operation. Start/End are values of a shared
// monotonic counter taken just before and just after the call.
type Op struct {
	Key    string
	Kind   string // "get", "put", "append"
	Arg    string // value for put/append
	Result string // value returned by get/append
	Found  bool   // get: key existed
	Start  int64
	End    int64
}

// Check reports whether the whole history is linearizable, and if not, the
// key whose subhistory fails.
func Check(history []Op) (bool, string) {
	byKey := make(map[string][]Op)
	for _, op := range history {
		byKey[op.Key] = append(byKey[op.Key], op)
	}
	for key, ops := range byKey {
		if !checkKey(ops) {
			return false, key
		}
	}
	return true, ""
}

func checkKey(ops []Op) bool {
	n := len(ops)
	if n > 24 {
		// The search is exponential in concurrent ops per key; benchmark
		// harnesses keep per-key concurrency windows below this by design.
		// For larger windows, fall back to checking only real-time-ordered
		// prefixes is unsound, so we refuse rather than guess.
		panic(fmt.Sprintf("checker: per-key history too large (%d ops)", n))
	}
	// preds[i]: bitmask of ops that must precede i (ended before i started).
	preds := make([]uint32, n)
	for i := range ops {
		for j := range ops {
			if i != j && ops[j].End < ops[i].Start {
				preds[i] |= 1 << uint(j)
			}
		}
	}
	type state struct {
		done  uint32
		value string // current value; "" with exists=false is modelled by sep
		exist bool
	}
	memo := make(map[string]bool)
	var search func(done uint32, value string, exist bool) bool
	search = func(done uint32, value string, exist bool) bool {
		if done == (1<<uint(n))-1 {
			return true
		}
		key := fmt.Sprintf("%d|%v|%s", done, exist, value)
		if v, seen := memo[key]; seen {
			return v
		}
		memo[key] = false
		for i := 0; i < n; i++ {
			if done&(1<<uint(i)) != 0 {
				continue
			}
			if preds[i]&^done != 0 {
				continue // a predecessor has not been linearized yet
			}
			op := ops[i]
			nv, ne, ok := step(op, value, exist)
			if !ok {
				continue
			}
			if search(done|(1<<uint(i)), nv, ne) {
				memo[key] = true
				return true
			}
		}
		return false
	}
	return search(0, "", false)
}

// step applies op to the abstract state, verifying its recorded result.
func step(op Op, value string, exist bool) (string, bool, bool) {
	switch op.Kind {
	case "put":
		return op.Arg, true, true
	case "append":
		nv := op.Arg
		if exist {
			nv = value + op.Arg
		}
		if op.Result != nv {
			return "", false, false
		}
		return nv, true, true
	case "get":
		if op.Found != exist {
			return "", false, false
		}
		if exist && op.Result != value {
			return "", false, false
		}
		if !exist && op.Result != "" {
			return "", false, false
		}
		return value, exist, true
	}
	return "", false, false
}

// Format renders a history for failure reports.
func Format(history []Op) string {
	var b strings.Builder
	for _, op := range history {
		fmt.Fprintf(&b, "[%d-%d] %s %s %q -> %q (found=%v)\n",
			op.Start, op.End, op.Kind, op.Key, op.Arg, op.Result, op.Found)
	}
	return b.String()
}
