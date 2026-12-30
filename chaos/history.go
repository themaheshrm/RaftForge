package chaos

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anishathalye/porcupine"
)

// OpKind is a client operation type.
type OpKind string

// Operations the workload issues.
const (
	OpGet OpKind = "get"
	OpPut OpKind = "put"
	OpCAS OpKind = "cas" // set Value iff the key exists and equals Expected
)

// Op is one client operation as the history records it: what was asked,
// what came back, and when, measured on the harness's monotonic clock in
// nanoseconds since the scenario started.
//
// A write whose outcome is unknown (the client gave up: a timeout, a
// crashed server) is Pending: it may take effect at any time after Call,
// or never, so the checker gives it a Return of "infinitely late". A read
// that failed is dropped, since it cannot have changed anything.
type Op struct {
	Process int    `json:"process"` // logical client; a new one after a pending op
	Kind    OpKind `json:"kind"`
	Key     string `json:"key"`

	Value    string `json:"value,omitempty"`    // put/cas: the value written
	Expected string `json:"expected,omitempty"` // cas

	// Results (not meaningful when Pending).
	Found  bool   `json:"found,omitempty"`  // get, failed cas: the key existed
	Result string `json:"result,omitempty"` // get, failed cas: its value
	OK     bool   `json:"ok,omitempty"`     // cas succeeded

	Pending bool  `json:"pending,omitempty"`
	Call    int64 `json:"call"`
	Return  int64 `json:"return"`
}

// History is a concurrent-safe, append-only list of Ops.
type History struct {
	mu    sync.Mutex
	start time.Time
	last  atomic.Int64 // the latest value Now returned
	ops   []Op
}

// NewHistory starts the scenario clock.
func NewHistory() *History { return &History{start: time.Now()} }

// Now is the time since the scenario started, in ns (monotonic). No two
// calls return the same value, and a later call returns a larger one: some
// clocks (Windows) tick so coarsely that dozens of operations would share a
// timestamp, which makes them all look concurrent. The checker then accepts
// more than it should and can take exponential time. The order of the calls
// to Now is itself a real-time order, so breaking ties by it is sound.
func (h *History) Now() int64 {
	for {
		last := h.last.Load()
		now := max(int64(time.Since(h.start)), last+1)
		if h.last.CompareAndSwap(last, now) {
			return now
		}
	}
}

// Add records a finished (or pending) operation.
func (h *History) Add(op Op) {
	h.mu.Lock()
	h.ops = append(h.ops, op)
	h.mu.Unlock()
}

// Ops returns the recorded operations ordered by call time.
func (h *History) Ops() []Op {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := slices.Clone(h.ops)
	slices.SortFunc(out, func(a, b Op) int { return cmp.Compare(a.Call, b.Call) })
	return out
}

// ---- the model ----

// kvState is the value of one key (the model is partitioned by key).
type kvState struct {
	Found bool
	Value string
}

// Model is the sequential specification of the KV store for Porcupine:
// a linearizable store must be explainable as these operations taking
// effect one at a time, each somewhere between its Call and Return.
var Model = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		var keys []string
		for _, o := range history {
			k := o.Input.(Op).Key
			if _, ok := byKey[k]; !ok {
				keys = append(keys, k)
			}
			byKey[k] = append(byKey[k], o)
		}
		slices.Sort(keys)
		out := make([][]porcupine.Operation, 0, len(keys))
		for _, k := range keys {
			out = append(out, byKey[k])
		}
		return out
	},
	Init: func() any { return kvState{} },
	Step: func(state, input, _ any) (bool, any) {
		st, op := state.(kvState), input.(Op)
		switch op.Kind {
		case OpGet:
			return op.Found == st.Found && (!st.Found || op.Result == st.Value), st
		case OpPut:
			return true, kvState{Found: true, Value: op.Value}
		case OpCAS:
			matches := st.Found && st.Value == op.Expected
			if op.Pending {
				// Whatever happened, it happened according to the state.
				if matches {
					return true, kvState{Found: true, Value: op.Value}
				}
				return true, st
			}
			if op.OK != matches {
				return false, st
			}
			if op.OK {
				return true, kvState{Found: true, Value: op.Value}
			}
			// A failed CAS also reports what it saw.
			return op.Found == st.Found && (!st.Found || op.Result == st.Value), st
		}
		return false, st
	},
	Equal: func(a, b any) bool { return a.(kvState) == b.(kvState) },
	DescribeOperation: func(input, _ any) string {
		op := input.(Op)
		pend := ""
		if op.Pending {
			pend = " (outcome unknown)"
		}
		switch op.Kind {
		case OpGet:
			if !op.Found {
				return fmt.Sprintf("get(%s) → absent", op.Key)
			}
			return fmt.Sprintf("get(%s) → %s", op.Key, op.Result)
		case OpPut:
			return fmt.Sprintf("put(%s, %s)%s", op.Key, op.Value, pend)
		default:
			res := "ok"
			switch {
			case op.Pending:
				res = "?"
			case !op.OK && op.Found:
				res = "failed, was " + op.Result
			case !op.OK:
				res = "failed, absent"
			}
			return fmt.Sprintf("cas(%s, %s → %s) → %s%s", op.Key, op.Expected, op.Value, res, pend)
		}
	},
	DescribeState: func(state any) string {
		st := state.(kvState)
		if !st.Found {
			return "absent"
		}
		return st.Value
	},
}

// porcupineHistory converts ops for the checker. Pending ops return after
// every completed op: "never", as far as the history can tell.
func porcupineHistory(ops []Op) []porcupine.Operation {
	var last int64
	for _, o := range ops {
		if !o.Pending {
			last = max(last, o.Return)
		}
	}
	never := min(last+int64(time.Hour), math.MaxInt64/2)
	out := make([]porcupine.Operation, len(ops))
	for i, o := range ops {
		ret := o.Return
		if o.Pending {
			ret = never
		}
		out[i] = porcupine.Operation{ClientId: o.Process, Input: o, Call: o.Call, Output: nil, Return: ret}
	}
	return out
}

// Verdict is the checker's answer for one history.
type Verdict string

// Verdicts.
const (
	Linearizable    Verdict = "ok"
	NotLinearizable Verdict = "VIOLATION"
	CheckTimedOut   Verdict = "unknown" // Porcupine ran out of time
)

// Check runs Porcupine on ops. info is non-nil for a violation and can be
// rendered with Visualize.
func Check(ops []Op, timeout time.Duration) (Verdict, *porcupine.LinearizationInfo) {
	res, info := porcupine.CheckOperationsVerbose(Model, porcupineHistory(ops), timeout)
	switch res {
	case porcupine.Ok:
		return Linearizable, nil
	case porcupine.Illegal:
		return NotLinearizable, &info
	default:
		return CheckTimedOut, nil
	}
}

// Visualize writes Porcupine's interactive HTML view of a failed check:
// every operation on a timeline per client, and the longest prefix of the
// history that does linearize, ending where no order works.
func Visualize(info *porcupine.LinearizationInfo, path string) error {
	return porcupine.VisualizePath(Model, *info, path)
}

// WriteJSON writes v to path, indented.
func WriteJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o600)
}
