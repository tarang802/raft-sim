package sim

import (
	"fmt"
	"sort"
	"time"

	"github.com/tarang802/raft-sim/kv"
	"github.com/tarang802/raft-sim/lincheck"
)

type regState struct {
	value string
	found bool
}

type regOut struct {
	kv.Result
	unknown bool
}

// registerModel is one key of the store as a sequential specification.
var registerModel = lincheck.Model[regState, kv.Command, regOut]{
	Init: func() regState { return regState{} },
	Step: func(s regState, c kv.Command, out regOut) (bool, regState) {
		switch c.Op {
		case kv.Put:
			return true, regState{c.Value, true}
		case kv.Get:
			return out.unknown || (out.Found == s.found && out.Value == s.value), s
		case kv.CAS:
			swap := s.found && s.value == c.Expect
			if !out.unknown && out.OK != swap {
				return false, s
			}
			if swap {
				return true, regState{c.Value, true}
			}
			return true, s
		}
		return false, s
	},
}

type LinReport struct {
	Ok       bool
	GaveUp   bool          // some key exceeded the step budget; Ok covers only the others
	BadKey   string        // a key with no linearization, if any
	Ops      int           // operations checked (failed ones are dropped)
	Steps    int           // model steps across all keys
	Elapsed  time.Duration // wall-clock time spent checking
	ByKeyOps map[string]int
}

func (r LinReport) String() string {
	switch {
	case !r.Ok:
		return fmt.Sprintf("NOT linearizable: key %q (%d ops, %d steps, %v)", r.BadKey, r.Ops, r.Steps, r.Elapsed)
	case r.GaveUp:
		return fmt.Sprintf("gave up (%d ops, %d steps, %v)", r.Ops, r.Steps, r.Elapsed)
	}
	return fmt.Sprintf("linearizable (%d ops, %d steps, %v)", r.Ops, r.Steps, r.Elapsed)
}

// CheckLinearizability splits the history by key and checks each part.
// Failed operations are left out; pending and unknown ones may take effect
// at any point after their call. maxSteps bounds the search per key.
func CheckLinearizability(history []Operation, maxSteps int) LinReport {
	start := time.Now()
	byKey := map[string][]lincheck.Op[kv.Command, regOut]{}
	for _, op := range history {
		if op.Status == Fail {
			continue
		}
		lop := lincheck.Op[kv.Command, regOut]{In: op.Cmd, Call: op.Call, Return: op.Return, Out: regOut{Result: op.Result}}
		if op.Status != OK {
			lop.Return, lop.Out.unknown = lincheck.Unknown, true
		}
		byKey[op.Cmd.Key] = append(byKey[op.Cmd.Key], lop)
	}
	keys := make([]string, 0, len(byKey))
	for k := range byKey {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	rep := LinReport{Ok: true, ByKeyOps: map[string]int{}}
	for _, k := range keys {
		ops := byKey[k]
		rep.Ops += len(ops)
		rep.ByKeyOps[k] = len(ops)
		res := lincheck.Check(registerModel, ops, maxSteps)
		rep.Steps += res.Steps
		switch res.Verdict {
		case lincheck.Illegal:
			rep.Ok, rep.BadKey = false, k
		case lincheck.GaveUp:
			rep.GaveUp = true
		}
		if !rep.Ok {
			break
		}
	}
	rep.Elapsed = time.Since(start)
	return rep
}
