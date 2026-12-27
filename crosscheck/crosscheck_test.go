// Package crosscheck compares this repository's linearizability checker with
// Porcupine. It is a separate module so the main one stays dependency-free.
package crosscheck

import (
	"math"
	"math/rand"
	"testing"

	"github.com/anishathalye/porcupine"

	"github.com/tarang802/raft-sim/kv"
	"github.com/tarang802/raft-sim/sim"
)

type state struct {
	value string
	found bool
}

type output struct {
	res     kv.Result
	unknown bool
}

var model = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		index := map[string]int{}
		var parts [][]porcupine.Operation
		for _, op := range history {
			key := op.Input.(kv.Command).Key
			i, ok := index[key]
			if !ok {
				i = len(parts)
				index[key] = i
				parts = append(parts, nil)
			}
			parts[i] = append(parts[i], op)
		}
		return parts
	},
	Init: func() interface{} { return state{} },
	Step: func(st, in, out interface{}) (bool, interface{}) {
		s, c, o := st.(state), in.(kv.Command), out.(output)
		switch c.Op {
		case kv.Put:
			return true, state{c.Value, true}
		case kv.Get:
			return o.unknown || (o.res.Found == s.found && o.res.Value == s.value), s
		}
		swapped := s.found && s.value == c.Expect
		if !o.unknown && o.res.OK != swapped {
			return false, s
		}
		if swapped {
			return true, state{c.Value, true}
		}
		return true, s
	},
}

func porcupineSays(history []sim.Operation) bool {
	var ops []porcupine.Operation
	for _, op := range history {
		if op.Status == sim.Fail {
			continue
		}
		p := porcupine.Operation{ClientId: op.Cmd.Client, Input: op.Cmd, Call: op.Call, Return: op.Return, Output: output{res: op.Result}}
		if op.Status != sim.OK {
			p.Return, p.Output = math.MaxInt64, output{unknown: true}
		}
		ops = append(ops, p)
	}
	return porcupine.CheckOperations(model, ops)
}

// corrupt makes one successful read report a value some other write produced.
func corrupt(rng *rand.Rand, history []sim.Operation) []sim.Operation {
	h := append([]sim.Operation(nil), history...)
	var reads []int
	var values []string
	for i, op := range h {
		if op.Status == sim.OK && op.Cmd.Op == kv.Get {
			reads = append(reads, i)
		}
		if op.Cmd.Op == kv.Put {
			values = append(values, op.Cmd.Value)
		}
	}
	if len(reads) == 0 || len(values) == 0 {
		return h
	}
	h[reads[rng.Intn(len(reads))]].Result = kv.Result{Value: values[rng.Intn(len(values))], Found: true}
	return h
}

func TestAgreesWithPorcupine(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	legal, illegal := 0, 0
	for seed := int64(0); seed < 300; seed++ {
		out := sim.DefaultScenario(seed).Run()
		if out.Err != nil {
			t.Fatalf("seed %d: %v", seed, out.Err)
		}
		clean := out.Sim.History()
		for i, h := range [][]sim.Operation{clean, corrupt(rng, clean), corrupt(rng, clean)} {
			ours, theirs := sim.CheckLinearizability(h, 0).Ok, porcupineSays(h)
			if ours != theirs {
				t.Fatalf("seed %d variant %d: ours=%v porcupine=%v", seed, i, ours, theirs)
			}
			if ours {
				legal++
			} else {
				illegal++
			}
		}
	}
	t.Logf("agreed on %d linearizable and %d non-linearizable histories", legal, illegal)
	if legal == 0 || illegal == 0 {
		t.Fatal("need both verdicts for the comparison to mean anything")
	}
}
