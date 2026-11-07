package lincheck

import (
	"math/rand"
	"testing"
)

// A register: write(v) or read() -> v. Out of -1 marks an unknown result.
type regIn struct {
	write bool
	v     int
}

var register = Model[int, regIn, int]{
	Init: func() int { return 0 },
	Step: func(s int, in regIn, out int) (bool, int) {
		if in.write {
			return true, in.v
		}
		return out == -1 || out == s, s
	},
}

func w(v int, call, ret int64) Op[regIn, int] { return Op[regIn, int]{regIn{true, v}, 0, call, ret} }
func r(v int, call, ret int64) Op[regIn, int] { return Op[regIn, int]{regIn{false, 0}, v, call, ret} }

func TestVerdicts(t *testing.T) {
	cases := []struct {
		name string
		ops  []Op[regIn, int]
		want Verdict
	}{
		{"empty", nil, Ok},
		{"sequential", []Op[regIn, int]{w(1, 0, 1), r(1, 2, 3)}, Ok},
		{"stale read after write returned", []Op[regIn, int]{w(1, 0, 1), r(0, 2, 3)}, Illegal},
		{"concurrent read may see either", []Op[regIn, int]{w(1, 0, 10), r(0, 1, 2), r(1, 3, 4)}, Ok},
		{"reads cannot go back in time", []Op[regIn, int]{w(1, 0, 10), r(1, 1, 2), r(0, 3, 4)}, Illegal},
		{"touching ops are concurrent", []Op[regIn, int]{w(1, 0, 5), r(0, 5, 6)}, Ok},
		{"unknown write may take effect late", []Op[regIn, int]{w(1, 0, Unknown), r(0, 1, 2), r(1, 3, 4)}, Ok},
		{"unknown write may never take effect", []Op[regIn, int]{w(1, 0, Unknown), r(0, 5, 6)}, Ok},
		{"unknown write cannot take effect before its call", []Op[regIn, int]{r(2, 0, 1), w(2, 2, Unknown)}, Illegal},
		{"two writers, read order must agree", []Op[regIn, int]{
			w(1, 0, 10), w(2, 0, 10), r(1, 11, 12), r(2, 13, 14), r(1, 15, 16),
		}, Illegal},
	}
	for _, tc := range cases {
		if got := Check(register, tc.ops, 0).Verdict; got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestStepBudget(t *testing.T) {
	var ops []Op[regIn, int]
	for i := 0; i < 40; i++ {
		ops = append(ops, w(i, 0, 100))
	}
	ops = append(ops, r(-2, 101, 102)) // impossible value forces a full search
	if got := Check(register, ops, 1000).Verdict; got != GaveUp {
		t.Fatalf("got %v, want gave up", got)
	}
}

// TestAgainstBruteForce compares the search with trying every permutation on
// small random histories.
func TestAgainstBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for iter := 0; iter < 2000; iter++ {
		n := 1 + rng.Intn(6)
		ops := make([]Op[regIn, int], n)
		for i := range ops {
			call := int64(rng.Intn(20))
			ret := call + int64(rng.Intn(10))
			if rng.Intn(8) == 0 {
				ret = Unknown
			}
			switch {
			case rng.Intn(2) == 0:
				ops[i] = w(1+rng.Intn(3), call, ret)
			case ret == Unknown:
				ops[i] = r(-1, call, ret) // an unknown read never reported a value
			default:
				ops[i] = r(rng.Intn(4), call, ret)
			}
		}
		want := bruteForce(ops)
		got := Check(register, ops, 0).Verdict == Ok
		if got != want {
			t.Fatalf("iteration %d: search says %v, brute force says %v for %+v", iter, got, want, ops)
		}
	}
}

func bruteForce(ops []Op[regIn, int]) bool {
	// Unknown ops may be dropped entirely; known ops must all be placed.
	used := make([]bool, len(ops))
	var rec func(state int) bool
	rec = func(state int) bool {
		done := true
		for i, op := range ops {
			if !used[i] && op.Return != Unknown {
				done = false
			}
		}
		if done {
			return true
		}
		for i, op := range ops {
			if used[i] {
				continue
			}
			// i may go next only if no unplaced op returned before i was called.
			ok := true
			for j, other := range ops {
				if j != i && !used[j] && other.Return != Unknown && other.Return < op.Call {
					ok = false
					break
				}
			}
			if !ok {
				continue
			}
			legal, next := register.Step(state, op.In, op.Out)
			if !legal {
				continue
			}
			used[i] = true
			if rec(next) {
				return true
			}
			used[i] = false
		}
		return false
	}
	return rec(0)
}
