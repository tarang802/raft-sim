package sim

import (
	"errors"
	"flag"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tarang802/raft-sim/kv"
	"github.com/tarang802/raft-sim/raft"
)

var seeds = flag.Int("seeds", 2000, "seeds for the fuzz tests (-short uses 200)")

func seedCount() int {
	if testing.Short() {
		return 200
	}
	return *seeds
}

// TestFuzzCorrectCore: every invariant holds and every history is
// linearizable across thousands of seeds of crashes, partitions, pauses,
// loss and duplication. The cluster must also recover once the nemesis stops.
func TestFuzzCorrectCore(t *testing.T) {
	eachSeed(t, seedCount(), func(seed int64) error {
		out := DefaultScenario(seed).Run()
		if err := healthy(out); err != nil {
			return err
		}
		history, ok := out.Sim.History(), 0
		for _, op := range history {
			if op.Status == OK && op.Call > DefaultNemesis().Until {
				ok++
			}
		}
		if ok == 0 && len(history) < DefaultWorkload().MaxOps {
			return errors.New("no operation succeeded after the nemesis stopped")
		}
		return nil
	})
}

// healthy reports why a finished run is not acceptable for the correct core.
func healthy(out Outcome) error {
	switch {
	case out.Err != nil:
		return fmt.Errorf("%v\n%s", out.Err, out.Sim.Trace())
	case out.Lin.GaveUp:
		return errors.New("linearizability search gave up")
	case out.Sim.Leader() == raft.None:
		return errors.New("no leader after the nemesis stopped")
	}
	return nil
}

// eachSeed runs f for seeds 0..n-1 on every core and reports the lowest one
// that failed. Seeds share nothing, so running them together changes no result.
func eachSeed(t *testing.T, n int, f func(seed int64) error) {
	t.Helper()
	var (
		wg   sync.WaitGroup
		next atomic.Int64
		mu   sync.Mutex
		bad  = int64(-1)
		why  error
	)
	for w := 0; w < runtime.GOMAXPROCS(0); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				seed := next.Add(1) - 1
				mu.Lock()
				stop := bad >= 0
				mu.Unlock()
				if stop || seed >= int64(n) {
					return
				}
				if err := f(seed); err != nil {
					mu.Lock()
					if bad < 0 || seed < bad {
						bad, why = seed, err
					}
					mu.Unlock()
				}
			}
		}()
	}
	wg.Wait()
	if bad >= 0 {
		t.Fatalf("seed %d: %v", bad, why)
	}
}

// TestRetriedCommandsApplyOnce: with lossy links clients retry a lot, and
// the same (client, seq) often lands in the log more than once. Each must
// take effect once.
func TestRetriedCommandsApplyOnce(t *testing.T) {
	duplicates := 0
	for seed := int64(0); seed < 50; seed++ {
		sc := DefaultScenario(seed)
		sc.Config.DropRate, sc.Config.DupRate = 0.2, 0.1
		out := sc.Run()
		if out.Err != nil {
			t.Fatalf("seed %d: %v", seed, out.Err)
		}
		s := out.Sim
		for id := raft.NodeID(1); id <= raft.NodeID(sc.Config.Nodes); id++ {
			seen := map[waiterKey]int{}
			for _, e := range s.Applied(id) {
				if e.Data == nil {
					continue
				}
				cmd := mustDecode(t, e.Data)
				seen[waiterKey{cmd.Client, cmd.Seq}]++
			}
			st := s.Store(id)
			if st.Applied+st.Duplicates != countEntries(s.Applied(id)) {
				t.Fatalf("seed %d n%d: applied %d + duplicates %d != %d log entries", seed, id, st.Applied, st.Duplicates, countEntries(s.Applied(id)))
			}
			if st.Applied > len(seen) {
				t.Fatalf("seed %d n%d: %d commands took effect but only %d distinct ones exist", seed, id, st.Applied, len(seen))
			}
			duplicates += st.Duplicates
		}
	}
	if duplicates == 0 {
		t.Fatal("no retried command ever reached the log; the test proves nothing")
	}
}

func mustDecode(t *testing.T, b []byte) kv.Command {
	t.Helper()
	c, err := kv.Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func countEntries(entries []raft.Entry) int {
	n := 0
	for _, e := range entries {
		if e.Data != nil {
			n++
		}
	}
	return n
}
