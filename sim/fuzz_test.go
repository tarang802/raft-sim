package sim

import (
	"flag"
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
	gaveUp := 0
	for seed := int64(0); seed < int64(seedCount()); seed++ {
		out := DefaultScenario(seed).Run()
		if out.Err != nil {
			t.Fatalf("seed %d: %v\n%s", seed, out.Err, out.Sim.Trace())
		}
		if out.Lin.GaveUp {
			gaveUp++
		}
		s := out.Sim
		if s.Leader() == raft.None {
			t.Fatalf("seed %d: no leader %v after the nemesis stopped", seed, s.Now()-DefaultNemesis().Until)
		}
		ok := 0
		for _, op := range s.History() {
			if op.Status == OK && op.Call > DefaultNemesis().Until {
				ok++
			}
		}
		if ok == 0 && len(s.History()) < DefaultWorkload().MaxOps {
			t.Fatalf("seed %d: no operation succeeded after the nemesis stopped", seed)
		}
	}
	if gaveUp > 0 {
		t.Errorf("linearizability search gave up on %d seeds", gaveUp)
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
