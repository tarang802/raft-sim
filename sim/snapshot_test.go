package sim

import (
	"sync/atomic"
	"testing"

	"github.com/tarang802/raft-sim/raft"
)

// TestLaggingNodeCatchesUpBySnapshot cuts a follower off until the entries
// it needs are gone everywhere, then checks that it recovers the same state.
func TestLaggingNodeCatchesUpBySnapshot(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		cfg := config(seed, 3)
		cfg.SnapshotEvery = 10
		s := New(cfg)
		w := DefaultWorkload()
		w.Until = 2 * Second
		s.AddWorkload(w)
		leader := waitForLeader(t, s, 2*Second)
		lagging := leader%3 + 1
		s.Isolate(lagging)
		mustRun(t, s, s.Now()+1500*Millisecond)
		if behind, first := s.Node(lagging).LastIndex(), s.Node(leader).Snapshot().Index; behind >= first {
			t.Fatalf("seed %d: follower at %d is not behind the leader's snapshot at %d", seed, behind, first)
		}
		s.Heal()
		mustRun(t, s, s.Now()+2*Second)
		if s.Stats().Installed == 0 {
			t.Fatalf("seed %d: no snapshot was sent", seed)
		}
		want := string(s.Store(s.Leader()).Snapshot())
		for id := raft.NodeID(1); id <= 3; id++ {
			if got := string(s.Store(id).Snapshot()); got != want {
				t.Fatalf("seed %d: n%d state differs:\n%s\n%s", seed, id, got, want)
			}
			if n := len(s.Node(id).Log()); n > 2*cfg.SnapshotEvery {
				t.Fatalf("seed %d: n%d still keeps %d log entries", seed, id, n)
			}
		}
	}
}

// TestRestartFromSnapshot checks that a node recovers state it can no longer
// replay from its log.
func TestRestartFromSnapshot(t *testing.T) {
	cfg := config(1, 3)
	cfg.SnapshotEvery = 10
	s := New(cfg)
	w := DefaultWorkload()
	w.Until = Second
	s.AddWorkload(w)
	mustRun(t, s, 2*Second)
	id := s.Leader()%3 + 1
	want := string(s.Store(id).Snapshot())
	s.Crash(id)
	s.Restart(id)
	if s.Node(id).Snapshot().Index == 0 {
		t.Fatal("node restarted without a snapshot")
	}
	mustRun(t, s, s.Now()+Second)
	if got := string(s.Store(id).Snapshot()); got != want {
		t.Fatalf("state after restart differs:\n%s\n%s", got, want)
	}
}

// TestFuzzWithSnapshots is TestFuzzCorrectCore with aggressive compaction.
func TestFuzzWithSnapshots(t *testing.T) {
	var installed atomic.Int64
	eachSeed(t, seedCount(), func(seed int64) error {
		out := SnapshotScenario(seed).Run()
		installed.Add(int64(out.Sim.Stats().Installed))
		return healthy(out)
	})
	if installed.Load() == 0 {
		t.Fatal("no snapshot was ever sent; the test proves nothing")
	}
	t.Logf("%d snapshots delivered", installed.Load())
}
