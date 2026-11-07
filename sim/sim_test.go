package sim

import (
	"fmt"
	"testing"

	"github.com/tarang802/raft-sim/raft"
)

func config(seed int64, nodes int) Config {
	cfg := DefaultConfig()
	cfg.Seed, cfg.Nodes = seed, nodes
	return cfg
}

func mustRun(t *testing.T, s *Sim, until Time) {
	t.Helper()
	if err := s.Run(until); err != nil {
		t.Fatalf("seed %d: %v\n%s", s.Config().Seed, err, s.Trace())
	}
}

func waitForLeader(t *testing.T, s *Sim, limit Time) raft.NodeID {
	t.Helper()
	for deadline := s.Now() + limit; s.Now() < deadline; {
		mustRun(t, s, s.Now()+10*Millisecond)
		if l := s.Leader(); l != raft.None {
			return l
		}
	}
	t.Fatalf("no leader within %v ms", limit/Millisecond)
	return raft.None
}

func TestThreeNodeElection(t *testing.T) {
	for seed := int64(0); seed < 50; seed++ {
		s := New(config(seed, 3))
		leader := waitForLeader(t, s, 2*Second)
		mustRun(t, s, s.Now()+2*Second)
		if s.Leader() != leader {
			t.Fatalf("seed %d: leadership changed from n%d to n%d on a healthy network", seed, leader, s.Leader())
		}
		for id := raft.NodeID(1); id <= 3; id++ {
			if got := s.Node(id).Leader(); got != leader {
				t.Fatalf("seed %d: n%d follows n%d, want n%d", seed, id, got, leader)
			}
		}
	}
}

// TestSameSeedSameTrace is the replay guarantee: everything that happens is a
// function of the seed.
func TestSameSeedSameTrace(t *testing.T) {
	run := func(seed int64) (string, uint64) {
		cfg := config(seed, 5)
		cfg.DropRate, cfg.DupRate, cfg.TraceLimit = 0.05, 0.05, 0
		s := New(cfg)
		s.AddWorkload(DefaultWorkload())
		s.AddNemesis(DefaultNemesis())
		mustRun(t, s, 5*Second)
		return s.Trace().String(), s.Trace().Hash()
	}
	a, ha := run(42)
	b, hb := run(42)
	if a != b || ha != hb {
		t.Fatal("same seed produced different traces")
	}
	if _, hc := run(43); hc == ha {
		t.Fatal("different seeds produced the same trace")
	}
}

func TestReplication(t *testing.T) {
	s := New(config(1, 5))
	leader := waitForLeader(t, s, 2*Second)
	for i := 0; i < 20; i++ {
		s.Propose(leader, []byte(fmt.Sprint(i)))
	}
	mustRun(t, s, s.Now()+500*Millisecond)
	for id := raft.NodeID(1); id <= 5; id++ {
		var got []string
		for _, e := range s.Applied(id) {
			if e.Data != nil {
				got = append(got, string(e.Data))
			}
		}
		if len(got) != 20 || got[0] != "0" || got[19] != "19" {
			t.Fatalf("n%d applied %v", id, got)
		}
	}
}

func TestSingleNode(t *testing.T) {
	s := New(config(1, 1))
	leader := waitForLeader(t, s, 2*Second)
	s.Propose(leader, []byte("x"))
	mustRun(t, s, s.Now()+100*Millisecond)
	if n := len(s.Applied(leader)); n != 2 { // no-op + x
		t.Fatalf("applied %d entries, want 2", n)
	}
}

// TestUnsyncedWritesAreLost checks the virtual disk: a crash keeps only what
// was synced.
func TestUnsyncedWritesAreLost(t *testing.T) {
	cfg := config(3, 3)
	cfg.FsyncMin, cfg.FsyncMax = 50*Millisecond, 50*Millisecond // make the window easy to hit
	s := New(cfg)
	leader := waitForLeader(t, s, 3*Second)
	mustRun(t, s, s.Now()+200*Millisecond)
	durable := len(s.host(leader).disk.durable.Log)
	s.Propose(leader, []byte("doomed"))
	if got := len(s.Node(leader).Log()); got != durable+1 {
		t.Fatalf("in-memory log has %d entries, want %d", got, durable+1)
	}
	s.Crash(leader)
	s.Restart(leader)
	if got := len(s.Node(leader).Log()); got != durable {
		t.Fatalf("after restart log has %d entries, want the %d that were synced", got, durable)
	}
}

func TestPausedNodeDefersWork(t *testing.T) {
	s := New(config(2, 3))
	leader := waitForLeader(t, s, 2*Second)
	term := s.Node(leader).Term()
	s.Pause(leader, 1*Second)
	mustRun(t, s, s.Now()+900*Millisecond)
	// The others elect someone else while the old leader is frozen, still believing it leads.
	if s.Node(leader).Role() != raft.Leader || s.Node(leader).Term() != term {
		t.Fatal("paused node changed state")
	}
	newLeader := s.Leader()
	if newLeader == leader || newLeader == raft.None {
		t.Fatalf("expected a new leader, got n%d", newLeader)
	}
	mustRun(t, s, s.Now()+500*Millisecond)
	if s.Node(leader).Role() == raft.Leader {
		t.Fatal("old leader did not step down after its pause")
	}
}
