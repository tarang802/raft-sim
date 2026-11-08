package sim

import (
	"testing"

	"github.com/tarang802/raft-sim/raft"
)

func TestStaleLeaderDiscardsUncommittedEntries(t *testing.T) {
	for seed := int64(0); seed < 20; seed++ {
		s, rep, err := StaleLeaderDemo(seed)
		if err != nil {
			t.Fatalf("seed %d: %v\n%s", seed, err, s.Trace())
		}
		if rep.NewLeader == raft.None || rep.NewLeader == rep.OldLeader {
			t.Fatalf("seed %d: majority did not elect a new leader: %v", seed, rep)
		}
		if rep.Stranded < 5 {
			t.Fatalf("seed %d: isolated leader should hold at least the 5 stranded proposals: %v", seed, rep)
		}
		if rep.Survivors != 0 {
			t.Fatalf("seed %d: uncommitted entries of the old term survived: %v", seed, rep)
		}
		if s.Node(rep.OldLeader).Role() == raft.Leader {
			t.Fatalf("seed %d: old leader still leads after rejoining", seed)
		}
	}
}
