package sim

import (
	"fmt"

	"github.com/tarang802/raft-sim/kv"
	"github.com/tarang802/raft-sim/raft"
)

// StaleLeaderReport describes one run of the stale-leader demo.
type StaleLeaderReport struct {
	OldLeader, NewLeader raft.NodeID
	OldTerm              uint64
	Stranded             int // entries the leader appended after it was cut off
	Survivors            int // of those, how many any node still holds at the end
	Lin                  LinReport
}

func (r StaleLeaderReport) String() string {
	return fmt.Sprintf("n%d (term %d) was isolated and appended %d entries it could not commit; n%d took over; "+
		"after healing, %d of them survive anywhere; history %s",
		r.OldLeader, r.OldTerm, r.Stranded, r.NewLeader, r.Survivors, r.Lin)
}

// StaleLeaderDemo plays out the textbook scenario. Five nodes elect a
// leader; it is cut off from the other four and keeps accepting writes it
// can never commit; the majority elects a new leader and commits other
// writes; the old leader rejoins and must discard its uncommitted entries;
// and the client history must still be linearizable.
func StaleLeaderDemo(seed int64) (*Sim, StaleLeaderReport, error) {
	cfg := DefaultConfig()
	cfg.Seed, cfg.TraceLimit = seed, 0
	s := New(cfg)
	w := DefaultWorkload()
	w.Until, w.MaxOps = 3*Second, 400
	s.AddWorkload(w)

	var rep StaleLeaderReport
	for s.Leader() == raft.None {
		if err := s.Run(s.Now() + Millisecond); err != nil {
			return s, rep, err
		}
	}
	if err := s.Run(s.Now() + 300*Millisecond); err != nil {
		return s, rep, err
	}
	old := s.Node(s.Leader())
	rep.OldLeader, rep.OldTerm = old.ID(), old.Term()
	// Entries appended before the cut may already be on a majority, and the
	// new leader may legitimately commit them. Anything appended after it
	// can reach nobody, so it must be discarded.
	lastAtCut := old.LastIndex()
	s.Isolate(rep.OldLeader)

	// Clients that still think it leads keep handing it writes; add a few of our own.
	for i := 0; i < 5; i++ {
		cmd := kv.Command{Client: 1000, Seq: uint64(i + 1), Op: kv.Put, Key: "stranded", Value: fmt.Sprint(i)}
		s.Propose(rep.OldLeader, cmd.Encode())
	}
	if err := s.Run(s.Now() + 1500*Millisecond); err != nil {
		return s, rep, err
	}
	rep.NewLeader = s.Leader()
	var stranded []raft.Entry
	for _, e := range old.Log() {
		if e.Index > lastAtCut && e.Term == rep.OldTerm {
			stranded = append(stranded, e)
		}
	}
	rep.Stranded = len(stranded)

	s.Heal()
	if err := s.Run(s.Now() + 2*Second); err != nil {
		return s, rep, err
	}
	for _, e := range stranded {
		for _, h := range s.hosts {
			if lg := h.core.Log(); e.Index <= uint64(len(lg)) && lg[e.Index-1].Term == e.Term {
				rep.Survivors++
				break
			}
		}
	}
	rep.Lin = CheckLinearizability(s.History(), 0)
	if !rep.Lin.Ok {
		return s, rep, &Violation{Invariant: InvLinearizability, At: s.Now(), Detail: rep.Lin.String()}
	}
	return s, rep, nil
}
