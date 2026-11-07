package sim

import "github.com/tarang802/raft-sim/raft"

// Nemesis injects faults at random, from the simulator's seeded generator,
// until Until; then it heals the network and restarts every node so the
// cluster can show it recovers.
type Nemesis struct {
	Until                    Time
	IntervalMin, IntervalMax Time // between faults
	PauseMin, PauseMax       Time

	// Relative weights of each fault.
	Partition, IsolateLeader, Heal, Crash, Restart, Pause int
}

func DefaultNemesis() Nemesis {
	return Nemesis{
		Until:         3 * Second,
		IntervalMin:   50 * Millisecond,
		IntervalMax:   400 * Millisecond,
		PauseMin:      50 * Millisecond,
		PauseMax:      600 * Millisecond,
		Partition:     3,
		IsolateLeader: 2,
		Heal:          3,
		Crash:         3,
		Restart:       4,
		Pause:         2,
	}
}

func (s *Sim) AddNemesis(n Nemesis) {
	s.At(s.now+s.uniform(n.IntervalMin, n.IntervalMax), func() { n.strike(s) })
	s.At(n.Until, func() {
		s.Heal()
		for _, h := range s.hosts {
			s.Restart(h.id)
		}
	})
}

func (n Nemesis) strike(s *Sim) {
	if s.now >= n.Until {
		return
	}
	var alive, dead []raft.NodeID
	for _, h := range s.hosts {
		if h.alive {
			alive = append(alive, h.id)
		} else {
			dead = append(dead, h.id)
		}
	}
	weights := []int{n.Partition, n.IsolateLeader, n.Heal, n.Crash, n.Restart, n.Pause}
	if len(alive) == 0 {
		weights[3], weights[5] = 0, 0
	}
	if len(dead) == 0 {
		weights[4] = 0
	}
	switch pick(s, weights) {
	case 0:
		ids := make([]raft.NodeID, len(s.hosts))
		for i := range ids {
			ids[i] = raft.NodeID(i + 1)
		}
		s.rng.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
		cut := 1 + s.rng.Intn(len(ids)-1)
		s.Partition(ids[:cut], ids[cut:])
	case 1:
		if l := s.Leader(); l != raft.None {
			s.Isolate(l)
		}
	case 2:
		s.Heal()
	case 3:
		s.Crash(alive[s.rng.Intn(len(alive))])
	case 4:
		s.Restart(dead[s.rng.Intn(len(dead))])
	case 5:
		s.Pause(alive[s.rng.Intn(len(alive))], s.uniform(n.PauseMin, n.PauseMax))
	}
	s.At(s.now+s.uniform(n.IntervalMin, n.IntervalMax), func() { n.strike(s) })
}

func pick(s *Sim, weights []int) int {
	total := 0
	for _, w := range weights {
		total += w
	}
	if total == 0 {
		return -1
	}
	r := s.rng.Intn(total)
	for i, w := range weights {
		if r < w {
			return i
		}
		r -= w
	}
	return -1
}
