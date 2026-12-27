package sim

import "github.com/tarang802/raft-sim/raft"

// Mutation pairs a seeded bug with the scenario that hunts it and the
// number of seeds within which it must be caught, counting from seed 0.
type Mutation struct {
	Bug      raft.Bug
	Scenario func(seed int64) Scenario
	Within   int
}

// Mutations lists the seeded bugs. Two are caught by the default scenario
// within a few seeds. The others need a rare interleaving, or a feature the
// default leaves off, so their scenarios make it likely:
//
//   - commit-prior-term (Figure 8) is only dangerous while an old-term
//     entry sits on a majority without the new leader's no-op. Single-entry
//     batches keep the two apart; leader isolation and crashes create the
//     conflicting logs and the badly timed leader failure.
//   - late-vote-persist needs a voter to crash between replying and
//     persisting, then vote again in the same term. Three nodes, a narrow
//     election timeout (so candidates collide) and constant crash/restart
//     make that likely.
//   - snapshot-keeps-suffix needs a deposed leader holding stranded entries
//     to be so far behind that it is sent a snapshot. Compacting every few
//     entries and isolating leaders does that.
func Mutations() []Mutation {
	return []Mutation{
		{raft.BugCommitPriorTerm, Figure8Scenario, 500},
		{raft.BugLateVotePersist, SplitVoteCrashScenario, 500},
		{raft.BugSkipUpToDateCheck, DefaultScenario, 50},
		{raft.BugNoTruncate, DefaultScenario, 50},
		{raft.BugSnapshotKeepsSuffix, SnapshotScenario, 50},
	}
}

// Figure8Scenario streams entries one at a time and keeps isolating and
// crashing leaders.
func Figure8Scenario(seed int64) Scenario {
	sc := DefaultScenario(seed)
	sc.Config.MaxBatch = 1
	sc.Nemesis.IntervalMin, sc.Nemesis.IntervalMax = 20*Millisecond, 150*Millisecond
	sc.Nemesis.Pause = 0
	sc.Nemesis.IsolateLeader, sc.Nemesis.Crash, sc.Nemesis.Restart = 5, 4, 5
	sc.Workload.Clients = 8
	sc.Workload.MaxOps = 300
	return sc
}

// SnapshotScenario compacts the log every few entries, so nodes that fall
// behind have to be caught up by snapshot.
func SnapshotScenario(seed int64) Scenario {
	sc := DefaultScenario(seed)
	sc.Config.SnapshotEvery = 5
	sc.Nemesis.IsolateLeader = 5
	sc.Workload.Clients = 8
	sc.Workload.MaxOps = 300
	return sc
}

// SplitVoteCrashScenario runs three nodes with near-identical election
// timeouts and crashes and restarts them every few milliseconds.
func SplitVoteCrashScenario(seed int64) Scenario {
	sc := DefaultScenario(seed)
	sc.Config.Nodes = 3
	sc.Config.ElectionMin, sc.Config.ElectionMax = 150*Millisecond, 165*Millisecond
	sc.Config.FsyncMin, sc.Config.FsyncMax = 2*Millisecond, 10*Millisecond
	sc.Nemesis = Nemesis{
		Until:       3 * Second,
		IntervalMin: 5 * Millisecond, IntervalMax: 60 * Millisecond,
		Crash: 5, Restart: 6, Heal: 1, Partition: 1,
	}
	return sc
}

// Hunt runs seeds start, start+1, ... with bug switched on until one of them
// fails, trying at most limit seeds. It returns the failing seed's outcome
// and how many seeds it took, or ok=false if none failed.
func Hunt(bug raft.Bug, start int64, limit int, scenario func(seed int64) Scenario) (seed int64, out Outcome, tried int, ok bool) {
	for i := 0; i < limit; i++ {
		seed = start + int64(i)
		out = scenario(seed).WithBugs(bug).Run()
		if out.Err != nil {
			return seed, out, i + 1, true
		}
	}
	return 0, Outcome{}, limit, false
}
