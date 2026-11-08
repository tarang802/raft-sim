package sim

import "github.com/tarang802/raft-sim/raft"

// Scenario is one complete, seeded test run: a cluster, a client workload
// and a nemesis, followed by a linearizability check of the history.
type Scenario struct {
	Config   Config
	Workload Workload
	Nemesis  Nemesis
	Duration Time
	LinSteps int // step budget per key for the linearizability search
}

func DefaultScenario(seed int64) Scenario {
	cfg := DefaultConfig()
	cfg.Seed = seed
	cfg.DropRate, cfg.DupRate = 0.02, 0.02
	cfg.TraceLimit = 200
	return Scenario{
		Config:   cfg,
		Workload: DefaultWorkload(),
		Nemesis:  DefaultNemesis(),
		Duration: 5 * Second,
		LinSteps: 2_000_000,
	}
}

type Outcome struct {
	Err error // a *Violation, or nil
	Lin LinReport
	Sim *Sim
}

func (o Outcome) Violation() *Violation {
	v, _ := o.Err.(*Violation)
	return v
}

// Run executes the scenario. The same scenario always yields the same outcome.
func (sc Scenario) Run() Outcome {
	s := New(sc.Config)
	s.AddWorkload(sc.Workload)
	s.AddNemesis(sc.Nemesis)
	out := Outcome{Sim: s}
	if out.Err = s.Run(sc.Duration); out.Err != nil {
		return out
	}
	out.Lin = CheckLinearizability(s.History(), sc.LinSteps)
	if !out.Lin.Ok {
		out.Err = &Violation{Invariant: InvLinearizability, At: s.Now(), Detail: out.Lin.String()}
		s.record(TraceEvent{Kind: TrViolation, Text: out.Err.Error()})
	}
	return out
}

// WithBugs returns a copy of the scenario running a mutated core.
func (sc Scenario) WithBugs(b raft.Bug) Scenario {
	sc.Config.Bugs = b
	return sc
}
