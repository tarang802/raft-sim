package main

import (
	"flag"
	"fmt"
	"sort"
	"time"

	"github.com/tarang802/raft-sim/kv"
	"github.com/tarang802/raft-sim/raft"
	"github.com/tarang802/raft-sim/sim"
)

func cmdExperiments(args []string) error {
	fs := flag.NewFlagSet("experiments", flag.ExitOnError)
	seeds := fs.Int("seeds", 200, "seeds per data point")
	fs.Parse(args)
	n := *seeds
	fmt.Printf("# raft-sim experiments\n\n%d seeds per data point unless stated. Times are virtual (simulated) milliseconds,\n", n)
	fmt.Println("except checker time, which is wall-clock. Regenerate with `go run ./cmd/raft-sim experiments`.")
	electionConvergence(n)
	unavailability(n)
	messagesPerEntry(n)
	commitLatency(n)
	checkerTime()
	seedsToDetect()
	return nil
}

func ms(t sim.Time) float64 { return float64(t) / float64(sim.Millisecond) }

type dist []float64

func (d dist) pct(p float64) float64 {
	if len(d) == 0 {
		return 0
	}
	s := append(dist(nil), d...)
	sort.Float64s(s)
	return s[min(len(s)-1, int(p*float64(len(s))))]
}

func (d dist) mean() float64 {
	if len(d) == 0 {
		return 0
	}
	t := 0.0
	for _, x := range d {
		t += x
	}
	return t / float64(len(d))
}

// stepUntil advances the simulation in 1ms steps until cond holds or limit passes.
func stepUntil(s *sim.Sim, limit sim.Time, cond func() bool) bool {
	for deadline := s.Now() + limit; s.Now() < deadline; {
		if s.Run(s.Now()+sim.Millisecond) != nil {
			return false
		}
		if cond() {
			return true
		}
	}
	return false
}

func electionConvergence(n int) {
	fmt.Print("\n## Election convergence against timeout range\n\n")
	fmt.Print("Five nodes boot together on a clean network; time until the first leader. The timeout is drawn from [150ms, 150ms + width].\n\n")
	fmt.Println("| width | mean | p50 | p99 | max | mean term reached |")
	fmt.Println("|---|---|---|---|---|---|")
	for _, width := range []sim.Time{5, 15, 50, 150, 300} {
		var d, terms dist
		for seed := 0; seed < n; seed++ {
			cfg := sim.DefaultConfig()
			cfg.Seed = int64(seed)
			cfg.ElectionMin, cfg.ElectionMax = 150*sim.Millisecond, (150+width)*sim.Millisecond
			s := sim.New(cfg)
			if stepUntil(s, 30*sim.Second, func() bool { return s.Leader() != raft.None }) {
				d = append(d, ms(s.Now()))
				terms = append(terms, float64(s.Node(s.Leader()).Term()))
			}
		}
		fmt.Printf("| %dms | %.0f | %.0f | %.0f | %.0f | %.2f |\n", width, d.mean(), d.pct(.5), d.pct(.99), d.pct(1), terms.mean())
	}
}

func unavailability(n int) {
	fmt.Print("\n## Unavailability after leader failure\n\n")
	fmt.Print("A stable five-node cluster loses its leader to a crash; time until a new leader has committed an entry of its own term.\n\n")
	fmt.Println("| timeout range | mean | p50 | p99 | max |")
	fmt.Println("|---|---|---|---|---|")
	for _, r := range [][2]sim.Time{{150, 300}, {300, 600}, {50, 100}} {
		var d dist
		for seed := 0; seed < n; seed++ {
			cfg := sim.DefaultConfig()
			cfg.Seed = int64(seed)
			cfg.ElectionMin, cfg.ElectionMax = r[0]*sim.Millisecond, r[1]*sim.Millisecond
			cfg.Heartbeat = r[0] * sim.Millisecond / 3
			s := sim.New(cfg)
			if !stepUntil(s, 10*sim.Second, func() bool { return s.Leader() != raft.None }) {
				continue
			}
			s.Run(s.Now() + sim.Second)
			old := s.Leader()
			oldTerm := s.Node(old).Term()
			s.Crash(old)
			crashed := s.Now()
			ok := stepUntil(s, 20*sim.Second, func() bool {
				l := s.Leader()
				if l == raft.None || s.Node(l).Term() <= oldTerm {
					return false
				}
				node := s.Node(l)
				return node.Commit() > 0 && node.Log()[node.Commit()-1].Term == node.Term()
			})
			if ok {
				d = append(d, ms(s.Now()-crashed))
			}
		}
		fmt.Printf("| %d-%dms | %.0f | %.0f | %.0f | %.0f |\n", r[0], r[1], d.mean(), d.pct(.5), d.pct(.99), d.pct(1))
	}
}

func committedEntries(s *sim.Sim) int {
	l := s.Leader()
	if l == raft.None {
		return 0
	}
	return int(s.Node(l).Commit())
}

func messagesPerEntry(n int) {
	fmt.Print("\n## Messages per committed entry\n\n")
	fmt.Print("Five nodes, no faults, 4s of closed-loop clients (50 seeds per row). Counts every RPC and response, heartbeats included.\n\n")
	fmt.Println("| clients | committed | messages | per entry |")
	fmt.Println("|---|---|---|---|")
	for _, clients := range []int{1, 4, 16} {
		var msgs, entries int
		for seed := 0; seed < n/4; seed++ {
			cfg := sim.DefaultConfig()
			cfg.Seed = int64(seed)
			s := sim.New(cfg)
			w := sim.DefaultWorkload()
			w.Clients, w.MaxOps = clients, 1_000_000
			s.AddWorkload(w)
			s.Run(4 * sim.Second)
			msgs += s.Stats().Sent
			entries += committedEntries(s)
		}
		fmt.Printf("| %d | %d | %d | %.1f |\n", clients, entries, msgs, float64(msgs)/float64(max(entries, 1)))
	}
}

func commitLatency(n int) {
	fmt.Print("\n## Commit latency against drop and duplicate rates\n\n")
	fmt.Print("Client-observed latency (call to reply) of successful operations, five nodes, no crashes. Message latency is 1-10ms.\n\n")
	fmt.Println("| drop | dup | ops ok | p50 | p90 | p99 |")
	fmt.Println("|---|---|---|---|---|---|")
	for _, drop := range []float64{0, 0.05, 0.1, 0.2} {
		for _, dup := range []float64{0, 0.1} {
			var d dist
			for seed := 0; seed < n/4; seed++ {
				cfg := sim.DefaultConfig()
				cfg.Seed, cfg.DropRate, cfg.DupRate = int64(seed), drop, dup
				s := sim.New(cfg)
				s.AddWorkload(sim.DefaultWorkload())
				s.Run(5 * sim.Second)
				for _, op := range s.History() {
					if op.Status == sim.OK && op.Cmd.Op != kv.Get {
						d = append(d, ms(op.Return-op.Call))
					}
				}
			}
			fmt.Printf("| %.2f | %.2f | %d | %.1f | %.1f | %.1f |\n", drop, dup, len(d), d.pct(.5), d.pct(.9), d.pct(.99))
		}
	}
}

func checkerTime() {
	fmt.Print("\n## Checker time against history length\n\n")
	fmt.Print("Default fault scenario, three keys, 20 seeds per row. Wall-clock time for the per-key search.\n\n")
	fmt.Println("| ops | mean time | max time | mean steps | max steps |")
	fmt.Println("|---|---|---|---|---|")
	for _, ops := range []int{50, 100, 200, 400, 800} {
		var times dist
		var steps dist
		for seed := 0; seed < 20; seed++ {
			sc := sim.DefaultScenario(int64(seed))
			sc.Workload.MaxOps, sc.Workload.Clients = ops, 8
			sc.Workload.Until = 10 * sim.Second
			sc.Duration = 12 * sim.Second
			sc.LinSteps = 0
			out := sc.Run()
			// Re-check outside the scenario to time the search alone.
			start := time.Now()
			rep := sim.CheckLinearizability(out.Sim.History(), 0)
			times = append(times, float64(time.Since(start).Microseconds())/1000)
			steps = append(steps, float64(rep.Steps))
		}
		fmt.Printf("| %d | %.2fms | %.2fms | %.0f | %.0f |\n", ops, times.mean(), times.pct(1), steps.mean(), steps.pct(1))
	}
}

func seedsToDetect() {
	fmt.Print("\n## Seeds needed to detect each mutation\n\n")
	fmt.Print("Each bug is hunted from five starting seeds (0, 10000, 20000, 30000, 40000) with the scenario the mutation suite uses.\n\n")
	fmt.Println("| bug | scenario | stated limit | seeds to detect (5 hunts) | mean | first failure |")
	fmt.Println("|---|---|---|---|---|---|")
	for _, m := range sim.Mutations() {
		var counts []int
		total := 0
		first := ""
		for i := 0; i < 5; i++ {
			_, out, tried, ok := sim.Hunt(m.Bug, int64(i*10000), 5*m.Within, m.Scenario)
			if !ok {
				tried = -1
			} else if first == "" {
				first = out.Violation().Invariant
			}
			counts = append(counts, tried)
			total += tried
		}
		fmt.Printf("| %s | %s | %d | %v | %.1f | %s |\n", m.Bug, scenarioOf(m), m.Within, counts, float64(total)/5, first)
	}
}

func scenarioOf(m sim.Mutation) string {
	probe := m.Scenario(0)
	for name, f := range scenarios {
		other := f(0)
		if other.Config == probe.Config && other.Nemesis == probe.Nemesis {
			return name
		}
	}
	return "?"
}
