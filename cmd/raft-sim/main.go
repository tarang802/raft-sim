// Command raft-sim runs seeded simulations of the Raft cluster.
//
//	raft-sim run -seed 7                  one seed: trace tail, stats, linearizability
//	raft-sim run -seed 96 -bug commit-prior-term -scenario figure8
//	raft-sim fuzz -seeds 2000             many seeds; prints any that fail
//	raft-sim hunt -bug no-truncate        seeds until a seeded bug is caught
//	raft-sim demo                         the stale-leader walkthrough
//	raft-sim experiments                  the measurements in EXPERIMENTS.md
package main

import (
	"flag"
	"fmt"
	"os"
	"sort"
	"strings"

	"github.com/tarang802/raft-sim/raft"
	"github.com/tarang802/raft-sim/sim"
)

var scenarios = map[string]func(int64) sim.Scenario{
	"default":    sim.DefaultScenario,
	"figure8":    sim.Figure8Scenario,
	"split-vote": sim.SplitVoteCrashScenario,
	"snapshot":   sim.SnapshotScenario,
}

func scenarioNames() string {
	names := make([]string, 0, len(scenarios))
	for n := range scenarios {
		names = append(names, n)
	}
	sort.Strings(names)
	return strings.Join(names, ", ")
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	cmd, args := os.Args[1], os.Args[2:]
	var err error
	switch cmd {
	case "run":
		err = cmdRun(args)
	case "fuzz":
		err = cmdFuzz(args)
	case "hunt":
		err = cmdHunt(args)
	case "demo":
		err = cmdDemo(args)
	case "experiments":
		err = cmdExperiments(args)
	default:
		usage()
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: raft-sim run|fuzz|hunt|demo|experiments [flags]  (raft-sim <cmd> -h for flags)")
	os.Exit(2)
}

type common struct {
	scenario string
	bug      string
	nodes    int
	drop     float64
	dup      float64
}

func (c *common) register(fs *flag.FlagSet) {
	fs.StringVar(&c.scenario, "scenario", "default", "fault profile: "+scenarioNames())
	fs.StringVar(&c.bug, "bug", "none", "seeded bugs, comma separated: "+allBugNames())
	fs.IntVar(&c.nodes, "nodes", 0, "cluster size (0 keeps the scenario's)")
	fs.Float64Var(&c.drop, "drop", -1, "message drop probability (-1 keeps the scenario's)")
	fs.Float64Var(&c.dup, "dup", -1, "message duplicate probability (-1 keeps the scenario's)")
}

func (c *common) build() (func(int64) sim.Scenario, error) {
	base, ok := scenarios[c.scenario]
	if !ok {
		return nil, fmt.Errorf("unknown scenario %q (have %s)", c.scenario, scenarioNames())
	}
	bug, err := raft.ParseBug(c.bug)
	if err != nil {
		return nil, err
	}
	return func(seed int64) sim.Scenario {
		sc := base(seed).WithBugs(bug)
		if c.nodes > 0 {
			sc.Config.Nodes = c.nodes
		}
		if c.drop >= 0 {
			sc.Config.DropRate = c.drop
		}
		if c.dup >= 0 {
			sc.Config.DupRate = c.dup
		}
		return sc
	}, nil
}

func allBugNames() string {
	var names []string
	for _, b := range raft.AllBugs() {
		names = append(names, b.String())
	}
	return strings.Join(names, ", ")
}

func cmdRun(args []string) error {
	fs := flag.NewFlagSet("run", flag.ExitOnError)
	var c common
	c.register(fs)
	seed := fs.Int64("seed", 0, "seed to run")
	tail := fs.Int("trace", 60, "trace events to print (0 prints all)")
	history := fs.Bool("history", false, "print the client history")
	fs.Parse(args)
	build, err := c.build()
	if err != nil {
		return err
	}
	sc := build(*seed)
	sc.Config.TraceLimit = *tail
	out := sc.Run()
	s := out.Sim
	fmt.Print(s.Trace())
	if *history {
		fmt.Println("\nhistory:")
		for _, op := range s.History() {
			fmt.Println(" ", op)
		}
	}
	st := s.Stats()
	fmt.Printf("\nseed %d, scenario %s, bugs %s: %.0fms simulated, %d steps, trace hash %016x\n",
		*seed, c.scenario, sc.Config.Bugs, float64(s.Now())/1000, st.Steps, s.Trace().Hash())
	fmt.Printf("messages: %d sent, %d delivered, %d dropped, %d duplicated\n", st.Sent, st.Delivered, st.Dropped, st.Duplicated)
	if sc.Config.SnapshotEvery > 0 {
		fmt.Printf("snapshots: %d taken, %d delivered to lagging nodes\n", st.Compacted, st.Installed)
	}
	counts := map[sim.Status]int{}
	for _, op := range s.History() {
		counts[op.Status]++
	}
	fmt.Printf("client ops: %d ok, %d fail, %d unknown, %d pending\n", counts[sim.OK], counts[sim.Fail], counts[sim.Unknown], counts[sim.Pending])
	if out.Err != nil {
		return fmt.Errorf("FAILED: %v", out.Err)
	}
	fmt.Println("invariants held; history", out.Lin)
	return nil
}

func cmdFuzz(args []string) error {
	fs := flag.NewFlagSet("fuzz", flag.ExitOnError)
	var c common
	c.register(fs)
	n := fs.Int("seeds", 1000, "number of seeds")
	start := fs.Int64("start", 0, "first seed")
	fs.Parse(args)
	build, err := c.build()
	if err != nil {
		return err
	}
	failed := 0
	for seed := *start; seed < *start+int64(*n); seed++ {
		if out := build(seed).Run(); out.Err != nil {
			failed++
			fmt.Printf("seed %d: %v\n", seed, out.Err)
		}
	}
	fmt.Printf("%d seeds, %d failed\n", *n, failed)
	if failed > 0 {
		return fmt.Errorf("replay any failure with: raft-sim run -seed N -scenario %s -bug %s", c.scenario, c.bug)
	}
	return nil
}

func cmdHunt(args []string) error {
	fs := flag.NewFlagSet("hunt", flag.ExitOnError)
	var c common
	c.register(fs)
	limit := fs.Int("limit", 2000, "give up after this many seeds")
	start := fs.Int64("start", 0, "first seed")
	fs.Parse(args)
	build, err := c.build()
	if err != nil {
		return err
	}
	bug, _ := raft.ParseBug(c.bug)
	if bug == 0 {
		return fmt.Errorf("hunt needs -bug")
	}
	seed, out, tried, ok := sim.Hunt(bug, *start, *limit, build)
	if !ok {
		return fmt.Errorf("%s not caught in %d seeds", bug, tried)
	}
	fmt.Printf("%s caught on seed %d after %d seeds: %v\n", bug, seed, tried, out.Err)
	fmt.Printf("replay: raft-sim run -seed %d -scenario %s -bug %s\n", seed, c.scenario, c.bug)
	return nil
}

func cmdDemo(args []string) error {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	seed := fs.Int64("seed", 0, "seed")
	full := fs.Bool("full", false, "print every trace event, including message deliveries")
	fs.Parse(args)
	s, rep, err := sim.StaleLeaderDemo(*seed)
	for _, e := range s.Trace().Events() {
		if *full || (e.Kind != sim.TrDeliver && e.Kind != sim.TrDrop && e.Kind != sim.TrClient && e.Kind != sim.TrCommit && e.Kind != sim.TrPropose) {
			fmt.Println(e)
		}
	}
	fmt.Println()
	if err != nil {
		return err
	}
	fmt.Println(rep)
	return nil
}
