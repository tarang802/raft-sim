package sim

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/tarang802/raft-sim/raft"
)

var update = flag.Bool("update", false, "rewrite the mutation regression traces in testdata")

const regressionTail = 80 // trace events kept before the violation

func regressionPath(b raft.Bug) string {
	return filepath.Join("testdata", "mutations", b.String()+".trace")
}

func regressionFile(m Mutation, seed int64, out Outcome) string {
	var b strings.Builder
	fmt.Fprintf(&b, "bug: %s\nseed: %d\nviolation: %v\n\n", m.Bug, seed, out.Err)
	events := out.Sim.Trace().Events()
	if len(events) > regressionTail {
		events = events[len(events)-regressionTail:]
	}
	for _, e := range events {
		b.WriteString(e.String())
		b.WriteByte('\n')
	}
	return b.String()
}

func readSeed(t *testing.T, contents string) int64 {
	t.Helper()
	for _, line := range strings.Split(contents, "\n") {
		if v, ok := strings.CutPrefix(line, "seed: "); ok {
			seed, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return seed
		}
	}
	t.Fatal("no seed line")
	return 0
}

// TestMutationsAreCaught hunts each seeded bug from seed 0 and requires a
// failure within the stated number of seeds. With -update it records the
// catching seed and its trace as a regression file.
func TestMutationsAreCaught(t *testing.T) {
	for _, m := range Mutations() {
		t.Run(m.Bug.String(), func(t *testing.T) {
			seed, out, tried, ok := Hunt(m.Bug, 0, m.Within, m.Scenario)
			if !ok {
				t.Fatalf("not caught within %d seeds", m.Within)
			}
			t.Logf("caught on seed %d after %d seeds: %v", seed, tried, out.Err)
			if *update {
				path := regressionPath(m.Bug)
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(regressionFile(m, seed, out)), 0o644); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

// TestMutationRegressions replays every committed catching seed: the bug
// must fail it again with exactly the recorded trace, and the correct core
// must pass the same seed.
func TestMutationRegressions(t *testing.T) {
	for _, m := range Mutations() {
		t.Run(m.Bug.String(), func(t *testing.T) {
			want, err := os.ReadFile(regressionPath(m.Bug))
			if err != nil {
				t.Fatalf("%v (run go test ./sim -run MutationsAreCaught -update)", err)
			}
			seed := readSeed(t, string(want))
			out := m.Scenario(seed).WithBugs(m.Bug).Run()
			if out.Err == nil {
				t.Fatalf("seed %d no longer catches the bug", seed)
			}
			if got := regressionFile(m, seed, out); got != strings.ReplaceAll(string(want), "\r\n", "\n") {
				t.Fatalf("seed %d replayed differently:\n%s", seed, got)
			}
			if clean := m.Scenario(seed).Run(); clean.Err != nil {
				t.Fatalf("correct core fails seed %d too: %v", seed, clean.Err)
			}
		})
	}
}

// TestFuzzMutationScenarios: the targeted scenarios must not flag the
// correct core, or catching a bug with them would prove nothing.
func TestFuzzMutationScenarios(t *testing.T) {
	n := seedCount() / 4
	for _, sc := range []func(int64) Scenario{Figure8Scenario, SplitVoteCrashScenario} {
		for seed := int64(0); seed < int64(n); seed++ {
			if out := sc(seed).Run(); out.Err != nil {
				t.Fatalf("seed %d: %v\n%s", seed, out.Err, out.Sim.Trace())
			}
		}
	}
}
