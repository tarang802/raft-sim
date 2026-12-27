package raft

import (
	"fmt"
	"strings"
)

// Bug is a set of deliberately reintroduced Raft bugs. The simulator's job is
// to notice every one of them; see the mutation tests in package sim.
type Bug uint8

const (
	// BugCommitPriorTerm commits entries from earlier terms by counting
	// replicas: the problem in Figure 8 of the Raft paper.
	BugCommitPriorTerm Bug = 1 << iota
	// BugLateVotePersist replies to a candidate before persisting the vote.
	BugLateVotePersist
	// BugSkipUpToDateCheck grants votes without the "candidate's log is at
	// least as up to date" check.
	BugSkipUpToDateCheck
	// BugNoTruncate keeps conflicting follower entries instead of deleting them.
	BugNoTruncate
	// BugSnapshotKeepsSuffix keeps the log after an installed snapshot even
	// when it conflicts with the snapshot.
	BugSnapshotKeepsSuffix
)

var bugNames = []struct {
	bug  Bug
	name string
}{
	{BugCommitPriorTerm, "commit-prior-term"},
	{BugLateVotePersist, "late-vote-persist"},
	{BugSkipUpToDateCheck, "skip-up-to-date-check"},
	{BugNoTruncate, "no-truncate"},
	{BugSnapshotKeepsSuffix, "snapshot-keeps-suffix"},
}

// AllBugs lists every bug, one per value.
func AllBugs() []Bug {
	out := make([]Bug, len(bugNames))
	for i, b := range bugNames {
		out[i] = b.bug
	}
	return out
}

func (b Bug) Has(x Bug) bool { return b&x != 0 }

func (b Bug) String() string {
	if b == 0 {
		return "none"
	}
	var names []string
	for _, n := range bugNames {
		if b.Has(n.bug) {
			names = append(names, n.name)
		}
	}
	return strings.Join(names, ",")
}

// ParseBug accepts names as printed by String, comma separated.
func ParseBug(s string) (Bug, error) {
	var b Bug
	if s == "" || s == "none" {
		return 0, nil
	}
	for _, part := range strings.Split(s, ",") {
		found := false
		for _, n := range bugNames {
			if n.name == strings.TrimSpace(part) {
				b |= n.bug
				found = true
			}
		}
		if !found {
			return 0, fmt.Errorf("unknown bug %q", part)
		}
	}
	return b, nil
}
