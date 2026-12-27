package raft

import "testing"

func boot(id NodeID, nodes int, st Persistent) *Node {
	cfg := Config{ID: id, ElectionMin: 150, ElectionMax: 300, Heartbeat: 50}
	for i := 1; i <= nodes; i++ {
		cfg.Peers = append(cfg.Peers, NodeID(i))
	}
	n := New(cfg)
	n.Step(Event{Type: EvRestart, State: st})
	return n
}

// entries builds a log from terms, starting after index `after`.
func entries(after uint64, terms ...uint64) []Entry {
	var out []Entry
	for i, t := range terms {
		out = append(out, Entry{Term: t, Index: after + uint64(i) + 1, Data: []byte{byte(t)}})
	}
	return out
}

func state(term uint64, terms ...uint64) Persistent {
	return Persistent{HardState: HardState{Term: term}, Log: entries(0, terms...)}
}

func deliver(n *Node, m Message) Output {
	m.To = n.ID()
	return n.Step(Event{Type: EvMessage, Msg: m})
}

func only(t *testing.T, out Output) Message {
	t.Helper()
	if len(out.Messages) != 1 {
		t.Fatalf("got %d messages, want 1: %+v", len(out.Messages), out.Messages)
	}
	return out.Messages[0]
}

func wantTerms(t *testing.T, n *Node, terms ...uint64) {
	t.Helper()
	log := n.Log()
	if len(log) != len(terms) {
		t.Fatalf("log has %d entries, want %d", len(log), len(terms))
	}
	for i, e := range log {
		if e.Term != terms[i] || e.Index != n.Snapshot().Index+uint64(i)+1 {
			t.Fatalf("entry %d is %+v, want term %d", i, e, terms[i])
		}
	}
}

func TestVoteIsPersistedWithTheReply(t *testing.T) {
	n := boot(1, 3, Persistent{})
	out := deliver(n, Message{Type: MsgVote, From: 2, Term: 1})
	if !only(t, out).Success {
		t.Fatal("vote refused")
	}
	last := out.Persist[len(out.Persist)-1]
	if last.Type != OpHardState || last.HardState != (HardState{Term: 1, Vote: 2}) {
		t.Fatalf("persisted %+v", last)
	}
	if only(t, deliver(n, Message{Type: MsgVote, From: 3, Term: 1})).Success {
		t.Fatal("voted twice in one term")
	}
	if !only(t, deliver(n, Message{Type: MsgVote, From: 2, Term: 1})).Success {
		t.Fatal("a repeated request from the same candidate must get the same answer")
	}
}

func TestVoteNeedsUpToDateLog(t *testing.T) {
	for _, tc := range []struct {
		index, term uint64
		want        bool
	}{
		{3, 2, true},  // identical
		{4, 2, true},  // longer
		{2, 2, false}, // shorter
		{9, 1, false}, // longer, but an older last term
		{1, 3, true},  // shorter, but a newer last term
	} {
		n := boot(1, 3, state(2, 1, 2, 2))
		got := only(t, deliver(n, Message{Type: MsgVote, From: 2, Term: 5, LogIndex: tc.index, LogTerm: tc.term})).Success
		if got != tc.want {
			t.Errorf("candidate at (%d, t%d): granted=%v, want %v", tc.index, tc.term, got, tc.want)
		}
	}
}

func TestStaleAppendDoesNotTruncate(t *testing.T) {
	n := boot(1, 3, state(1, 1, 1, 1))
	out := deliver(n, Message{Type: MsgApp, From: 2, Term: 1, LogIndex: 0, Entries: entries(0, 1)})
	if m := only(t, out); !m.Success || m.Index != 1 {
		t.Fatalf("reply %+v", m)
	}
	wantTerms(t, n, 1, 1, 1)
}

func TestConflictIsTruncated(t *testing.T) {
	n := boot(1, 3, state(2, 1, 2, 2))
	out := deliver(n, Message{Type: MsgApp, From: 2, Term: 3, LogIndex: 1, LogTerm: 1, Entries: entries(1, 3)})
	if m := only(t, out); !m.Success || m.Index != 2 {
		t.Fatalf("reply %+v", m)
	}
	wantTerms(t, n, 1, 3)
}

// elect makes n leader of its next term with node 2's vote.
func elect(t *testing.T, n *Node) {
	t.Helper()
	n.Step(Event{Type: EvElectionTimeout})
	deliver(n, Message{Type: MsgVoteResp, From: 2, Term: n.Term(), Success: true})
	if n.Role() != Leader {
		t.Fatal("not elected")
	}
}

func TestLeaderDoesNotCommitEarlierTermByCounting(t *testing.T) {
	n := boot(1, 3, state(2, 1, 2))
	elect(t, n) // term 3, no-op at index 3
	if out := deliver(n, Message{Type: MsgAppResp, From: 2, Term: 3, Success: true, Index: 2}); out.Commit != 0 {
		t.Fatalf("committed %d with only old-term entries on a majority", out.Commit)
	}
	out := deliver(n, Message{Type: MsgAppResp, From: 2, Term: 3, Success: true, Index: 3})
	if out.Commit != 3 || len(out.Apply) != 3 {
		t.Fatalf("commit=%d applied=%d, want 3 and 3", out.Commit, len(out.Apply))
	}
}

func TestCompactAndSendSnapshot(t *testing.T) {
	n := boot(1, 3, state(1, 1, 1))
	elect(t, n)
	deliver(n, Message{Type: MsgAppResp, From: 2, Term: 2, Success: true, Index: 3})
	if out := n.Step(Event{Type: EvCompact, Index: 9, Data: []byte("s")}); len(out.Persist) != 0 {
		t.Fatal("compacted past what was applied")
	}
	n.Step(Event{Type: EvCompact, Index: 2, Data: []byte("s")})
	wantTerms(t, n, 2)

	// Node 3 has nothing, and entries 1 and 2 are gone.
	m := only(t, deliver(n, Message{Type: MsgAppResp, From: 3, Term: 2, Index: 0}))
	if m.Type != MsgSnap || m.Snapshot.Index != 2 || m.Snapshot.Term != 1 {
		t.Fatalf("sent %+v, want a snapshot at 2", m)
	}
	m = only(t, deliver(n, Message{Type: MsgAppResp, From: 3, Term: 2, Success: true, Index: 2}))
	if m.Type != MsgApp || m.LogIndex != 2 || m.LogTerm != 1 || len(m.Entries) != 1 {
		t.Fatalf("after the snapshot, sent %+v", m)
	}
}

func TestInstallSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name string
		log  []uint64
		keep []uint64
	}{
		{"empty log", nil, nil},
		{"shorter log", []uint64{1}, nil},
		{"agrees at the snapshot", []uint64{1, 2, 2}, []uint64{2}},
		{"conflicts at the snapshot", []uint64{1, 1, 1, 1}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n := boot(1, 3, state(3, tc.log...))
			out := deliver(n, Message{Type: MsgSnap, From: 2, Term: 3, Snapshot: &Snapshot{Index: 2, Term: 2, Data: []byte("s")}})
			if m := only(t, out); !m.Success || m.Index != 2 {
				t.Fatalf("reply %+v", m)
			}
			if out.Restore == nil || out.Commit != 2 {
				t.Fatalf("restore=%v commit=%d", out.Restore, out.Commit)
			}
			wantTerms(t, n, tc.keep...)
			// The same snapshot again changes nothing.
			if out := deliver(n, Message{Type: MsgSnap, From: 2, Term: 3, Snapshot: &Snapshot{Index: 2, Term: 2}}); out.Restore != nil || len(out.Persist) != 0 {
				t.Fatal("reinstalled a snapshot it already had")
			}
		})
	}
}

func TestAppendOverlappingSnapshot(t *testing.T) {
	n := boot(1, 3, Persistent{HardState: HardState{Term: 2}, Snapshot: Snapshot{Index: 3, Term: 1}})
	out := deliver(n, Message{Type: MsgApp, From: 2, Term: 2, LogIndex: 1, LogTerm: 1, Entries: entries(1, 1, 1, 2, 2)})
	if m := only(t, out); !m.Success || m.Index != 5 {
		t.Fatalf("reply %+v", m)
	}
	wantTerms(t, n, 2, 2)
}
