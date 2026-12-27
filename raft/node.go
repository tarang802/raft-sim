package raft

import "sort"

// Node is one Raft server. Its only entry point is Step.
type Node struct {
	cfg   Config
	peers []NodeID // sorted, excluding cfg.ID

	// Persistent state (Figure 2).
	term uint64
	vote NodeID
	snap Snapshot
	log  []Entry // entries after snap.Index

	// Volatile state.
	role    Role
	leader  NodeID
	commit  uint64
	applied uint64
	votes   map[NodeID]bool
	next    map[NodeID]uint64
	match   map[NodeID]uint64

	// Set by the late-vote mutation: a vote granted in an earlier step whose
	// persistence was put off until now.
	deferredHardState bool

	out Output
}

func New(cfg Config) *Node {
	if cfg.MaxBatch <= 0 {
		cfg.MaxBatch = 64
	}
	n := &Node{cfg: cfg}
	for _, p := range cfg.Peers {
		if p != cfg.ID {
			n.peers = append(n.peers, p)
		}
	}
	sort.Slice(n.peers, func(i, j int) bool { return n.peers[i] < n.peers[j] })
	return n
}

// Read-only accessors for hosts and checkers.

func (n *Node) ID() NodeID        { return n.cfg.ID }
func (n *Node) Role() Role        { return n.role }
func (n *Node) Term() uint64      { return n.term }
func (n *Node) Vote() NodeID      { return n.vote }
func (n *Node) Leader() NodeID    { return n.leader }
func (n *Node) Commit() uint64    { return n.commit }
func (n *Node) LastIndex() uint64 { return n.snap.Index + uint64(len(n.log)) }

// Snapshot returns the snapshot the log starts after.
func (n *Node) Snapshot() Snapshot { return n.snap }

// Log returns the entries after the snapshot. Callers must not modify it.
func (n *Node) Log() []Entry { return n.log }

func (n *Node) majority() int { return (len(n.peers)+1)/2 + 1 }

func (n *Node) lastTerm() uint64 { return n.termAt(n.LastIndex()) }

func (n *Node) termAt(i uint64) uint64 {
	if i == n.snap.Index {
		return n.snap.Term
	}
	if i < n.snap.Index || i > n.LastIndex() {
		return 0
	}
	return n.log[i-n.snap.Index-1].Term
}

// Step processes one event and returns what the host must do about it.
func (n *Node) Step(ev Event) Output {
	n.out = Output{}
	if n.deferredHardState {
		n.deferredHardState = false
		n.persistHardState()
	}
	switch ev.Type {
	case EvRestart:
		n.restart(ev.State)
	case EvElectionTimeout:
		n.campaign()
	case EvHeartbeat:
		n.heartbeat()
	case EvPropose:
		n.propose(ev.Data)
	case EvCompact:
		n.compact(ev.Index, ev.Data)
	case EvMessage:
		n.step(ev.Msg)
	}
	n.out.Commit = n.commit
	return n.out
}

func (n *Node) restart(s Persistent) {
	n.term, n.vote = s.Term, s.Vote
	n.snap = s.Snapshot
	n.log = append([]Entry(nil), s.Log...)
	n.role, n.leader = Follower, None
	n.commit, n.applied = n.snap.Index, n.snap.Index
	if n.snap.Index > 0 {
		n.restore()
	}
	n.votes, n.next, n.match = nil, nil, nil
	n.deferredHardState = false
	n.resetElectionTimer()
}

func (n *Node) resetElectionTimer() {
	n.out.ResetElection = &TimerRange{n.cfg.ElectionMin, n.cfg.ElectionMax}
}

func (n *Node) persistHardState() {
	n.out.Persist = append(n.out.Persist, DiskOp{Type: OpHardState, HardState: HardState{n.term, n.vote}})
}

func (n *Node) send(m Message) {
	m.From = n.cfg.ID
	m.Term = n.term
	n.out.Messages = append(n.out.Messages, m)
}

// appendEntries extends the log and records the disk write.
func (n *Node) appendEntries(entries ...Entry) {
	n.log = append(n.log, entries...)
	n.out.Persist = append(n.out.Persist, DiskOp{Type: OpAppend, Entries: append([]Entry(nil), entries...)})
}

// -- elections ----------------------------------------------------------------

func (n *Node) becomeFollower(term uint64, leader NodeID) {
	if term > n.term {
		n.term, n.vote = term, None
		n.persistHardState()
	}
	if n.role != Follower {
		n.resetElectionTimer() // a deposed leader had no election timer running
	}
	n.role, n.leader = Follower, leader
}

func (n *Node) campaign() {
	if n.role == Leader {
		return
	}
	n.term++
	n.vote = n.cfg.ID
	n.persistHardState()
	n.role, n.leader = Candidate, None
	n.votes = map[NodeID]bool{n.cfg.ID: true}
	n.resetElectionTimer()
	for _, p := range n.peers {
		n.send(Message{Type: MsgVote, To: p, LogIndex: n.LastIndex(), LogTerm: n.lastTerm()})
	}
	n.maybeWin()
}

// upToDate reports whether a candidate's log is at least as up to date as ours (section 5.4.1).
func (n *Node) upToDate(lastIndex, lastTerm uint64) bool {
	if n.cfg.Bugs.Has(BugSkipUpToDateCheck) {
		return true
	}
	if lastTerm != n.lastTerm() {
		return lastTerm > n.lastTerm()
	}
	return lastIndex >= n.LastIndex()
}

func (n *Node) handleVote(m Message) {
	grant := m.Term == n.term &&
		(n.vote == None || n.vote == m.From) &&
		n.upToDate(m.LogIndex, m.LogTerm)
	if grant {
		n.vote = m.From
		if n.cfg.Bugs.Has(BugLateVotePersist) {
			n.deferredHardState = true // reply now, persist on the next step
		} else {
			n.persistHardState()
		}
		n.resetElectionTimer()
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Success: grant})
}

func (n *Node) handleVoteResp(m Message) {
	if n.role == Candidate && m.Term == n.term && m.Success {
		n.votes[m.From] = true
		n.maybeWin()
	}
}

func (n *Node) maybeWin() {
	if n.role == Candidate && len(n.votes) >= n.majority() {
		n.becomeLeader()
	}
}

func (n *Node) becomeLeader() {
	n.role, n.leader = Leader, n.cfg.ID
	n.next = make(map[NodeID]uint64, len(n.peers))
	n.match = make(map[NodeID]uint64, len(n.peers))
	for _, p := range n.peers {
		n.next[p] = n.LastIndex() + 1
		n.match[p] = 0
	}
	// A no-op from the new term lets entries from earlier terms commit (section 5.4.2).
	n.appendEntries(Entry{Term: n.term, Index: n.LastIndex() + 1})
	n.maybeCommit()
	n.heartbeat()
}

// -- replication --------------------------------------------------------------

func (n *Node) heartbeat() {
	if n.role != Leader {
		return
	}
	for _, p := range n.peers {
		n.sendAppend(p)
	}
	n.out.Heartbeat = true
}

func (n *Node) propose(data []byte) {
	if n.role != Leader {
		n.out.Proposal = &ProposalResult{Leader: n.leader}
		return
	}
	e := Entry{Term: n.term, Index: n.LastIndex() + 1, Data: data}
	n.appendEntries(e)
	n.out.Proposal = &ProposalResult{Accepted: true, Index: e.Index, Term: e.Term}
	for _, p := range n.peers {
		if n.next[p] == e.Index { // caught-up followers get it now; laggards on their next round trip
			n.sendAppend(p)
		}
	}
	n.maybeCommit() // a one-node cluster commits immediately
}

func (n *Node) sendAppend(p NodeID) {
	prev := n.next[p] - 1
	if prev < n.snap.Index { // the entries it needs are compacted away
		snap := n.snap
		n.send(Message{Type: MsgSnap, To: p, Snapshot: &snap})
		return
	}
	end := min(n.LastIndex(), prev+uint64(n.cfg.MaxBatch))
	// Copy: this log's backing array is reused if the node later truncates it.
	entries := append([]Entry(nil), n.log[prev-n.snap.Index:end-n.snap.Index]...)
	n.send(Message{Type: MsgApp, To: p, LogIndex: prev, LogTerm: n.termAt(prev), Entries: entries, Commit: n.commit})
}

func (n *Node) handleApp(m Message) {
	if m.Term < n.term {
		n.send(Message{Type: MsgAppResp, To: m.From})
		return
	}
	if n.role != Follower {
		n.becomeFollower(m.Term, m.From)
	}
	n.leader = m.From
	n.resetElectionTimer()

	// Everything a snapshot covers is committed, so it matches the leader's log.
	prev := m.LogIndex
	if prev > n.LastIndex() || (prev >= n.snap.Index && n.termAt(prev) != m.LogTerm) {
		// The hint lets the leader skip a whole conflicting term per round trip.
		hint := n.LastIndex()
		if prev <= n.LastIndex() {
			conflict := n.termAt(prev)
			hint = prev - 1
			for hint > n.snap.Index && n.termAt(hint) == conflict {
				hint--
			}
		}
		n.send(Message{Type: MsgAppResp, To: m.From, Index: hint})
		return
	}

	// Section 5.3, step 3: truncate only at a real conflict. A stale,
	// reordered AppendEntries must not erase entries a newer one added.
	for i, e := range m.Entries {
		if e.Index <= n.snap.Index {
			continue
		}
		if e.Index <= n.LastIndex() {
			if n.termAt(e.Index) == e.Term {
				continue
			}
			if n.cfg.Bugs.Has(BugNoTruncate) {
				continue
			}
			n.log = n.log[:e.Index-n.snap.Index-1]
			n.out.Persist = append(n.out.Persist, DiskOp{Type: OpTruncate, From: e.Index})
		}
		if e.Index == n.LastIndex()+1 {
			n.appendEntries(m.Entries[i:]...)
		}
		break
	}

	match := prev + uint64(len(m.Entries))
	if m.Commit > n.commit {
		n.commit = max(n.commit, min(m.Commit, match))
		n.applyCommitted()
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Success: true, Index: match})
}

func (n *Node) handleAppResp(m Message) {
	if n.role != Leader || m.Term != n.term {
		return
	}
	p := m.From
	if m.Success {
		n.match[p] = max(n.match[p], m.Index)
		n.next[p] = max(n.next[p], m.Index+1)
		n.maybeCommit()
		if n.next[p] <= n.LastIndex() {
			n.sendAppend(p) // still behind: keep streaming rather than wait for a heartbeat
		}
		return
	}
	n.next[p] = max(n.match[p]+1, min(n.next[p]-1, m.Index+1))
	n.sendAppend(p)
}

// maybeCommit advances the commit index to the highest entry stored on a
// majority, counting replicas only for entries from the current term
// (section 5.4.2, Figure 8).
func (n *Node) maybeCommit() {
	for i := n.LastIndex(); i > n.commit; i-- {
		if n.termAt(i) != n.term && !n.cfg.Bugs.Has(BugCommitPriorTerm) {
			break // log terms never decrease, so nothing lower is from this term either
		}
		count := 1
		for _, p := range n.peers {
			if n.match[p] >= i {
				count++
			}
		}
		if count >= n.majority() {
			n.commit = i
			n.applyCommitted()
			return
		}
	}
}

func (n *Node) applyCommitted() {
	for n.applied < n.commit {
		n.applied++
		n.out.Apply = append(n.out.Apply, n.log[n.applied-n.snap.Index-1])
	}
}

func (n *Node) step(m Message) {
	if m.Term > n.term {
		leader := None
		if m.Type == MsgApp || m.Type == MsgSnap {
			leader = m.From
		}
		n.becomeFollower(m.Term, leader)
	}
	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		n.handleVoteResp(m)
	case MsgApp:
		n.handleApp(m)
	case MsgAppResp:
		n.handleAppResp(m)
	case MsgSnap:
		n.handleSnap(m)
	}
}

// -- snapshots ----------------------------------------------------------------

// compact drops the log up to index, which the state machine has applied.
func (n *Node) compact(index uint64, data []byte) {
	if index <= n.snap.Index || index > n.applied {
		return // a newer snapshot got here first
	}
	n.setSnapshot(Snapshot{Index: index, Term: n.termAt(index), Data: data}, true)
}

func (n *Node) setSnapshot(s Snapshot, keep bool) {
	var rest []Entry
	if keep && s.Index < n.LastIndex() {
		rest = append(rest, n.log[s.Index-n.snap.Index:]...)
	}
	n.snap, n.log = s, rest
	n.out.Persist = append(n.out.Persist, DiskOp{Type: OpSnapshot, Snapshot: s, Keep: keep})
}

func (n *Node) restore() {
	s := n.snap
	n.out.Restore = &s
}

// handleSnap is the receiver side of InstallSnapshot (Figure 13), with the
// whole snapshot in one message.
func (n *Node) handleSnap(m Message) {
	if m.Term < n.term {
		n.send(Message{Type: MsgAppResp, To: m.From})
		return
	}
	if n.role != Follower {
		n.becomeFollower(m.Term, m.From)
	}
	n.leader = m.From
	n.resetElectionTimer()

	s := *m.Snapshot
	if s.Index > n.commit {
		// Step 6: entries after the snapshot survive only if the log agrees
		// with it at its last index.
		keep := n.termAt(s.Index) == s.Term || n.cfg.Bugs.Has(BugSnapshotKeepsSuffix)
		n.setSnapshot(s, keep)
		n.commit, n.applied = s.Index, s.Index
		n.restore()
	}
	// Whatever is committed here, the leader of this term has too.
	n.send(Message{Type: MsgAppResp, To: m.From, Success: true, Index: n.commit})
}
