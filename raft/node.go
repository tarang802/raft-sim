package raft

import "sort"

// Node is one Raft server. Its only entry point is Step.
type Node struct {
	cfg   Config
	peers []NodeID // sorted, excluding cfg.ID

	// Persistent state (Figure 2).
	term uint64
	vote NodeID
	log  []Entry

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
func (n *Node) LastIndex() uint64 { return uint64(len(n.log)) }

// Log returns the node's log. Callers must not modify it.
func (n *Node) Log() []Entry { return n.log }

func (n *Node) majority() int { return (len(n.peers)+1)/2 + 1 }

func (n *Node) lastTerm() uint64 { return n.termAt(n.LastIndex()) }

func (n *Node) termAt(i uint64) uint64 {
	if i == 0 || i > n.LastIndex() {
		return 0
	}
	return n.log[i-1].Term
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
	case EvMessage:
		n.step(ev.Msg)
	}
	n.out.Commit = n.commit
	return n.out
}

func (n *Node) restart(s Persistent) {
	n.term, n.vote = s.Term, s.Vote
	n.log = append([]Entry(nil), s.Log...)
	n.role, n.leader = Follower, None
	n.commit, n.applied = 0, 0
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
	end := min(n.LastIndex(), prev+uint64(n.cfg.MaxBatch))
	// Copy: this log's backing array is reused if the node later truncates it.
	entries := append([]Entry(nil), n.log[prev:end]...)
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

	prev := m.LogIndex
	if prev > n.LastIndex() || n.termAt(prev) != m.LogTerm {
		// The hint lets the leader skip a whole conflicting term per round trip.
		hint := n.LastIndex()
		if prev <= n.LastIndex() {
			conflict := n.termAt(prev)
			hint = prev - 1
			for hint > 0 && n.termAt(hint) == conflict {
				hint--
			}
		}
		n.send(Message{Type: MsgAppResp, To: m.From, Index: hint})
		return
	}

	// Section 5.3, step 3: truncate only at a real conflict. A stale,
	// reordered AppendEntries must not erase entries a newer one added.
	for i, e := range m.Entries {
		if e.Index <= n.LastIndex() {
			if n.termAt(e.Index) == e.Term {
				continue
			}
			if n.cfg.Bugs.Has(BugNoTruncate) {
				continue
			}
			n.log = n.log[:e.Index-1]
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
		n.out.Apply = append(n.out.Apply, n.log[n.applied-1])
	}
}

func (n *Node) step(m Message) {
	if m.Term > n.term {
		leader := None
		if m.Type == MsgApp {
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
	}
}
