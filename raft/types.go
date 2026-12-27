// Package raft implements the Raft consensus algorithm as a pure state machine.
//
// A Node never reads a clock, draws a random number, starts a goroutine or
// performs I/O. The host feeds it Events through Step and carries out the
// returned Output: persist, then send, then apply. Everything else (time,
// randomness, disks, networks) belongs to the host, which is what makes a
// whole cluster replayable from a single seed.
package raft

import "fmt"

// NodeID identifies a node. IDs start at 1; None (0) means "nobody".
type NodeID int

const None NodeID = 0

// Entry is one slot of the replicated log. Data is nil for the no-op entry a
// new leader appends at the start of its term.
type Entry struct {
	Term  uint64
	Index uint64
	Data  []byte
}

// HardState is the persistent state besides the log (Figure 2).
type HardState struct {
	Term uint64
	Vote NodeID
}

// Snapshot replaces the log up to and including Index with the state machine's
// serialized state (section 7). A zero Index means there is none.
type Snapshot struct {
	Index uint64
	Term  uint64 // term of the entry at Index
	Data  []byte
}

// Persistent is everything a node recovers from its disk after a crash. Log
// starts right after the snapshot.
type Persistent struct {
	HardState
	Snapshot Snapshot
	Log      []Entry
}

type MsgType uint8

const (
	MsgVote MsgType = iota + 1
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgSnap // InstallSnapshot; answered with MsgAppResp
)

func (t MsgType) String() string {
	switch t {
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgApp:
		return "App"
	case MsgAppResp:
		return "AppResp"
	case MsgSnap:
		return "Snap"
	}
	return fmt.Sprintf("MsgType(%d)", t)
}

// Message is a RequestVote or AppendEntries RPC or its response.
type Message struct {
	Type     MsgType
	From, To NodeID
	Term     uint64

	// MsgVote: the candidate's last log index and term.
	// MsgApp: the index and term of the entry preceding Entries.
	LogIndex uint64
	LogTerm  uint64
	Entries  []Entry
	Commit   uint64

	// MsgVoteResp: vote granted. MsgAppResp: the follower's log matched.
	Success bool
	// MsgAppResp: on success, the highest index known to match the leader.
	// On failure, a hint: the leader should retry from Index+1.
	Index uint64

	Snapshot *Snapshot // MsgSnap
}

type EventType uint8

const (
	// EvMessage delivers Msg.
	EvMessage EventType = iota + 1
	// EvElectionTimeout and EvHeartbeat are the node's two ticks. The host
	// fires them after the delays the node asked for in earlier Outputs.
	EvElectionTimeout
	EvHeartbeat
	// EvPropose asks the node to append Data to the log if it leads.
	EvPropose
	// EvRestart boots the node from State, as recovered from its disk. It
	// must be the first event a node sees.
	EvRestart
	// EvCompact tells the node its state machine was serialized as Data after
	// applying Index, so the log up to there can go.
	EvCompact
)

type Event struct {
	Type  EventType
	Msg   Message
	Data  []byte
	Index uint64 // EvCompact
	State Persistent
}

type DiskOpType uint8

const (
	OpHardState DiskOpType = iota + 1
	OpAppend
	OpTruncate // delete the entry at From and everything after it
	// OpSnapshot stores Snapshot and drops the log it covers. The rest of the
	// log is dropped too unless Keep is set.
	OpSnapshot
)

type DiskOp struct {
	Type      DiskOpType
	HardState HardState
	Entries   []Entry
	From      uint64
	Snapshot  Snapshot
	Keep      bool
}

// TimerRange asks the host to fire EvElectionTimeout after a delay drawn
// uniformly from [Min, Max], cancelling any timer set before.
type TimerRange struct {
	Min, Max int64
}

// ProposalResult answers an EvPropose.
type ProposalResult struct {
	Accepted bool
	Index    uint64 // where the entry was appended, if accepted
	Term     uint64
	Leader   NodeID // best guess at the leader, if rejected
}

// Output is what the host must do after a Step, in this order: make Persist
// durable, then send Messages and hand Apply to the state machine.
type Output struct {
	Persist  []DiskOp
	Messages []Message
	Restore  *Snapshot // reset the state machine to this before Apply
	Apply    []Entry   // newly committed entries, in log order
	Commit   uint64    // commit index after the step

	ResetElection *TimerRange
	Heartbeat     bool // fire EvHeartbeat after Config.Heartbeat
	Proposal      *ProposalResult
}

// Config is fixed for the life of a node.
type Config struct {
	ID    NodeID
	Peers []NodeID // every member of the cluster, including ID

	ElectionMin, ElectionMax int64 // election timeout range, host time units
	Heartbeat                int64
	MaxBatch                 int // entries per AppendEntries; 0 means 64

	// Bugs switches on deliberately broken behaviour. It exists so the test
	// harness can prove it notices; production code leaves it zero.
	Bugs Bug
}

type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "candidate", "leader"}[r]
}
