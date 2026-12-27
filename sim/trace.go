package sim

import (
	"fmt"
	"strings"

	"github.com/tarang802/raft-sim/raft"
)

type TraceKind uint8

const (
	TrDeliver TraceKind = iota + 1
	TrDrop
	TrTimeout
	TrPropose
	TrLeader
	TrCommit
	TrCrash
	TrRestart
	TrPause
	TrPartition
	TrHeal
	TrClient
	TrViolation
	TrSnapshot
)

var traceKindNames = map[TraceKind]string{
	TrDeliver: "deliver", TrDrop: "drop", TrTimeout: "timeout", TrPropose: "propose",
	TrLeader: "leader", TrCommit: "commit", TrCrash: "crash", TrRestart: "restart",
	TrPause: "pause", TrPartition: "partition", TrHeal: "heal", TrClient: "client",
	TrViolation: "VIOLATION", TrSnapshot: "snapshot",
}

// TraceEvent is one line of the trace. Fields are kept raw and formatted
// only when printed, so tracing stays cheap during fuzzing.
type TraceEvent struct {
	At    int64
	Kind  TraceKind
	Node  raft.NodeID
	Peer  raft.NodeID
	Msg   raft.MsgType
	Term  uint64
	Index uint64
	Count int
	Ok    bool
	Text  string
}

func (e TraceEvent) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%10.3fms %-9s", float64(e.At)/1000, traceKindNames[e.Kind])
	switch e.Kind {
	case TrDeliver, TrDrop:
		fmt.Fprintf(&b, " n%d->n%d %s t%d", e.Peer, e.Node, e.Msg, e.Term)
		switch e.Msg {
		case raft.MsgApp:
			fmt.Fprintf(&b, " prev=%d entries=%d", e.Index, e.Count)
		case raft.MsgAppResp, raft.MsgVoteResp:
			fmt.Fprintf(&b, " ok=%v idx=%d", e.Ok, e.Index)
		case raft.MsgSnap:
			fmt.Fprintf(&b, " idx=%d", e.Index)
		case raft.MsgVote:
			fmt.Fprintf(&b, " last=%d", e.Index)
		}
	case TrTimeout, TrLeader, TrCrash, TrRestart:
		fmt.Fprintf(&b, " n%d t%d", e.Node, e.Term)
	case TrCommit:
		fmt.Fprintf(&b, " n%d t%d commit=%d", e.Node, e.Term, e.Index)
	case TrSnapshot:
		fmt.Fprintf(&b, " n%d t%d idx=%d", e.Node, e.Term, e.Index)
	case TrPropose:
		fmt.Fprintf(&b, " n%d t%d accepted=%v idx=%d", e.Node, e.Term, e.Ok, e.Index)
	case TrPause:
		fmt.Fprintf(&b, " n%d for %dms", e.Node, e.Count/1000)
	}
	if e.Text != "" {
		b.WriteString(" ")
		b.WriteString(e.Text)
	}
	return b.String()
}

// Trace keeps the last Limit events (all of them if Limit is 0) and a hash
// of every event ever recorded, so two runs can be compared cheaply.
type Trace struct {
	Limit int
	buf   []TraceEvent
	head  int
	total int
	hash  uint64
}

func newTrace(limit int) *Trace { return &Trace{Limit: limit, hash: fnvOffset} }

func (t *Trace) add(e TraceEvent) {
	t.total++
	h := t.hash
	for _, x := range [...]uint64{uint64(e.At), uint64(e.Kind), uint64(e.Node), uint64(e.Peer),
		uint64(e.Msg), e.Term, e.Index, uint64(e.Count), boolBit(e.Ok)} {
		h = fnvMix(h, x)
	}
	for i := 0; i < len(e.Text); i++ {
		h = fnvMix(h, uint64(e.Text[i]))
	}
	t.hash = h
	if t.Limit == 0 || len(t.buf) < t.Limit {
		t.buf = append(t.buf, e)
		return
	}
	t.buf[t.head] = e
	t.head = (t.head + 1) % t.Limit
}

// Events returns the retained events, oldest first.
func (t *Trace) Events() []TraceEvent {
	return append(append([]TraceEvent(nil), t.buf[t.head:]...), t.buf[:t.head]...)
}

func (t *Trace) Hash() uint64 { return t.hash }
func (t *Trace) Total() int   { return t.total }

func (t *Trace) String() string {
	var b strings.Builder
	if dropped := t.total - len(t.buf); dropped > 0 {
		fmt.Fprintf(&b, "... %d earlier events\n", dropped)
	}
	for _, e := range t.Events() {
		b.WriteString(e.String())
		b.WriteByte('\n')
	}
	return b.String()
}

const (
	fnvOffset = 14695981039346656037
	fnvPrime  = 1099511628211
)

func fnvMix(h, x uint64) uint64 {
	for i := 0; i < 8; i++ {
		h ^= x & 0xff
		h *= fnvPrime
		x >>= 8
	}
	return h
}

func boolBit(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}
