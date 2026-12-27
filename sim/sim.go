// Package sim runs a Raft cluster inside a deterministic discrete-event
// simulation: a virtual clock, a faulty virtual network and virtual disks,
// all driven by one seeded random generator. The same Config always produces
// the same run, event for event.
package sim

import (
	"container/heap"
	"fmt"
	"math/rand"

	"github.com/tarang802/raft-sim/raft"
)

// Time is virtual time in microseconds.
type Time = int64

const (
	Microsecond Time = 1
	Millisecond      = 1000 * Microsecond
	Second           = 1000 * Millisecond
)

type Config struct {
	Seed  int64
	Nodes int

	ElectionMin, ElectionMax Time
	Heartbeat                Time
	MaxBatch                 int

	LatencyMin, LatencyMax Time    // per message, uniform
	DropRate               float64 // probability a message is lost
	DupRate                float64 // probability a message is delivered twice
	FsyncMin, FsyncMax     Time    // per batch of disk writes, uniform; must be > 0

	SnapshotEvery int // compact the log after applying this many entries; 0 never does

	Bugs raft.Bug

	TraceLimit int // events kept in the trace; 0 keeps everything
}

func DefaultConfig() Config {
	return Config{
		Nodes:       5,
		ElectionMin: 150 * Millisecond,
		ElectionMax: 300 * Millisecond,
		Heartbeat:   50 * Millisecond,
		MaxBatch:    64,
		LatencyMin:  1 * Millisecond,
		LatencyMax:  10 * Millisecond,
		FsyncMin:    200 * Microsecond,
		FsyncMax:    2 * Millisecond,
		TraceLimit:  2000,
	}
}

type Stats struct {
	Steps      int
	Sent       int
	Delivered  int
	Dropped    int
	Duplicated int
	Compacted  int // snapshots nodes took of their own state
	Installed  int // snapshots delivered from a leader, duplicates included
}

// host is everything the simulator keeps per node: the pure core plus the
// machinery around it.
type host struct {
	id    raft.NodeID
	core  *raft.Node
	disk  *Disk
	alive bool

	pausedUntil   Time
	incarnation   int  // bumped on crash; work scheduled before then is void
	electionGen   int  // bumped on each timer reset; older timers are void
	diskBusyUntil Time // when the last queued disk batch becomes durable
	inflight      int  // outputs waiting to complete; they complete in order

	applied   []raft.Entry
	snapIndex uint64 // last snapshot taken or restored
	appliedTo uint64
	kv        *kvHost
	proposing *request // the client request being stepped, if any
}

type item struct {
	at  Time
	seq uint64
	fn  func()
}

type queue []item

func (q queue) Len() int { return len(q) }
func (q queue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q queue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *queue) Push(x any)   { *q = append(*q, x.(item)) }
func (q *queue) Pop() any {
	old := *q
	it := old[len(old)-1]
	*q = old[:len(old)-1]
	return it
}

type link struct{ from, to raft.NodeID }

type Sim struct {
	cfg     Config
	rng     *rand.Rand
	now     Time
	q       queue
	seq     uint64
	hosts   []*host
	blocked map[link]bool
	trace   *Trace
	check   *checker
	stats   Stats

	clients *clientSet // nil unless a workload is installed
}

func New(cfg Config) *Sim {
	if cfg.FsyncMin <= 0 {
		panic("sim: FsyncMin must be positive so disk batches complete in order")
	}
	s := &Sim{
		cfg:     cfg,
		rng:     rand.New(rand.NewSource(cfg.Seed)),
		blocked: map[link]bool{},
		trace:   newTrace(cfg.TraceLimit),
		check:   newChecker(cfg.Nodes),
	}
	peers := make([]raft.NodeID, cfg.Nodes)
	for i := range peers {
		peers[i] = raft.NodeID(i + 1)
	}
	for _, id := range peers {
		h := &host{id: id, disk: &Disk{}}
		s.hosts = append(s.hosts, h)
		s.boot(h, peers)
	}
	return s
}

func (s *Sim) boot(h *host, peers []raft.NodeID) {
	h.core = raft.New(raft.Config{
		ID: h.id, Peers: peers,
		ElectionMin: s.cfg.ElectionMin, ElectionMax: s.cfg.ElectionMax,
		Heartbeat: s.cfg.Heartbeat, MaxBatch: s.cfg.MaxBatch, Bugs: s.cfg.Bugs,
	})
	h.alive = true
	h.applied, h.snapIndex, h.appliedTo = nil, 0, 0
	h.kv = newKVHost()
	h.diskBusyUntil = s.now
	h.inflight = 0
	s.step(h, raft.Event{Type: raft.EvRestart, State: h.disk.Load()})
}

// -- event loop ---------------------------------------------------------------

// At schedules fn at virtual time t (or now, if t is in the past).
func (s *Sim) At(t Time, fn func()) {
	s.seq++
	heap.Push(&s.q, item{at: max(t, s.now), seq: s.seq, fn: fn})
}

// Run processes events up to virtual time `until`, stopping early at the
// first invariant violation, which it returns.
func (s *Sim) Run(until Time) error {
	for s.check.err == nil && len(s.q) > 0 && s.q[0].at <= until {
		it := heap.Pop(&s.q).(item)
		s.now = it.at
		it.fn()
		s.check.afterStep(s)
	}
	if s.check.err != nil {
		s.record(TraceEvent{Kind: TrViolation, Text: s.check.err.Error()})
		return s.check.err
	}
	s.now = max(s.now, until)
	return nil
}

func (s *Sim) Now() Time      { return s.now }
func (s *Sim) Config() Config { return s.cfg }
func (s *Sim) Stats() Stats   { return s.stats }
func (s *Sim) Trace() *Trace  { return s.trace }
func (s *Sim) Err() error {
	if s.check.err == nil {
		return nil
	}
	return s.check.err
}

func (s *Sim) record(e TraceEvent) {
	e.At = s.now
	s.trace.add(e)
}

func (s *Sim) host(id raft.NodeID) *host { return s.hosts[id-1] }

// Node exposes a node's core for inspection. Do not Step it.
func (s *Sim) Node(id raft.NodeID) *raft.Node { return s.host(id).core }
func (s *Sim) Alive(id raft.NodeID) bool      { return s.host(id).alive }

// Applied returns the entries node id has applied since it last started or
// restored a snapshot.
func (s *Sim) Applied(id raft.NodeID) []raft.Entry { return s.host(id).applied }

// Leader returns the live leader with the highest term, or None.
func (s *Sim) Leader() raft.NodeID {
	best, term := raft.None, uint64(0)
	for _, h := range s.hosts {
		if h.alive && h.core.Role() == raft.Leader && h.core.Term() >= term {
			best, term = h.id, h.core.Term()
		}
	}
	return best
}

// onNode wraps work aimed at node h. It is dropped if the node has crashed
// (or, for incarnation >= 0, restarted) since, and deferred while it is paused.
func (s *Sim) onNode(h *host, incarnation int, fn func()) func() {
	var run func()
	run = func() {
		if !h.alive || (incarnation >= 0 && h.incarnation != incarnation) {
			return
		}
		if s.now < h.pausedUntil {
			s.At(h.pausedUntil, run)
			return
		}
		fn()
	}
	return run
}

func (s *Sim) uniform(lo, hi Time) Time {
	if hi <= lo {
		return lo
	}
	return lo + s.rng.Int63n(hi-lo+1)
}

// -- driving a node -----------------------------------------------------------

func (s *Sim) step(h *host, ev raft.Event) {
	s.stats.Steps++
	wasLeader := h.core.Role() == raft.Leader
	out := h.core.Step(ev)
	if !wasLeader && h.core.Role() == raft.Leader {
		s.record(TraceEvent{Kind: TrLeader, Node: h.id, Term: h.core.Term()})
	}
	s.handle(h, out)
}

// handle carries out an Output. Disk writes are queued at once; messages,
// applied entries and replies wait until that batch and every batch queued
// before it are durable. This is the persist-before-send rule: nothing a
// node says can get ahead of what it has written.
func (s *Sim) handle(h *host, out raft.Output) {
	if len(out.Persist) > 0 {
		s.check.onPersist(s, h, out.Persist)
		h.disk.write(out.Persist)
	}
	if r := out.ResetElection; r != nil {
		h.electionGen++
		gen, inc := h.electionGen, h.incarnation
		s.At(s.now+s.uniform(r.Min, r.Max), s.onNode(h, inc, func() {
			if h.electionGen == gen {
				s.record(TraceEvent{Kind: TrTimeout, Node: h.id, Term: h.core.Term()})
				s.step(h, raft.Event{Type: raft.EvElectionTimeout})
			}
		}))
	}
	if out.Heartbeat {
		s.At(s.now+s.cfg.Heartbeat, s.onNode(h, h.incarnation, func() {
			s.step(h, raft.Event{Type: raft.EvHeartbeat})
		}))
	}

	done := max(s.now, h.diskBusyUntil)
	if len(out.Persist) > 0 {
		done += s.uniform(s.cfg.FsyncMin, s.cfg.FsyncMax)
	}
	h.diskBusyUntil = done
	synced := len(out.Persist) > 0
	var req request
	if out.Proposal != nil && h.proposing != nil {
		req = *h.proposing
	}
	complete := func() {
		if synced {
			h.disk.sync()
		}
		s.complete(h, out, req)
	}
	// Skip the queue only when nothing is ahead in it: an output scheduled
	// for this very instant must still complete first.
	if done == s.now && !synced && h.inflight == 0 {
		complete()
		return
	}
	h.inflight++
	s.At(done, s.onNode(h, h.incarnation, func() {
		h.inflight--
		complete()
	}))
}

// complete runs once an output's writes are durable.
func (s *Sim) complete(h *host, out raft.Output, req request) {
	for _, m := range out.Messages {
		s.send(m)
	}
	// Register an accepted proposal before applying, in case it commits in this same output.
	if out.Proposal != nil && req.client > 0 {
		s.clients.onProposal(s, h, req, out.Proposal)
	}
	if out.Restore != nil {
		s.restore(h, *out.Restore)
	}
	if len(out.Apply) > 0 {
		s.check.onApply(s, h, out.Apply)
		h.applied = append(h.applied, out.Apply...)
		h.appliedTo = out.Apply[len(out.Apply)-1].Index
		s.applyKV(h, out.Apply)
	}
	if out.Commit > 0 {
		s.check.onCommit(s, h, out.Commit)
	}
	if len(out.Apply) > 0 {
		s.record(TraceEvent{Kind: TrCommit, Node: h.id, Term: h.core.Term(), Index: out.Commit})
		s.maybeCompact(h)
	}
}

// maybeCompact serializes the state machine once enough entries have been
// applied and hands the result to the core as its next event.
func (s *Sim) maybeCompact(h *host) {
	if s.cfg.SnapshotEvery == 0 || h.appliedTo < h.snapIndex+uint64(s.cfg.SnapshotEvery) {
		return
	}
	index, data := h.appliedTo, h.kv.store.Snapshot()
	h.snapIndex = index
	s.stats.Compacted++
	s.check.onSnapshot(s, h, index, data)
	s.record(TraceEvent{Kind: TrSnapshot, Node: h.id, Term: h.core.Term(), Index: index, Text: "taken"})
	s.At(s.now, s.onNode(h, h.incarnation, func() {
		s.step(h, raft.Event{Type: raft.EvCompact, Index: index, Data: data})
	}))
}

func (s *Sim) restore(h *host, snap raft.Snapshot) {
	s.check.onSnapshot(s, h, snap.Index, snap.Data)
	if err := h.kv.store.Restore(snap.Data); err != nil {
		panic(fmt.Sprintf("n%d cannot restore snapshot %d: %v", h.id, snap.Index, err))
	}
	h.applied, h.snapIndex, h.appliedTo = nil, snap.Index, snap.Index
	s.record(TraceEvent{Kind: TrSnapshot, Node: h.id, Term: h.core.Term(), Index: snap.Index, Text: "restored"})
}

// -- network ------------------------------------------------------------------

func (s *Sim) send(m raft.Message) {
	s.stats.Sent++
	if s.blocked[link{m.From, m.To}] || s.rng.Float64() < s.cfg.DropRate {
		s.stats.Dropped++
		return
	}
	copies := 1
	if s.rng.Float64() < s.cfg.DupRate {
		copies = 2
		s.stats.Duplicated++
	}
	dst := s.host(m.To)
	for i := 0; i < copies; i++ {
		s.At(s.now+s.uniform(s.cfg.LatencyMin, s.cfg.LatencyMax), s.onNode(dst, -1, func() {
			ev := TraceEvent{Node: m.To, Peer: m.From, Msg: m.Type, Term: m.Term, Index: m.LogIndex, Count: len(m.Entries), Ok: m.Success}
			if m.Type == raft.MsgAppResp || m.Type == raft.MsgVoteResp {
				ev.Index = m.Index
			}
			if m.Type == raft.MsgSnap {
				ev.Index = m.Snapshot.Index
				s.stats.Installed++
			}
			// A partition that formed while the message was in flight still cuts it off.
			if s.blocked[link{m.From, m.To}] {
				s.stats.Dropped++
				ev.Kind = TrDrop
				s.record(ev)
				return
			}
			s.stats.Delivered++
			ev.Kind = TrDeliver
			s.record(ev)
			s.step(dst, raft.Event{Type: raft.EvMessage, Msg: m})
		}))
	}
}

// -- faults -------------------------------------------------------------------

// Crash stops a node. Its unsynced disk writes, queued messages, timers and
// volatile state are lost.
func (s *Sim) Crash(id raft.NodeID) {
	h := s.host(id)
	if !h.alive {
		return
	}
	h.alive = false
	h.incarnation++
	h.pausedUntil = 0
	h.disk.crash()
	s.check.onCrash(s, h)
	s.record(TraceEvent{Kind: TrCrash, Node: id, Term: h.core.Term()})
}

// Restart boots a crashed node from its disk.
func (s *Sim) Restart(id raft.NodeID) {
	h := s.host(id)
	if h.alive {
		return
	}
	peers := make([]raft.NodeID, len(s.hosts))
	for i := range peers {
		peers[i] = raft.NodeID(i + 1)
	}
	s.record(TraceEvent{Kind: TrRestart, Node: id, Term: h.disk.durable.Term})
	s.boot(h, peers)
}

// Pause freezes a node for d, like a long garbage-collection pause: it
// processes nothing, and everything addressed to it waits.
func (s *Sim) Pause(id raft.NodeID, d Time) {
	h := s.host(id)
	if !h.alive {
		return
	}
	h.pausedUntil = max(h.pausedUntil, s.now+d)
	s.record(TraceEvent{Kind: TrPause, Node: id, Count: int(d)})
}

// Partition blocks every link between nodes in different groups. Nodes not
// listed form one more group together.
func (s *Sim) Partition(groups ...[]raft.NodeID) {
	group := make([]int, len(s.hosts)+1)
	for g, members := range groups {
		for _, id := range members {
			group[id] = g + 1
		}
	}
	s.blocked = map[link]bool{}
	for a := 1; a <= len(s.hosts); a++ {
		for b := 1; b <= len(s.hosts); b++ {
			if group[a] != group[b] {
				s.blocked[link{raft.NodeID(a), raft.NodeID(b)}] = true
			}
		}
	}
	s.record(TraceEvent{Kind: TrPartition, Text: fmt.Sprint(groups)})
}

// Isolate cuts one node off from all the others.
func (s *Sim) Isolate(id raft.NodeID) { s.Partition([]raft.NodeID{id}) }

func (s *Sim) Heal() {
	if len(s.blocked) > 0 {
		s.blocked = map[link]bool{}
		s.record(TraceEvent{Kind: TrHeal})
	}
}

// Propose hands data straight to a node, bypassing clients. It reports
// whether the node accepted it as leader (once the step completes).
func (s *Sim) Propose(id raft.NodeID, data []byte) {
	h := s.host(id)
	s.onNode(h, -1, func() { s.step(h, raft.Event{Type: raft.EvPropose, Data: data}) })()
}
