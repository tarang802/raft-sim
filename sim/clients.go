package sim

import (
	"fmt"

	"github.com/tarang802/raft-sim/kv"
	"github.com/tarang802/raft-sim/raft"
)

// Workload configures the simulated clients. Each client runs one operation
// at a time and records every one of them in the history.
type Workload struct {
	Clients int
	Keys    []string
	MaxOps  int  // stop issuing new operations after this many in total
	Until   Time // or after this time

	PutPercent, GetPercent int // the rest are compare-and-set

	AttemptTimeout Time // wait this long for a reply before trying another node
	OpTimeout      Time // give up on an operation after this long
}

func DefaultWorkload() Workload {
	return Workload{
		Clients:        4,
		Keys:           []string{"a", "b", "c"},
		MaxOps:         150,
		Until:          4 * Second,
		PutPercent:     40,
		GetPercent:     40,
		AttemptTimeout: 100 * Millisecond,
		OpTimeout:      1 * Second,
	}
}

type Status uint8

const (
	Pending Status = iota
	OK
	Fail    // definitely did not take effect
	Unknown // timed out: may or may not have taken effect
)

func (s Status) String() string {
	return [...]string{"pending", "ok", "fail", "unknown"}[s]
}

// Operation is one entry of the client history.
type Operation struct {
	Cmd    kv.Command
	Call   Time
	Return Time // meaningless unless Status is OK or Fail
	Result kv.Result
	Status Status
}

func (o Operation) String() string {
	switch o.Status {
	case OK:
		return fmt.Sprintf("[%.3f, %.3f] %s -> %+v", ms(o.Call), ms(o.Return), o.Cmd, o.Result)
	case Fail:
		return fmt.Sprintf("[%.3f, %.3f] %s -> fail", ms(o.Call), ms(o.Return), o.Cmd)
	}
	return fmt.Sprintf("[%.3f, ...] %s -> %s", ms(o.Call), o.Cmd, o.Status)
}

func ms(t Time) float64 { return float64(t) / float64(Millisecond) }

type request struct {
	client  int
	seq     uint64
	attempt int
}

type waiterKey struct {
	client int
	seq    uint64
}

// kvHost is a node's state machine plus the client requests it accepted and
// still owes a reply.
type kvHost struct {
	store   *kv.Store
	waiters map[waiterKey]bool
}

func newKVHost() *kvHost {
	return &kvHost{store: kv.NewStore(), waiters: map[waiterKey]bool{}}
}

func (s *Sim) applyKV(h *host, entries []raft.Entry) {
	for _, e := range entries {
		if e.Data == nil {
			continue // a leader's no-op
		}
		cmd, err := kv.Decode(e.Data)
		if err != nil {
			panic(fmt.Sprintf("n%d applied undecodable entry %d: %v", h.id, e.Index, err))
		}
		res, _ := h.kv.store.Apply(cmd)
		k := waiterKey{cmd.Client, cmd.Seq}
		if h.kv.waiters[k] {
			delete(h.kv.waiters, k)
			s.clients.reply(s, cmd.Client, cmd.Seq, res)
		}
	}
}

// Store exposes a node's state machine for inspection.
func (s *Sim) Store(id raft.NodeID) *kv.Store { return s.host(id).kv.store }

type client struct {
	id       int
	seq      uint64
	target   raft.NodeID
	op       int // index into history of the operation in progress, or -1
	cmd      kv.Command
	attempt  int
	deadline Time
	maybe    bool              // an attempt may have reached a leader
	lastSeen map[string]string // the last value this client saw per key, for cas
}

type clientSet struct {
	cfg     Workload
	clients []*client
	history []Operation
}

// AddWorkload starts clients. Call it before Run.
func (s *Sim) AddWorkload(w Workload) {
	cs := &clientSet{cfg: w}
	s.clients = cs
	for i := 0; i < w.Clients; i++ {
		c := &client{id: i + 1, op: -1, target: raft.NodeID(1 + s.rng.Intn(len(s.hosts))), lastSeen: map[string]string{}}
		cs.clients = append(cs.clients, c)
		s.At(s.now+s.uniform(0, 10*Millisecond), func() { cs.next(s, c) })
	}
}

// History returns every operation the clients issued.
func (s *Sim) History() []Operation {
	if s.clients == nil {
		return nil
	}
	return s.clients.history
}

func (cs *clientSet) next(s *Sim, c *client) {
	if s.now >= cs.cfg.Until || len(cs.history) >= cs.cfg.MaxOps {
		c.op = -1
		return
	}
	c.seq++
	cmd := kv.Command{Client: c.id, Seq: c.seq, Key: cs.cfg.Keys[s.rng.Intn(len(cs.cfg.Keys))]}
	switch p := s.rng.Intn(100); {
	case p < cs.cfg.PutPercent:
		cmd.Op, cmd.Value = kv.Put, fmt.Sprintf("%d.%d", c.id, c.seq)
	case p < cs.cfg.PutPercent+cs.cfg.GetPercent:
		cmd.Op = kv.Get
	default:
		cmd.Op, cmd.Value, cmd.Expect = kv.CAS, fmt.Sprintf("%d.%d", c.id, c.seq), c.lastSeen[cmd.Key]
	}
	c.cmd, c.op, c.attempt, c.maybe = cmd, len(cs.history), 0, false
	c.deadline = s.now + cs.cfg.OpTimeout
	cs.history = append(cs.history, Operation{Cmd: cmd, Call: s.now})
	cs.try(s, c)
}

func (cs *clientSet) try(s *Sim, c *client) {
	if s.now >= c.deadline {
		status := Fail
		if c.maybe {
			status = Unknown
		}
		cs.finish(s, c, status, kv.Result{})
		return
	}
	c.attempt++
	req := request{client: c.id, seq: c.seq, attempt: c.attempt}
	h := s.host(c.target)
	data := c.cmd.Encode()
	if s.rng.Float64() >= s.cfg.DropRate {
		s.At(s.now+s.uniform(s.cfg.LatencyMin, s.cfg.LatencyMax), s.onNode(h, -1, func() {
			h.proposing = &req
			s.step(h, raft.Event{Type: raft.EvPropose, Data: data})
			h.proposing = nil
		}))
	}
	op, attempt := c.op, c.attempt
	s.At(s.now+cs.cfg.AttemptTimeout, func() {
		if c.op == op && c.attempt == attempt {
			c.maybe = true // the request or its reply may just have been lost
			c.target = cs.otherNode(s, c.target)
			cs.try(s, c)
		}
	})
}

func (cs *clientSet) otherNode(s *Sim, not raft.NodeID) raft.NodeID {
	n := raft.NodeID(1 + s.rng.Intn(len(s.hosts)-1))
	if len(s.hosts) == 1 {
		return 1
	}
	if n >= not {
		n++
	}
	return n
}

// onProposal runs when a node's answer to a proposal is durable.
func (cs *clientSet) onProposal(s *Sim, h *host, req request, p *raft.ProposalResult) {
	s.record(TraceEvent{Kind: TrPropose, Node: h.id, Term: p.Term, Index: p.Index, Ok: p.Accepted, Text: fmt.Sprintf("c%d#%d", req.client, req.seq)})
	if p.Accepted {
		h.kv.waiters[waiterKey{req.client, req.seq}] = true
		return
	}
	c := cs.clients[req.client-1]
	hint := p.Leader
	s.deliverToClient(func() {
		if c.seq != req.seq || c.attempt != req.attempt || c.op < 0 {
			return
		}
		// A definite "not leader": this attempt did not take effect.
		if hint != raft.None && hint != c.target {
			c.target = hint
		} else {
			c.target = cs.otherNode(s, c.target)
		}
		c.attempt++ // void this attempt's timeout
		op, attempt := c.op, c.attempt
		s.At(s.now+2*Millisecond, func() {
			if c.op == op && c.attempt == attempt { // a reply may have finished the op meanwhile
				cs.try(s, c)
			}
		})
	})
}

func (cs *clientSet) reply(s *Sim, clientID int, seq uint64, res kv.Result) {
	c := cs.clients[clientID-1]
	s.deliverToClient(func() {
		if c.seq == seq && c.op >= 0 {
			cs.finish(s, c, OK, res)
		}
	})
}

func (s *Sim) deliverToClient(fn func()) {
	if s.rng.Float64() < s.cfg.DropRate {
		return
	}
	s.At(s.now+s.uniform(s.cfg.LatencyMin, s.cfg.LatencyMax), fn)
}

func (cs *clientSet) finish(s *Sim, c *client, status Status, res kv.Result) {
	op := &cs.history[c.op]
	op.Return, op.Status, op.Result = s.now, status, res
	if status == OK {
		switch c.cmd.Op {
		case kv.Get, kv.CAS:
			if res.Found {
				c.lastSeen[c.cmd.Key] = res.Value
			}
			if c.cmd.Op == kv.CAS && res.OK {
				c.lastSeen[c.cmd.Key] = c.cmd.Value
			}
		case kv.Put:
			c.lastSeen[c.cmd.Key] = c.cmd.Value
		}
	}
	s.record(TraceEvent{Kind: TrClient, Text: op.String()})
	c.op = -1
	s.At(s.now+s.uniform(0, 5*Millisecond), func() { cs.next(s, c) })
}
