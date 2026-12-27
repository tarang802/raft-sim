package sim

import (
	"fmt"

	"github.com/tarang802/raft-sim/raft"
)

// Violation is a broken safety property. The simulation stops at the first one.
type Violation struct {
	Invariant string
	At        int64
	Detail    string
}

func (v *Violation) Error() string {
	return fmt.Sprintf("%s violated at %.3fms: %s", v.Invariant, float64(v.At)/1000, v.Detail)
}

const (
	InvElectionSafety     = "election safety"
	InvLeaderAppendOnly   = "leader append-only"
	InvLogMatching        = "log matching"
	InvLeaderCompleteness = "leader completeness"
	InvStateMachineSafety = "state machine safety"
	InvLinearizability    = "linearizability"
)

// mirror tracks one node's log as its disk writes are issued: entry terms,
// plus a hash chain so two logs' prefixes compare in O(1).
type mirror struct {
	terms  []uint64
	hashes []uint64 // each entry on its own
	chain  []uint64
}

func (m *mirror) len() uint64 { return uint64(len(m.terms)) }

func (m *mirror) truncate(from uint64) {
	m.terms, m.hashes, m.chain = m.terms[:from-1], m.hashes[:from-1], m.chain[:from-1]
}

func (m *mirror) append(entries []raft.Entry) {
	for _, e := range entries {
		m.push(e.Term, entryHash(e))
	}
}

func (m *mirror) push(term, hash uint64) {
	prev := uint64(fnvOffset)
	if len(m.chain) > 0 {
		prev = m.chain[len(m.chain)-1]
	}
	m.terms = append(m.terms, term)
	m.hashes = append(m.hashes, hash)
	m.chain = append(m.chain, fnvMix(prev, hash))
}

func entryHash(e raft.Entry) uint64 {
	h := fnvMix(fnvMix(fnvOffset, e.Term), e.Index)
	for _, c := range e.Data {
		h = fnvMix(h, uint64(c))
	}
	return h
}

// checker verifies Raft's safety properties (Figure 3) as the simulation runs.
// Each check is incremental, so all of them run after every simulated step.
type checker struct {
	logs      []mirror               // by node id - 1
	leaders   map[uint64]raft.NodeID // term -> the node that led it
	committed []uint64               // hash chain of the committed prefix, as first made durable
	// commitTerm[i] bounds from above the term in which index i+1 was
	// committed: the lowest term of any node seen committing it.
	commitTerm []uint64
	// The committed entries themselves, to stand in for a log prefix that a
	// snapshot replaced.
	prefix    mirror
	snapshots map[uint64]uint64 // index -> hash of the state machine there
	applied   []uint64          // entry hash applied at each index
	err       *Violation
}

func newChecker(nodes int) *checker {
	return &checker{logs: make([]mirror, nodes), leaders: map[uint64]raft.NodeID{}, snapshots: map[uint64]uint64{}}
}

func (c *checker) fail(at int64, invariant, format string, args ...any) {
	if c.err == nil {
		c.err = &Violation{Invariant: invariant, At: at, Detail: fmt.Sprintf(format, args...)}
	}
}

// afterStep checks election safety and, for each newly seen leader, leader completeness.
func (c *checker) afterStep(s *Sim) {
	for _, h := range s.hosts {
		if !h.alive || h.core.Role() != raft.Leader {
			continue
		}
		term := h.core.Term()
		other, seen := c.leaders[term]
		if seen {
			if other != h.id {
				c.fail(s.now, InvElectionSafety, "n%d and n%d both lead term %d", other, h.id, term)
			}
			continue
		}
		c.leaders[term] = h.id
		// Leader completeness covers entries committed in earlier terms only:
		// a leader of a stale term (say, one that was paused mid-election)
		// need not hold what a later term committed.
		n := uint64(len(c.committed))
		for n > 0 && c.commitTerm[n-1] >= term {
			n--
		}
		if n > 0 {
			m := &c.logs[h.id-1]
			if m.len() < n || m.chain[n-1] != c.committed[n-1] {
				c.fail(s.now, InvLeaderCompleteness,
					"n%d leads term %d but its log (len %d) lacks the prefix (len %d) committed before it", h.id, term, m.len(), n)
			}
		}
	}
}

// onPersist mirrors disk writes as they are issued and checks that leaders
// only append and that logs still match pairwise.
func (c *checker) onPersist(s *Sim, h *host, ops []raft.DiskOp) {
	m := &c.logs[h.id-1]
	leader := h.core.Role() == raft.Leader
	changed := uint64(0)
	for _, op := range ops {
		switch op.Type {
		case raft.OpTruncate:
			if leader {
				c.fail(s.now, InvLeaderAppendOnly, "leader n%d deleted entries from index %d", h.id, op.From)
			}
			m.truncate(op.From)
			changed = minNonZero(changed, op.From)
		case raft.OpSnapshot:
			if !c.installSnapshot(s, h, op) {
				return
			}
			changed = 1
		case raft.OpAppend:
			first := op.Entries[0].Index
			if first != m.len()+1 {
				c.fail(s.now, InvLeaderAppendOnly, "n%d wrote index %d over a log of length %d", h.id, first, m.len())
				return
			}
			m.append(op.Entries)
			changed = minNonZero(changed, first)
		}
	}
	if changed > 0 {
		c.checkLogMatching(s, h.id, changed)
	}
}

// onCrash rewinds the mirror to what actually reached the disk.
func (c *checker) onCrash(s *Sim, h *host) {
	c.logs[h.id-1] = c.committedPrefix(h.disk.durable.Snapshot.Index)
	c.logs[h.id-1].append(h.disk.durable.Log)
	c.checkLogMatching(s, h.id, 1)
}

// committedPrefix is a fresh mirror of the first n committed entries.
func (c *checker) committedPrefix(n uint64) mirror {
	return mirror{
		terms:  append([]uint64(nil), c.prefix.terms[:n]...),
		hashes: append([]uint64(nil), c.prefix.hashes[:n]...),
		chain:  append([]uint64(nil), c.prefix.chain[:n]...),
	}
}

// installSnapshot mirrors OpSnapshot. The mirror never forgets entries: the
// part a snapshot covers becomes the committed prefix it stands for.
func (c *checker) installSnapshot(s *Sim, h *host, op raft.DiskOp) bool {
	m, snap := &c.logs[h.id-1], op.Snapshot
	if snap.Index > c.prefix.len() || c.prefix.terms[snap.Index-1] != snap.Term {
		c.fail(s.now, InvStateMachineSafety, "n%d stored a snapshot at index %d term %d, which is not a committed entry", h.id, snap.Index, snap.Term)
		return false
	}
	next := c.committedPrefix(snap.Index)
	if op.Keep {
		for i := snap.Index; i < m.len(); i++ {
			next.push(m.terms[i], m.hashes[i])
		}
	}
	*m = next
	return true
}

// onSnapshot runs when a node serializes its state machine or resets it to a
// snapshot: at a given index, every node must have the same state.
func (c *checker) onSnapshot(s *Sim, h *host, index uint64, data []byte) {
	hash := uint64(fnvOffset)
	for _, b := range data {
		hash = fnvMix(hash, uint64(b))
	}
	if known, ok := c.snapshots[index]; ok && known != hash {
		c.fail(s.now, InvStateMachineSafety, "n%d has a different state machine at index %d", h.id, index)
	}
	c.snapshots[index] = hash
}

// checkLogMatching compares node x, whose log changed from index `from`,
// with every other node: wherever two logs hold the same term at the same
// index, their prefixes up to it must be identical. Only the highest such
// index needs checking, since equal chains there imply equal prefixes.
func (c *checker) checkLogMatching(s *Sim, x raft.NodeID, from uint64) {
	a := &c.logs[x-1]
	for y := range c.logs {
		if raft.NodeID(y+1) == x {
			continue
		}
		b := &c.logs[y]
		for i := min(a.len(), b.len()); i >= from && i > 0; i-- {
			if a.terms[i-1] == b.terms[i-1] {
				if a.chain[i-1] != b.chain[i-1] {
					c.fail(s.now, InvLogMatching, "n%d and n%d both hold term %d at index %d but differ before it", x, y+1, a.terms[i-1], i)
				}
				break
			}
		}
	}
}

// onCommit runs when an output carrying commit index ci becomes durable.
func (c *checker) onCommit(s *Sim, h *host, ci uint64) {
	if ci == 0 {
		return
	}
	m := &c.logs[h.id-1]
	if ci > m.len() {
		c.fail(s.now, InvStateMachineSafety, "n%d committed index %d but its log has only %d entries", h.id, ci, m.len())
		return
	}
	term := h.core.Term()
	n := uint64(len(c.committed))
	if ci <= n {
		if m.chain[ci-1] != c.committed[ci-1] {
			c.fail(s.now, InvStateMachineSafety, "n%d committed a different entry at index %d", h.id, ci)
		}
	} else {
		if n > 0 && m.chain[n-1] != c.committed[n-1] {
			c.fail(s.now, InvStateMachineSafety, "n%d committed index %d over a different committed prefix", h.id, ci)
			return
		}
		c.committed = append(c.committed, m.chain[n:ci]...)
		for i := n; i < ci; i++ {
			c.prefix.push(m.terms[i], m.hashes[i])
		}
		for range m.chain[n:ci] {
			c.commitTerm = append(c.commitTerm, term)
		}
	}
	// Commit terms rise with the index, so only a tail can exceed this one.
	for i := int(ci) - 1; i >= 0 && c.commitTerm[i] > term; i-- {
		c.commitTerm[i] = term
	}
}

func (c *checker) onApply(s *Sim, h *host, entries []raft.Entry) {
	for _, e := range entries {
		hsh := entryHash(e)
		switch {
		case e.Index <= uint64(len(c.applied)):
			if c.applied[e.Index-1] != hsh {
				c.fail(s.now, InvStateMachineSafety, "n%d applied a different entry at index %d (term %d)", h.id, e.Index, e.Term)
			}
		case e.Index == uint64(len(c.applied))+1:
			c.applied = append(c.applied, hsh)
		default:
			c.fail(s.now, InvStateMachineSafety, "n%d applied index %d before index %d", h.id, e.Index, len(c.applied)+1)
		}
	}
}

func minNonZero(a, b uint64) uint64 {
	if a == 0 || b < a {
		return b
	}
	return a
}
