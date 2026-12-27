package sim

import "github.com/tarang802/raft-sim/raft"

// Disk is a node's virtual disk. Writes land in a queue of pending batches
// and become durable only when synced; a crash throws the queue away.
type Disk struct {
	durable raft.Persistent
	pending [][]raft.DiskOp
}

func (d *Disk) write(ops []raft.DiskOp) { d.pending = append(d.pending, ops) }

// sync makes the oldest pending batch durable.
func (d *Disk) sync() {
	ops := d.pending[0]
	d.pending = d.pending[1:]
	applyOps(&d.durable, ops)
}

func (d *Disk) crash() { d.pending = nil }

// Load returns a copy of the durable state.
func (d *Disk) Load() raft.Persistent {
	p := d.durable
	p.Log = append([]raft.Entry(nil), d.durable.Log...)
	return p
}

func applyOps(p *raft.Persistent, ops []raft.DiskOp) {
	for _, op := range ops {
		switch op.Type {
		case raft.OpHardState:
			p.HardState = op.HardState
		case raft.OpAppend:
			p.Log = append(p.Log, op.Entries...)
		case raft.OpTruncate:
			p.Log = p.Log[:op.From-p.Snapshot.Index-1]
		case raft.OpSnapshot:
			var rest []raft.Entry
			if last := p.Snapshot.Index + uint64(len(p.Log)); op.Keep && op.Snapshot.Index < last {
				rest = append(rest, p.Log[op.Snapshot.Index-p.Snapshot.Index:]...)
			}
			p.Snapshot, p.Log = op.Snapshot, rest
		}
	}
}
