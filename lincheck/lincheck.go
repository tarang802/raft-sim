// Package lincheck decides whether a concurrent history is linearizable with
// respect to a sequential model.
//
// It is the Wing & Gong search with Lowe's memoization, as used by
// Porcupine: walk the history in real-time order, tentatively linearize any
// operation whose call has been seen, backtrack when an operation returns
// before it could be placed, and never revisit a (set of placed operations,
// model state) pair. Callers should split histories into independent parts
// (for a key-value store, one per key) before checking; that is what keeps
// the search tractable.
package lincheck

import (
	"math"
	"sort"
	"unsafe"
)

// Unknown is the Return time of an operation whose outcome was never
// observed. It may take effect at any point after its call, or not at all.
const Unknown = math.MaxInt64

// Op is one operation in a history. Call and Return are timestamps from one
// clock. Ops that touch at a single instant count as concurrent.
type Op[I, O any] struct {
	In     I
	Out    O
	Call   int64
	Return int64
}

// Model is a sequential specification. Step reports whether applying in,
// observed to return out, is legal in state, and the state afterwards.
// For an operation whose output is unknown, Step must accept any output.
type Model[S comparable, I, O any] struct {
	Init func() S
	Step func(state S, in I, out O) (bool, S)
}

type Verdict uint8

const (
	Ok Verdict = iota + 1
	Illegal
	GaveUp // exceeded the step budget
)

func (v Verdict) String() string {
	return [...]string{"", "ok", "illegal", "gave up"}[v]
}

type Result struct {
	Verdict Verdict
	Steps   int // model steps taken
}

type event struct {
	call       bool
	id         int
	time       int64
	match      *event // a call's return event
	prev, next *event
}

// Check searches for a linearization. maxSteps bounds the work; 0 means no bound.
func Check[S comparable, I, O any](m Model[S, I, O], ops []Op[I, O], maxSteps int) Result {
	head := buildList(ops)
	words := (len(ops) + 63) / 64
	bits := make([]uint64, words)
	type key struct {
		bits  string
		state S
	}
	seen := map[key]struct{}{}
	type frame struct {
		e     *event
		state S
	}
	var stack []frame

	state := m.Init()
	steps := 0
	e := head.next
	for head.next != nil {
		if maxSteps > 0 && steps >= maxSteps {
			return Result{GaveUp, steps}
		}
		if !e.call {
			// An operation returned before we found a place for it: backtrack.
			if len(stack) == 0 {
				return Result{Illegal, steps}
			}
			f := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			state = f.state
			bits[f.e.id/64] &^= 1 << (f.e.id % 64)
			unlift(f.e)
			e = f.e.next
			continue
		}
		steps++
		op := ops[e.id]
		if ok, next := m.Step(state, op.In, op.Out); ok {
			bits[e.id/64] |= 1 << (e.id % 64)
			k := key{bitsKey(bits), next}
			if _, dup := seen[k]; !dup {
				seen[k] = struct{}{}
				stack = append(stack, frame{e, state})
				state = next
				lift(e)
				e = head.next
				continue
			}
			bits[e.id/64] &^= 1 << (e.id % 64)
		}
		e = e.next
	}
	return Result{Ok, steps}
}

func buildList[I, O any](ops []Op[I, O]) *event {
	events := make([]*event, 0, 2*len(ops))
	for i, op := range ops {
		ret := &event{id: i, time: op.Return}
		events = append(events, &event{call: true, id: i, time: op.Call, match: ret}, ret)
	}
	sort.SliceStable(events, func(i, j int) bool {
		a, b := events[i], events[j]
		if a.time != b.time {
			return a.time < b.time
		}
		return a.call && !b.call // calls first: ops that touch are concurrent
	})
	head := &event{}
	prev := head
	for _, e := range events {
		prev.next, e.prev = e, prev
		prev = e
	}
	return head
}

// lift removes an operation's call and return from the list.
func lift(call *event) {
	for _, e := range []*event{call, call.match} {
		e.prev.next = e.next
		if e.next != nil {
			e.next.prev = e.prev
		}
	}
}

// unlift undoes lift.
func unlift(call *event) {
	for _, e := range []*event{call.match, call} {
		e.prev.next = e
		if e.next != nil {
			e.next.prev = e
		}
	}
}

func bitsKey(bits []uint64) string {
	if len(bits) == 0 {
		return ""
	}
	return string(unsafe.Slice((*byte)(unsafe.Pointer(&bits[0])), len(bits)*8))
}
