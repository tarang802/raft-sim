// Package kv is the replicated state machine: a string key-value store with
// put, get and compare-and-set, and client sessions so that a retried
// command takes effect at most once.
package kv

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
)

type Op uint8

const (
	Put Op = iota + 1
	Get
	CAS
)

func (o Op) String() string {
	switch o {
	case Put:
		return "put"
	case Get:
		return "get"
	case CAS:
		return "cas"
	}
	return fmt.Sprintf("Op(%d)", o)
}

// Command is one client request. (Client, Seq) identifies it across retries;
// each client issues sequence numbers in increasing order.
type Command struct {
	Client int
	Seq    uint64
	Op     Op
	Key    string
	Value  string // put, cas: the new value
	Expect string // cas: the value the key must hold
}

func (c Command) String() string {
	switch c.Op {
	case Put:
		return fmt.Sprintf("c%d#%d put(%s, %s)", c.Client, c.Seq, c.Key, c.Value)
	case CAS:
		return fmt.Sprintf("c%d#%d cas(%s, %s -> %s)", c.Client, c.Seq, c.Key, c.Expect, c.Value)
	}
	return fmt.Sprintf("c%d#%d get(%s)", c.Client, c.Seq, c.Key)
}

// Result is what a command returned. Get fills Value and Found; CAS sets OK
// when it swapped; Put always sets OK.
type Result struct {
	Value string
	Found bool
	OK    bool
}

func (c Command) Encode() []byte {
	b := make([]byte, 0, 16+len(c.Key)+len(c.Value)+len(c.Expect))
	b = append(b, byte(c.Op))
	b = binary.AppendUvarint(b, uint64(c.Client))
	b = binary.AppendUvarint(b, c.Seq)
	for _, s := range []string{c.Key, c.Value, c.Expect} {
		b = binary.AppendUvarint(b, uint64(len(s)))
		b = append(b, s...)
	}
	return b
}

var errCorrupt = errors.New("kv: corrupt command")

func Decode(b []byte) (Command, error) {
	if len(b) == 0 {
		return Command{}, errCorrupt
	}
	c := Command{Op: Op(b[0])}
	b = b[1:]
	readUint := func() uint64 {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			b = nil
			return 0
		}
		b = b[n:]
		return v
	}
	c.Client = int(readUint())
	c.Seq = readUint()
	strs := make([]string, 3)
	for i := range strs {
		n := readUint()
		if uint64(len(b)) < n {
			return Command{}, errCorrupt
		}
		strs[i], b = string(b[:n]), b[n:]
	}
	c.Key, c.Value, c.Expect = strs[0], strs[1], strs[2]
	return c, nil
}

type session struct {
	seq    uint64
	result Result
}

// Store is one replica of the state machine.
type Store struct {
	data     map[string]string
	sessions map[int]session

	Applied    int // commands that took effect
	Duplicates int // commands recognized as retries and not re-executed
}

func NewStore() *Store {
	return &Store{data: map[string]string{}, sessions: map[int]session{}}
}

// Apply executes c unless its client already ran it, in which case it
// returns the remembered result. A command older than the client's latest
// is ignored; fresh reports whether c took effect now.
func (s *Store) Apply(c Command) (res Result, fresh bool) {
	if last, ok := s.sessions[c.Client]; ok && c.Seq <= last.seq {
		s.Duplicates++
		if c.Seq == last.seq {
			return last.result, false
		}
		return Result{}, false
	}
	switch c.Op {
	case Put:
		s.data[c.Key] = c.Value
		res = Result{OK: true}
	case Get:
		res.Value, res.Found = s.data[c.Key]
	case CAS:
		cur, ok := s.data[c.Key]
		res = Result{Value: cur, Found: ok}
		if ok && cur == c.Expect {
			s.data[c.Key] = c.Value
			res.OK = true
		}
	}
	s.sessions[c.Client] = session{c.Seq, res}
	s.Applied++
	return res, true
}

type savedSession struct {
	Seq    uint64
	Result Result
}

type savedState struct {
	Data     map[string]string
	Sessions map[int]savedSession
}

// Snapshot serializes the state, sessions included: without them a retry
// arriving after a restore would run twice. Equal states serialize to equal
// bytes (encoding/json sorts map keys).
func (s *Store) Snapshot() []byte {
	st := savedState{Data: s.data, Sessions: make(map[int]savedSession, len(s.sessions))}
	for id, sess := range s.sessions {
		st.Sessions[id] = savedSession{sess.seq, sess.result}
	}
	b, err := json.Marshal(st)
	if err != nil {
		panic(err) // plain strings and integers always marshal
	}
	return b
}

// Restore replaces the state with a snapshot's.
func (s *Store) Restore(b []byte) error {
	var st savedState
	if err := json.Unmarshal(b, &st); err != nil {
		return err
	}
	s.data, s.sessions = map[string]string{}, map[int]session{}
	for k, v := range st.Data {
		s.data[k] = v
	}
	for id, sess := range st.Sessions {
		s.sessions[id] = session{sess.Seq, sess.Result}
	}
	return nil
}

// Get reads a key directly, for tests.
func (s *Store) Get(key string) (string, bool) {
	v, ok := s.data[key]
	return v, ok
}
