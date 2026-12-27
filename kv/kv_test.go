package kv

import "testing"

func TestEncodeRoundTrip(t *testing.T) {
	c := Command{Client: 7, Seq: 300, Op: CAS, Key: "k", Value: "new\x00value", Expect: ""}
	got, err := Decode(c.Encode())
	if err != nil || got != c {
		t.Fatalf("got %+v, %v; want %+v", got, err, c)
	}
	if _, err := Decode([]byte{byte(Put), 1, 1, 9}); err == nil {
		t.Fatal("expected error for truncated command")
	}
}

func TestOperations(t *testing.T) {
	s := NewStore()
	if r, _ := s.Apply(Command{Client: 1, Seq: 1, Op: Get, Key: "x"}); r.Found {
		t.Fatalf("get on empty store found %q", r.Value)
	}
	s.Apply(Command{Client: 1, Seq: 2, Op: Put, Key: "x", Value: "a"})
	if r, _ := s.Apply(Command{Client: 1, Seq: 3, Op: CAS, Key: "x", Expect: "b", Value: "c"}); r.OK {
		t.Fatal("cas with wrong expectation succeeded")
	}
	if r, _ := s.Apply(Command{Client: 1, Seq: 4, Op: CAS, Key: "x", Expect: "a", Value: "c"}); !r.OK {
		t.Fatal("cas with right expectation failed")
	}
	if r, _ := s.Apply(Command{Client: 1, Seq: 5, Op: CAS, Key: "missing", Expect: "", Value: "c"}); r.OK {
		t.Fatal("cas on a missing key succeeded")
	}
	if v, _ := s.Get("x"); v != "c" {
		t.Fatalf("x = %q, want c", v)
	}
}

func TestRetriedCommandAppliesOnce(t *testing.T) {
	s := NewStore()
	put := Command{Client: 1, Seq: 1, Op: Put, Key: "x", Value: "a"}
	cas := Command{Client: 2, Seq: 1, Op: CAS, Key: "x", Expect: "a", Value: "b"}
	s.Apply(put)
	first, fresh := s.Apply(cas)
	if !first.OK || !fresh {
		t.Fatalf("first cas: %+v fresh=%v", first, fresh)
	}
	// Client 1 retries its put after the cas: it must not clobber "b".
	s.Apply(put)
	// Client 2 retries its cas: it must report the original success, not re-run and fail.
	again, fresh := s.Apply(cas)
	if again != first || fresh {
		t.Fatalf("retried cas returned %+v fresh=%v, want %+v", again, fresh, first)
	}
	if v, _ := s.Get("x"); v != "b" {
		t.Fatalf("x = %q, want b", v)
	}
	if s.Applied != 2 || s.Duplicates != 2 {
		t.Fatalf("applied=%d duplicates=%d, want 2 and 2", s.Applied, s.Duplicates)
	}
	// A command older than the client's latest is ignored outright.
	s.Apply(Command{Client: 1, Seq: 2, Op: Put, Key: "x", Value: "z"})
	if _, fresh := s.Apply(put); fresh {
		t.Fatal("stale command took effect")
	}
}

func TestSnapshotKeepsSessions(t *testing.T) {
	s := NewStore()
	put := Command{Client: 1, Seq: 1, Op: Put, Key: "x", Value: "a"}
	cas := Command{Client: 2, Seq: 1, Op: CAS, Key: "x", Expect: "a", Value: "b"}
	s.Apply(put)
	first, _ := s.Apply(cas)

	r := NewStore()
	r.Apply(Command{Client: 9, Seq: 9, Op: Put, Key: "leftover", Value: "z"})
	if err := r.Restore(s.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.Get("leftover"); ok {
		t.Fatal("restore kept old state")
	}
	if again, fresh := r.Apply(cas); fresh || again != first {
		t.Fatalf("retry after restore: %+v fresh=%v, want the original %+v", again, fresh, first)
	}
	if string(r.Snapshot()) != string(s.Snapshot()) {
		t.Fatal("equal states serialized differently")
	}
}
