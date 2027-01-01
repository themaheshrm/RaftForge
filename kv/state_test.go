package kv

import (
	"bytes"
	"reflect"
	"testing"
)

type smHarness struct {
	t   *testing.T
	sm  *StateMachine
	idx uint64
}

func newSM(t *testing.T, maxSessions int) *smHarness {
	return &smHarness{t: t, sm: NewStateMachine(maxSessions)}
}

func (h *smHarness) apply(c Command) Result {
	h.idx++
	return h.sm.Apply(h.idx, c)
}

func (h *smHarness) register() uint64 {
	r := h.apply(Command{Op: OpRegister})
	if r.Status != StatusOK || r.ClientID != h.idx {
		h.t.Fatalf("register: %+v", r)
	}
	return r.ClientID
}

func put(cid, seq uint64, k, v string) Command {
	return Command{Op: OpPut, ClientID: cid, Seq: seq, Key: k, Value: []byte(v)}
}

func cas(cid, seq uint64, k, expected, v string) Command {
	return Command{Op: OpCAS, ClientID: cid, Seq: seq, Key: k, Expected: []byte(expected), Value: []byte(v)}
}

func TestRetryReturnsCachedResultWithoutReapplying(t *testing.T) {
	t.Parallel()
	h := newSM(t, 0)
	c := h.register()
	if r := h.apply(cas(c, 1, "k", "", "x")); r.Succeeded {
		t.Fatal("CAS on absent key with expected=\"\" succeeded")
	}
	h.apply(Command{Op: OpCAS, ClientID: c, Seq: 2, Key: "k", ExpectAbsent: true, Value: []byte("1")})
	first := h.apply(cas(c, 3, "k", "1", "2"))
	if !first.Succeeded {
		t.Fatalf("CAS 1->2: %+v", first)
	}
	// The response was lost; the client retries seq 3. Re-applying would
	// FAIL (the value is now 2) and the client would wrongly conclude its
	// increment did not happen. The cache answers "succeeded" instead.
	again := h.apply(cas(c, 3, "k", "1", "2"))
	if !reflect.DeepEqual(again, first) {
		t.Fatalf("retry got %+v, want cached %+v", again, first)
	}
	if v, _ := h.sm.Lookup("k"); string(v) != "2" {
		t.Fatalf("k = %q", v)
	}
	if s := h.sm.Stats(); s.Writes != 3 || s.Duplicates != 1 {
		t.Fatalf("stats %+v", s)
	}
}

func TestStaleAndUnknownSessionsAreNotApplied(t *testing.T) {
	t.Parallel()
	h := newSM(t, 0)
	c := h.register()
	h.apply(put(c, 1, "k", "a"))
	h.apply(put(c, 2, "k", "b"))
	if r := h.apply(put(c, 1, "k", "a")); r.Status != StatusStale {
		t.Fatalf("old seq: %+v", r)
	}
	if r := h.apply(put(999, 1, "k", "z")); r.Status != StatusSessionExpired {
		t.Fatalf("unknown session: %+v", r)
	}
	if v, _ := h.sm.Lookup("k"); string(v) != "b" {
		t.Fatalf("k = %q, want b", v)
	}
}

func TestCASSemantics(t *testing.T) {
	t.Parallel()
	h := newSM(t, 0)
	c := h.register()
	absent := func(seq uint64, v string) Command {
		return Command{Op: OpCAS, ClientID: c, Seq: seq, Key: "k", ExpectAbsent: true, Value: []byte(v)}
	}
	if r := h.apply(absent(1, "")); !r.Succeeded || r.Found {
		t.Fatalf("create empty: %+v", r)
	}
	// An empty value exists: it is not "absent".
	if r := h.apply(absent(2, "x")); r.Succeeded || !r.Found {
		t.Fatalf("create over empty value: %+v", r)
	}
	if r := h.apply(cas(c, 3, "k", "", "x")); !r.Succeeded {
		t.Fatalf("CAS from empty: %+v", r)
	}
	r := h.apply(cas(c, 4, "k", "nope", "y"))
	if r.Succeeded || !r.Found || string(r.Value) != "x" {
		t.Fatalf("mismatch must report current value: %+v", r)
	}
	if r := h.apply(Command{Op: OpDelete, ClientID: c, Seq: 5, Key: "k"}); !r.Deleted {
		t.Fatalf("delete: %+v", r)
	}
	if r := h.apply(Command{Op: OpDelete, ClientID: c, Seq: 6, Key: "k"}); r.Deleted {
		t.Fatalf("second delete: %+v", r)
	}
	if r := h.apply(Command{Op: OpGet, Key: "k"}); r.Found {
		t.Fatalf("get after delete: %+v", r)
	}
}

// Eviction depends only on log indexes, so every replica evicts the same
// session; the least recently active goes first.
func TestSessionEvictionIsDeterministicLRU(t *testing.T) {
	t.Parallel()
	h := newSM(t, 2)
	a, b := h.register(), h.register()
	h.apply(put(a, 1, "k", "1")) // a is now more recent than b
	c := h.register()            // over the cap: evict b
	if r := h.apply(put(b, 1, "k", "b")); r.Status != StatusSessionExpired {
		t.Fatalf("evicted session still accepted: %+v", r)
	}
	for _, id := range []uint64{a, c} {
		if r := h.apply(put(id, 2, "k", "x")); r.Status != StatusOK {
			t.Fatalf("session %d: %+v", id, r)
		}
	}
}

// Sessions travel in snapshots: a replica restored from one still answers
// a retry of an operation applied before the snapshot from its cache.
func TestSnapshotCarriesSessions(t *testing.T) {
	t.Parallel()
	h := newSM(t, 0)
	c := h.register()
	h.apply(put(c, 1, "a", "1"))
	h.apply(Command{Op: OpCAS, ClientID: c, Seq: 2, Key: "e", ExpectAbsent: true}) // empty value
	want := h.apply(cas(c, 3, "a", "1", "2"))
	snap := h.sm.Snapshot()
	if !bytes.Equal(snap, h.sm.Snapshot()) {
		t.Fatal("snapshot encoding is not deterministic")
	}

	restored := NewStateMachine(0)
	if err := restored.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if restored.LastIndex() != h.idx {
		t.Fatalf("restored lastIndex %d, want %d", restored.LastIndex(), h.idx)
	}
	if !bytes.Equal(restored.Snapshot(), snap) {
		t.Fatal("Snapshot(Restore(s)) != s")
	}
	if got := restored.Apply(h.idx+1, cas(c, 3, "a", "1", "2")); !reflect.DeepEqual(got, want) {
		t.Fatalf("retry after restore: %+v, want cached %+v", got, want)
	}
	if v, ok := restored.Lookup("e"); !ok || len(v) != 0 {
		t.Fatalf("empty value lost: %q %v", v, ok)
	}
	if err := restored.Restore(snap[:len(snap)-1]); err == nil {
		t.Fatal("truncated snapshot accepted")
	}
}

func TestCommandRoundTrip(t *testing.T) {
	t.Parallel()
	for _, c := range []Command{
		{Op: OpRegister, Nonce: 7},
		{Op: OpGet, Key: "k"},
		{Op: OpCAS, ClientID: 1 << 40, Seq: 3, Key: "ключ", Value: []byte{0, 1}, Expected: []byte("x"), ExpectAbsent: true, Nonce: ^uint64(0)},
	} {
		got, err := DecodeCommand(c.Encode())
		if err != nil || !reflect.DeepEqual(got, c) {
			t.Fatalf("round trip %+v -> %+v, %v", c, got, err)
		}
	}
	if _, err := DecodeCommand([]byte{commandVersion, byte(OpPut), 1}); err == nil {
		t.Fatal("truncated command accepted")
	}
}
