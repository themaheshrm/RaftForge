package raft

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
)

// Unit tests for every index <-> position conversion in log.go, at each
// boundary, with and without a snapshot offset.

// logCore builds a core whose snapshot ends at (snapIndex, snapTerm) and
// whose log holds entries snapIndex+1.. with the given terms. The store
// mirrors it, so truncate/append can run.
func logCore(t *testing.T, snapIndex, snapTerm uint64, terms ...uint64) *core {
	t.Helper()
	store := NewMemoryStorage()
	if snapIndex > 0 {
		if err := store.SaveSnapshot(Snapshot{LastIncludedIndex: snapIndex, LastIncludedTerm: snapTerm}); err != nil {
			t.Fatal(err)
		}
	}
	c := &core{id: "t", store: store, snapIndex: snapIndex, snapTerm: snapTerm}
	es := make([]LogEntry, len(terms))
	for k, term := range terms {
		es[k] = LogEntry{Index: snapIndex + 1 + uint64(k), Term: term, Data: fmt.Appendf(nil, "e%d", snapIndex+1+uint64(k))}
	}
	c.appendLocal(es...)
	return c
}

func mustPanic(t *testing.T, what string, f func()) {
	t.Helper()
	defer func() {
		if recover() == nil {
			t.Fatalf("%s did not panic", what)
		}
	}()
	f()
}

func TestIndexBoundsWithSnapshot(t *testing.T) {
	t.Parallel()
	c := logCore(t, 10, 3, 3, 4, 4, 5, 5) // entries 11..15
	if c.firstIndex() != 11 || c.lastIndex() != 15 {
		t.Fatalf("first/last = %d/%d, want 11/15", c.firstIndex(), c.lastIndex())
	}
	for i, want := range map[uint64]bool{9: false, 10: false, 11: true, 15: true, 16: false} {
		if c.inLog(i) != want {
			t.Errorf("inLog(%d) = %v, want %v", i, !want, want)
		}
	}
	if c.pos(11) != 0 || c.pos(15) != 4 {
		t.Fatalf("pos(11)=%d pos(15)=%d, want 0 and 4", c.pos(11), c.pos(15))
	}
	mustPanic(t, "pos(snapIndex)", func() { c.pos(10) })
	mustPanic(t, "pos(last+1)", func() { c.pos(16) })
	if i, term := c.lastLog(); i != 15 || term != 5 {
		t.Fatalf("lastLog = %d@%d", i, term)
	}
}

func TestTermAtCoversSnapshotPoint(t *testing.T) {
	t.Parallel()
	c := logCore(t, 10, 3, 3, 4, 4, 5, 5)
	for i, want := range map[uint64]uint64{10: 3, 11: 3, 12: 4, 13: 4, 14: 5, 15: 5} {
		if got := c.termAt(i); got != want {
			t.Errorf("termAt(%d) = %d, want %d", i, got, want)
		}
	}
	mustPanic(t, "termAt(compacted)", func() { c.termAt(9) })
	mustPanic(t, "termAt(last+1)", func() { c.termAt(16) })

	none := logCore(t, 0, 0, 1, 1)
	if none.termAt(0) != 0 || none.termAt(1) != 1 || none.pos(1) != 0 {
		t.Fatal("without a snapshot, index 0 has term 0 and index 1 is log[0]")
	}
}

func TestEntryAndSliceUsePositions(t *testing.T) {
	t.Parallel()
	c := logCore(t, 10, 3, 3, 4, 4, 5, 5)
	for i := uint64(11); i <= 15; i++ {
		if e := c.entry(i); e.Index != i {
			t.Fatalf("entry(%d).Index = %d", i, e.Index)
		}
	}
	mustPanic(t, "entry(snapIndex)", func() { c.entry(10) })
	indexes := func(es []LogEntry) []uint64 {
		var out []uint64
		for _, e := range es {
			out = append(out, e.Index)
		}
		return out
	}
	for _, tc := range []struct {
		from, to uint64
		want     []uint64
	}{
		{11, 15, []uint64{11, 12, 13, 14, 15}},
		{12, 12, []uint64{12}},
		{15, 15, []uint64{15}},
		{13, 12, nil}, // empty range
		{16, 15, nil}, // nothing after the end: how sendAppend asks for "no entries"
	} {
		if got := indexes(c.slice(tc.from, tc.to)); !slices.Equal(got, tc.want) {
			t.Errorf("slice(%d, %d) = %v, want %v", tc.from, tc.to, got, tc.want)
		}
	}
	mustPanic(t, "slice from snapIndex", func() { c.slice(10, 12) })
	mustPanic(t, "slice past the end", func() { c.slice(12, 16) })
}

func TestEmptyLogAfterSnapshot(t *testing.T) {
	t.Parallel()
	c := logCore(t, 10, 3)
	if c.firstIndex() != 11 || c.lastIndex() != 10 || c.inLog(10) || c.inLog(11) {
		t.Fatalf("empty log: first %d last %d", c.firstIndex(), c.lastIndex())
	}
	if i, term := c.lastLog(); i != 10 || term != 3 {
		t.Fatalf("lastLog of an empty log = %d@%d, want the snapshot point 10@3", i, term)
	}
	if c.slice(11, 10) != nil {
		t.Fatal("slice of nothing is not nil")
	}
	if _, ok := c.lastIndexOfTerm(3); ok {
		t.Fatal("lastIndexOfTerm found an entry in an empty log")
	}
}

func TestLastIndexOfTermStopsAtSnapshot(t *testing.T) {
	t.Parallel()
	c := logCore(t, 10, 3, 3, 4, 4, 5, 5)
	for term, want := range map[uint64]uint64{3: 11, 4: 13, 5: 15} {
		if i, ok := c.lastIndexOfTerm(term); !ok || i != want {
			t.Errorf("lastIndexOfTerm(%d) = %d, %v; want %d", term, i, ok, want)
		}
	}
	if _, ok := c.lastIndexOfTerm(2); ok {
		t.Error("found term 2, which only the snapshot covers")
	}
}

func TestTruncateAndAppendAfterSnapshot(t *testing.T) {
	t.Parallel()
	c := logCore(t, 10, 3, 3, 4, 4, 5, 5)
	before := c.logBytes
	c.truncateFrom(13) // drops 13..15
	if c.lastIndex() != 12 || len(c.log) != 2 {
		t.Fatalf("after truncateFrom(13): last %d, %d entries", c.lastIndex(), len(c.log))
	}
	if want := before - 3*entrySize(LogEntry{Data: []byte("e13")}); c.logBytes != want {
		t.Fatalf("logBytes %d, want %d", c.logBytes, want)
	}
	c.appendLocal(LogEntry{Index: 13, Term: 6})
	if c.entry(13).Term != 6 || c.lastIndex() != 13 {
		t.Fatal("append after truncate landed at the wrong position")
	}
	st, _ := c.store.Load()
	if len(st.Entries) != 3 || st.Entries[0].Index != 11 || st.Entries[2].Term != 6 {
		t.Fatalf("store disagrees: %+v", st.Entries)
	}
	mustPanic(t, "truncate at snapIndex", func() { c.truncateFrom(10) })
}

// Fig13/InstallSnapshot.6–7 on the in-memory log.
func TestEntriesAfterSnapshot(t *testing.T) {
	t.Parallel()
	c := logCore(t, 10, 3, 3, 4, 4, 5, 5)
	idx := func(es []LogEntry) []uint64 {
		var out []uint64
		for _, e := range es {
			out = append(out, e.Index)
		}
		return out
	}
	for _, tc := range []struct {
		name        string
		index, term uint64
		want        []uint64
	}{
		{"matching entry in the middle: keep the rest", 12, 4, []uint64{13, 14, 15}},
		{"matching last entry: nothing after", 15, 5, nil},
		{"same index, other term: conflict, discard all", 12, 9, nil},
		{"beyond the log: discard all", 20, 7, nil},
		{"at the current snapshot point: not in the log", 10, 3, nil},
	} {
		if got := idx(c.entriesAfterSnapshot(tc.index, tc.term)); !slices.Equal(got, tc.want) {
			t.Errorf("%s: entriesAfterSnapshot(%d, %d) = %v, want %v", tc.name, tc.index, tc.term, got, tc.want)
		}
	}
	kept := c.entriesAfterSnapshot(12, 4)
	kept[0].Term = 99
	if c.entry(13).Term == 99 {
		t.Fatal("entriesAfterSnapshot aliases the old log; its memory could not be freed")
	}
}

func TestResetLogMovesTheOffset(t *testing.T) {
	t.Parallel()
	c := logCore(t, 10, 3, 3, 4, 4, 5, 5)
	c.resetLog(13, 4, c.entriesAfterSnapshot(13, 4))
	if c.snapIndex != 13 || c.firstIndex() != 14 || c.lastIndex() != 15 || c.pos(14) != 0 || c.termAt(13) != 4 {
		t.Fatalf("after resetLog(13): snap %d first %d last %d", c.snapIndex, c.firstIndex(), c.lastIndex())
	}
	if want := entrySize(c.log[0]) + entrySize(c.log[1]); c.logBytes != want {
		t.Fatalf("logBytes %d, want %d", c.logBytes, want)
	}
	mustPanic(t, "misaligned suffix", func() { c.resetLog(20, 5, []LogEntry{{Index: 22}}) })
}

// For random snapshot offsets and log lengths, every valid index maps to
// the entry carrying it, and the boundaries just outside panic.
func TestIndexRoundTripRandom(t *testing.T) {
	t.Parallel()
	r := rand.New(rand.NewPCG(1, 2))
	for range 200 {
		snap := r.Uint64N(1000)
		n := r.IntN(50)
		terms := make([]uint64, n)
		for k := range terms {
			terms[k] = 1 + uint64(k/7)
		}
		c := logCore(t, snap, 1, terms...)
		for i := c.firstIndex(); i <= c.lastIndex(); i++ {
			if c.entry(i).Index != i || c.log[c.pos(i)].Index != i {
				t.Fatalf("snap=%d n=%d: index %d maps to entry %d", snap, n, i, c.entry(i).Index)
			}
		}
		if c.lastIndex() != snap+uint64(n) {
			t.Fatalf("lastIndex %d, want %d", c.lastIndex(), snap+uint64(n))
		}
		mustPanic(t, "pos(first-1)", func() { c.pos(c.firstIndex() - 1) })
		mustPanic(t, "pos(last+1)", func() { c.pos(c.lastIndex() + 1) })
	}
}
