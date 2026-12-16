package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/themaheshrm/RaftForge/raft"
)

// ---- reference model ----

// model is the obvious in-memory implementation of raft.Storage semantics,
// cloneable so a crash test can keep "before" and "after" states.
type model struct {
	hard    raft.HardState
	snap    *raft.Snapshot
	entries []raft.LogEntry
}

func (m model) clone() model {
	c := model{hard: m.hard, entries: raft.CloneEntries(m.entries)}
	if m.snap != nil {
		s := *m.snap
		s.Data = bytes.Clone(m.snap.Data)
		c.snap = &s
	}
	return c
}

func (m model) lastIndex() uint64 {
	if n := len(m.entries); n > 0 {
		return m.entries[n-1].Index
	}
	if m.snap != nil {
		return m.snap.LastIncludedIndex
	}
	return 0
}

func (m model) snapIndex() uint64 {
	if m.snap != nil {
		return m.snap.LastIncludedIndex
	}
	return 0
}

func (m model) termAt(i uint64) (uint64, bool) {
	for _, e := range m.entries {
		if e.Index == i {
			return e.Term, true
		}
	}
	return 0, false
}

// op is one Storage call, applicable to both the model and a real store.
type op struct {
	name string
	do   func(raft.Storage) error
	on   func(*model)
}

func opState(term uint64, vote raft.NodeID) op {
	return op{
		name: fmt.Sprintf("SaveState(%d,%q)", term, vote),
		do:   func(s raft.Storage) error { return s.SaveState(term, vote) },
		on:   func(m *model) { m.hard = raft.HardState{CurrentTerm: term, VotedFor: vote} },
	}
}

func opAppend(es []raft.LogEntry) op {
	return op{
		name: fmt.Sprintf("AppendLog(%d..%d)", es[0].Index, es[len(es)-1].Index),
		do:   func(s raft.Storage) error { return s.AppendLog(es) },
		on:   func(m *model) { m.entries = append(m.entries, raft.CloneEntries(es)...) },
	}
}

func opTruncate(from uint64) op {
	return op{
		name: fmt.Sprintf("TruncateLog(%d)", from),
		do:   func(s raft.Storage) error { return s.TruncateLog(from) },
		on: func(m *model) {
			m.entries = slices.DeleteFunc(m.entries, func(e raft.LogEntry) bool { return e.Index >= from })
		},
	}
}

func opSnapshot(snap raft.Snapshot) op {
	return op{
		name: fmt.Sprintf("SaveSnapshot(%d@%d)", snap.LastIncludedIndex, snap.LastIncludedTerm),
		do:   func(s raft.Storage) error { return s.SaveSnapshot(snap) },
		on: func(m *model) {
			s := snap
			s.Data = bytes.Clone(snap.Data)
			m.entries = raft.CloneEntries(keepAfter(m.entries, snap))
			m.snap = &s
		},
	}
}

// randomOp picks a valid next call given the model's state.
func randomOp(r *rand.Rand, m model) op {
	last := m.lastIndex()
	term := m.hard.CurrentTerm
	switch k := r.IntN(100); {
	case k < 15:
		votes := []raft.NodeID{raft.None, "a", "b", "c"}
		return opState(term+uint64(r.IntN(2)), votes[r.IntN(len(votes))])
	case k < 70:
		n := 1 + r.IntN(8)
		es := make([]raft.LogEntry, n)
		for i := range es {
			data := make([]byte, r.IntN(200))
			for j := range data {
				data[j] = byte(r.Uint32())
			}
			es[i] = raft.LogEntry{Index: last + 1 + uint64(i), Term: max(term, 1), Type: raft.EntryType(r.IntN(2)), Data: data}
		}
		return opAppend(es)
	case k < 85 && last > m.snapIndex():
		return opTruncate(m.snapIndex() + 1 + r.Uint64N(last-m.snapIndex()))
	case k < 95 && last > m.snapIndex():
		// Compaction: snapshot a prefix of our own log (matching term).
		i := m.snapIndex() + 1 + r.Uint64N(last-m.snapIndex())
		t, _ := m.termAt(i)
		return opSnapshot(raft.Snapshot{LastIncludedIndex: i, LastIncludedTerm: t, Data: fmt.Appendf(nil, "state@%d", i)})
	case k < 95:
		return opState(term+1, raft.None)
	default:
		// InstallSnapshot from a leader: beyond our log, or conflicting.
		i := last + uint64(r.IntN(5))
		return opSnapshot(raft.Snapshot{LastIncludedIndex: max(i, 1), LastIncludedTerm: term + 2, Data: []byte("leader-state")})
	}
}

// ---- helpers ----

func openT(t *testing.T, dir string, fl *faults) *Store {
	t.Helper()
	s, err := open(dir, fl)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func stateOf(m model) raft.PersistentState {
	return raft.PersistentState{HardState: m.hard, Snapshot: m.snap, Entries: m.entries}
}

func equalState(a, b raft.PersistentState) bool {
	norm := func(es []raft.LogEntry) []raft.LogEntry {
		out := make([]raft.LogEntry, len(es))
		for i, e := range es {
			if len(e.Data) == 0 {
				e.Data = nil
			}
			out[i] = e
		}
		return out
	}
	normSnap := func(s *raft.Snapshot) *raft.Snapshot {
		if s == nil {
			return nil
		}
		c := *s
		if len(c.Data) == 0 {
			c.Data = nil
		}
		return &c
	}
	return a.HardState == b.HardState &&
		reflect.DeepEqual(normSnap(a.Snapshot), normSnap(b.Snapshot)) &&
		reflect.DeepEqual(norm(a.Entries), norm(b.Entries))
}

func describe(st raft.PersistentState) string {
	snap := "none"
	if st.Snapshot != nil {
		snap = fmt.Sprintf("%d@%d", st.Snapshot.LastIncludedIndex, st.Snapshot.LastIncludedTerm)
	}
	idx := make([]string, 0, len(st.Entries))
	for _, e := range st.Entries {
		idx = append(idx, fmt.Sprintf("%d@%d", e.Index, e.Term))
	}
	return fmt.Sprintf("hard=%+v snap=%s entries=%v", st.HardState, snap, idx)
}

func mustLoad(t *testing.T, s raft.Storage) raft.PersistentState {
	t.Helper()
	st, err := s.Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	return st
}

func walBytes(t *testing.T, dir string) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(dir, walName))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// ---- tests ----

func TestFreshStoreIsEmpty(t *testing.T) {
	t.Parallel()
	s := openT(t, t.TempDir(), nil)
	if st := mustLoad(t, s); !equalState(st, raft.PersistentState{}) {
		t.Fatalf("fresh store: %s", describe(st))
	}
}

func TestSurvivesReopen(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := openT(t, dir, nil)
	es := []raft.LogEntry{{Index: 1, Term: 1, Data: []byte("x")}, {Index: 2, Term: 1, Type: raft.EntryNoop}, {Index: 3, Term: 2, Data: []byte("y")}}
	for _, err := range []error{s.SaveState(2, "b"), s.AppendLog(es), s.TruncateLog(3), s.AppendLog([]raft.LogEntry{{Index: 3, Term: 3, Data: []byte("z")}})} {
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	st := mustLoad(t, openT(t, dir, nil))
	want := raft.PersistentState{
		HardState: raft.HardState{CurrentTerm: 2, VotedFor: "b"},
		Entries:   []raft.LogEntry{es[0], es[1], {Index: 3, Term: 3, Data: []byte("z")}},
	}
	if !equalState(st, want) {
		t.Fatalf("after reopen: %s\nwant %s", describe(st), describe(want))
	}
}

func TestAppendLogRejectsGapsLikeMemoryStorage(t *testing.T) {
	t.Parallel()
	s := openT(t, t.TempDir(), nil)
	if err := s.AppendLog([]raft.LogEntry{{Index: 2, Term: 1}}); err == nil {
		t.Fatal("AppendLog accepted index 2 into an empty log")
	}
	if err := s.AppendLog([]raft.LogEntry{{Index: 1, Term: 1}, {Index: 3, Term: 1}}); err == nil {
		t.Fatal("AppendLog accepted non-contiguous entries")
	}
}

// TestMatchesMemoryStorage drives random calls into the WAL store and the
// reference raft.MemoryStorage side by side; Load must agree after every
// call and across reopens.
func TestMatchesMemoryStorage(t *testing.T) {
	t.Parallel()
	for seed := range uint64(3) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 1))
			dir := t.TempDir()
			fast := &faults{skipSync: true}
			s := openT(t, dir, fast)
			mem := raft.NewMemoryStorage()
			var m model
			for i := range 200 {
				o := randomOp(r, m)
				if err := o.do(s); err != nil {
					t.Fatalf("op %d %s: %v", i, o.name, err)
				}
				if err := o.do(mem); err != nil {
					t.Fatalf("op %d %s on MemoryStorage: %v", i, o.name, err)
				}
				o.on(&m)
				got, want := mustLoad(t, s), mustLoad(t, mem)
				if !equalState(got, want) || !equalState(want, stateOf(m)) {
					t.Fatalf("op %d %s:\n wal   %s\n mem   %s\n model %s", i, o.name, describe(got), describe(want), describe(stateOf(m)))
				}
				if r.IntN(25) == 0 {
					if err := s.Close(); err != nil {
						t.Fatal(err)
					}
					s = openT(t, dir, fast)
					if got := mustLoad(t, s); !equalState(got, want) {
						t.Fatalf("after reopen at op %d: %s, want %s", i, describe(got), describe(want))
					}
				}
			}
		})
	}
}

// TestTornTailWriteIsRecovered simulates power loss during the final
// write in every way a disk can leave it: cut at every byte of the frame,
// cut and zero-filled (the file size reached disk, the data did not), and
// with garbage appended. Recovery must return the state before the torn
// write, physically drop the torn bytes, and keep working.
func TestTornTailWriteIsRecovered(t *testing.T) {
	t.Parallel()
	es := []raft.LogEntry{{Index: 1, Term: 1, Data: []byte("acked-1")}, {Index: 2, Term: 1, Data: []byte("acked-2")}}
	torn := []raft.LogEntry{{Index: 3, Term: 2, Data: bytes.Repeat([]byte("T"), 40)}}
	frameLen := len(appendFrame(nil, encodeEntries(torn)))

	type variant struct {
		name string
		tear func(frame []byte) []byte
	}
	var variants []variant
	for cut := range frameLen { // cut == frameLen would be a complete write
		variants = append(variants,
			variant{fmt.Sprint("cut=", cut), func(f []byte) []byte { return f[:cut] }},
			variant{fmt.Sprint("zeros-after=", cut), func(f []byte) []byte { return append(slices.Clone(f[:cut]), make([]byte, len(f)-cut)...) }},
		)
	}
	variants = append(variants,
		variant{"flipped-payload-byte", func(f []byte) []byte { g := slices.Clone(f); g[len(g)-1] ^= 0x40; return g }},
		variant{"flipped-length", func(f []byte) []byte { g := slices.Clone(f); g[0] ^= 0x01; return g }},
	)

	for _, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			arm := false
			s := openT(t, dir, &faults{tear: func(f []byte) ([]byte, bool) {
				if !arm {
					return nil, false
				}
				return v.tear(f), true
			}})
			if err := s.SaveState(2, "a"); err != nil {
				t.Fatal(err)
			}
			if err := s.AppendLog(es); err != nil {
				t.Fatal(err)
			}
			want := mustLoad(t, s)
			goodSize := len(walBytes(t, dir))

			arm = true
			if err := s.AppendLog(torn); !errors.Is(err, errCrashed) {
				t.Fatalf("torn AppendLog returned %v, want the simulated crash", err)
			}
			if err := s.SaveState(3, "b"); err == nil {
				t.Fatal("store kept accepting writes after a crash")
			}

			s2 := openT(t, dir, nil)
			if got := mustLoad(t, s2); !equalState(got, want) {
				t.Fatalf("recovered %s\nwant      %s", describe(got), describe(want))
			}
			if n := len(walBytes(t, dir)); n != goodSize {
				t.Fatalf("WAL is %d bytes after recovery, want torn tail truncated to %d", n, goodSize)
			}
			// The store must be usable: a new entry 3 lands after the cut.
			again := []raft.LogEntry{{Index: 3, Term: 3, Data: []byte("after-recovery")}}
			if err := s2.AppendLog(again); err != nil {
				t.Fatal(err)
			}
			if err := s2.Close(); err != nil {
				t.Fatal(err)
			}
			want.Entries = append(want.Entries, again...)
			if got := mustLoad(t, openT(t, dir, nil)); !equalState(got, want) {
				t.Fatalf("after append+reopen %s\nwant %s", describe(got), describe(want))
			}
		})
	}
}

// Damage to a frame that is followed by intact frames cannot be a torn
// write (that frame was fsynced before the later ones were written), so it
// must be reported, not silently cut away with everything after it.
func TestMidLogCorruptionIsReported(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := openT(t, dir, nil)
	for i := range uint64(5) {
		if err := s.AppendLog([]raft.LogEntry{{Index: i + 1, Term: 1, Data: []byte("acknowledged")}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	b := walBytes(t, dir)
	b[frameHeaderSize+3] ^= 0xff // inside the first frame's payload
	if err := os.WriteFile(filepath.Join(dir, walName), b, 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open = %v, want ErrCorrupt", err)
	}
}

func TestCorruptSnapshotIsReported(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s := openT(t, dir, nil)
	if err := s.SaveSnapshot(raft.Snapshot{LastIncludedIndex: 5, LastIncludedTerm: 2, Data: []byte("state")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, snapName)
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b[:len(b)-1], 0o640); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("Open = %v, want ErrCorrupt", err)
	}
}

// A failed fsync must fail the store for good: after it, the kernel may
// have dropped the dirty pages and a retried fsync can report success
// without them ever reaching disk.
func TestFailedFsyncIsSticky(t *testing.T) {
	t.Parallel()
	fail := true
	s := openT(t, t.TempDir(), &faults{syncErr: func() error {
		if fail {
			fail = false
			return errors.New("EIO")
		}
		return nil
	}})
	if err := s.SaveState(1, "a"); err == nil {
		t.Fatal("SaveState succeeded although fsync failed")
	}
	if err := s.SaveState(1, "a"); err == nil {
		t.Fatal("store accepted a write after a failed fsync")
	}
}

// TestSnapshotCrashPoints crashes SaveSnapshot at each step of its
// write-then-rename sequence. Each recovery must yield the complete state
// before or after the snapshot, never a mix that lost entries.
func TestSnapshotCrashPoints(t *testing.T) {
	t.Parallel()
	for _, point := range []string{"snapshot-tmp-written", "snapshot-renamed", "wal-tmp-written"} {
		t.Run(point, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			s := openT(t, dir, &faults{crashAt: func(p string) bool { return p == point }})
			var m model
			ops := []op{opState(3, "c")}
			for i := uint64(1); i <= 6; i++ {
				ops = append(ops, opAppend([]raft.LogEntry{{Index: i, Term: 1 + i/4, Data: fmt.Appendf(nil, "e%d", i)}}))
			}
			for _, o := range ops {
				if err := o.do(s); err != nil {
					t.Fatal(err)
				}
				o.on(&m)
			}
			before := m.clone()
			snap := opSnapshot(raft.Snapshot{LastIncludedIndex: 4, LastIncludedTerm: 2, Data: []byte("sm@4")})
			after := m.clone()
			snap.on(&after)

			if err := snap.do(s); !errors.Is(err, errCrashed) {
				t.Fatalf("SaveSnapshot = %v, want simulated crash", err)
			}
			got := mustLoad(t, openT(t, dir, nil))
			if !equalState(got, stateOf(before)) && !equalState(got, stateOf(after)) {
				t.Fatalf("recovered %s\nwant before %s\n  or after %s", describe(got), describe(stateOf(before)), describe(stateOf(after)))
			}
		})
	}
}

// TestRandomCrashesNeverLoseAcknowledgedWrites is the durability property
// itself: run random calls, and at random points kill the store mid-call
// (torn write of any shape, failed fsync, or a crash inside SaveSnapshot).
// After every recovery the state must be exactly what the last
// acknowledged call left, or that plus the interrupted call if its frame
// happened to land in full. Nothing acknowledged may ever be missing.
func TestRandomCrashesNeverLoseAcknowledgedWrites(t *testing.T) {
	t.Parallel()
	for seed := range uint64(6) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			t.Parallel()
			r := rand.New(rand.NewPCG(seed, 2))
			dir := t.TempDir()
			var m model
			crashes := 0
			for crashes < 25 {
				countdown := 1 + r.IntN(20) // crash on this many-th write or step
				fl := &faults{skipSync: true}
				hit := func() bool { countdown--; return countdown == 0 }
				fl.tear = func(f []byte) ([]byte, bool) {
					if !hit() {
						return nil, false
					}
					switch r.IntN(4) {
					case 0:
						return f, true // landed in full, but the call never returned
					case 1:
						return append(slices.Clone(f[:r.IntN(len(f))]), make([]byte, r.IntN(64))...), true
					default:
						return f[:r.IntN(len(f))], true
					}
				}
				fl.crashAt = func(string) bool { return hit() }
				s, err := open(dir, fl)
				if errors.Is(err, errCrashed) {
					crashes++ // crashed during recovery itself; recover again
					continue
				}
				if err != nil {
					t.Fatalf("open after crash %d: %v", crashes, err)
				}
				if got := mustLoad(t, s); !equalState(got, stateOf(m)) {
					t.Fatalf("after crash %d recovered %s\nwant %s", crashes, describe(got), describe(stateOf(m)))
				}
				for {
					o := randomOp(r, m)
					next := m.clone()
					o.on(&next)
					if err := o.do(s); err != nil {
						if !errors.Is(err, errCrashed) {
							t.Fatalf("%s: %v", o.name, err)
						}
						crashes++
						got, err := load(dir)
						if err != nil {
							t.Fatalf("load after crash in %s: %v", o.name, err)
						}
						switch {
						case equalState(got, stateOf(m)):
						case equalState(got, stateOf(next)):
							m = next // the interrupted call's frame landed whole
						default:
							t.Fatalf("crash in %s lost acknowledged state:\n got    %s\n before %s\n after  %s",
								o.name, describe(got), describe(stateOf(m)), describe(stateOf(next)))
						}
						break
					}
					m = next
				}
				_ = s.Close()
			}
		})
	}
}
