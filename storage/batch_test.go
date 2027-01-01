package storage

import (
	"os"
	"reflect"
	"testing"

	"github.com/themaheshrm/RaftForge/raft"
)

// Appends inside a batch reach the disk as one frame at Sync, or earlier if
// any other write comes first, so recovery's "a frame is durable before the
// next is written" still holds.
func TestBatchedAppendsAreOneFrame(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	s, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	size := func() int64 {
		fi, err := os.Stat(s.path(walName))
		if err != nil {
			t.Fatal(err)
		}
		return fi.Size()
	}
	frames := func() int {
		data, err := os.ReadFile(s.path(walName))
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for len(data) > 0 {
			_, sz, ok := readFrame(data)
			if !ok {
				t.Fatal("bad frame")
			}
			data, n = data[sz:], n+1
		}
		return n
	}
	e := func(i uint64) []raft.LogEntry { return []raft.LogEntry{{Index: i, Term: 1, Data: []byte{byte(i)}}} }
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}

	s.BeginBatch()
	check(s.AppendLog(e(1)))
	check(s.AppendLog(e(2)))
	if size() != 0 {
		t.Fatal("batched entries were written before Sync")
	}
	check(s.Sync())
	if n := frames(); n != 1 {
		t.Fatalf("%d frames after one batch, want 1", n)
	}

	s.BeginBatch()
	check(s.AppendLog(e(3)))
	check(s.SaveState(2, "n1")) // flushes entry 3 first
	check(s.AppendLog(e(4)))
	check(s.TruncateLog(4)) // and entry 4 before truncating it
	check(s.AppendLog(e(4)))
	check(s.Sync())
	if n := frames(); n != 6 {
		t.Fatalf("%d frames, want 6", n)
	}
	check(s.Close())

	s, err = Open(dir)
	check(err)
	defer func() { _ = s.Close() }()
	st, err := s.Load()
	check(err)
	want := []raft.LogEntry{e(1)[0], e(2)[0], e(3)[0], e(4)[0]}
	if !reflect.DeepEqual(st.Entries, want) || st.HardState.CurrentTerm != 2 {
		t.Fatalf("recovered %+v", st)
	}
}
