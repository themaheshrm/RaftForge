package storage

import (
	"bytes"
	"testing"

	"github.com/themaheshrm/RaftForge/raft"
)

// The configuration saved with a snapshot, and configuration entries,
// survive a reopen.
func TestSnapshotConfigSurvivesReopen(t *testing.T) {
	t.Parallel()
	for _, conf := range [][]byte{nil, []byte("members")} { // nil: the older format
		dir := t.TempDir()
		s, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.SaveSnapshot(raft.Snapshot{LastIncludedIndex: 3, LastIncludedTerm: 2, Data: []byte("state"), Config: conf}); err != nil {
			t.Fatal(err)
		}
		if err := s.AppendLog([]raft.LogEntry{{Index: 4, Term: 2, Type: raft.EntryConfig, Data: []byte("new")}}); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if s, err = Open(dir); err != nil {
			t.Fatal(err)
		}
		st, err := s.Load()
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(st.Snapshot.Config, conf) || len(st.Entries) != 1 || st.Entries[0].Type != raft.EntryConfig {
			t.Fatalf("reopened: config %q, entries %+v", st.Snapshot.Config, st.Entries)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
