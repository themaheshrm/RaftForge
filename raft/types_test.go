package raft

import (
	"reflect"
	"testing"
)

func TestCloneIsDeep(t *testing.T) {
	t.Parallel()
	ae := &AppendEntriesArgs{
		Term: 3, LeaderID: "a", PrevLogIndex: 4, PrevLogTerm: 2, LeaderCommit: 4,
		Entries: []LogEntry{{Index: 5, Term: 3, Data: []byte("x")}, {Index: 6, Term: 3, Type: EntryNoop}},
	}
	c := ae.Clone()
	if !reflect.DeepEqual(ae, c) {
		t.Fatalf("clone differs: %+v vs %+v", ae, c)
	}
	c.Entries[0].Data[0] = 'y'
	c.Entries[1].Term = 99
	if ae.Entries[0].Data[0] != 'x' || ae.Entries[1].Term != 3 {
		t.Fatal("mutating clone changed original")
	}

	is := &InstallSnapshotArgs{Term: 1, Data: []byte("snap")}
	ic := is.Clone()
	ic.Data[0] = 'S'
	if string(is.Data) != "snap" {
		t.Fatal("InstallSnapshotArgs clone shares Data")
	}
}

func TestCloneNilSafe(t *testing.T) {
	t.Parallel()
	if (*RequestVoteArgs)(nil).Clone() != nil ||
		(*RequestVoteReply)(nil).Clone() != nil ||
		(*AppendEntriesArgs)(nil).Clone() != nil ||
		(*AppendEntriesReply)(nil).Clone() != nil ||
		(*InstallSnapshotArgs)(nil).Clone() != nil ||
		(*InstallSnapshotReply)(nil).Clone() != nil {
		t.Fatal("Clone of nil returned non-nil")
	}
	if CloneEntries(nil) != nil {
		t.Fatal("CloneEntries(nil) != nil")
	}
	// Heartbeats have empty-but-non-nil entries in some code paths; keep it.
	if got := CloneEntries([]LogEntry{}); got == nil || len(got) != 0 {
		t.Fatalf("CloneEntries(empty) = %#v", got)
	}
	if (LogEntry{}).Clone().Data != nil {
		t.Fatal("nil Data became non-nil")
	}
}
