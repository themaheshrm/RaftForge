//go:build raftbugs

package raft

import "testing"

// The injected bugs really break the rules they name (go test -tags
// raftbugs). Not parallel: bugs are process-wide, and sequential tests
// finish before any parallel test starts.

func TestBugCommitOldTermCommitsFigure8Entry(t *testing.T) {
	defer ClearBugs()
	if err := InjectBug(BugCommitOldTerm); err != nil {
		t.Fatal(err)
	}
	m := setupFigure8(t)
	s1 := m.cores["s1"]
	s1.advanceCommitIndex()
	if s1.commitIndex != 2 || s1.termAt(2) != 2 {
		t.Fatalf("with the bug, S1 should commit the term-2 entry at index 2; commitIndex = %d", s1.commitIndex)
	}
}

func TestBugForgetVoteLosesVotedFor(t *testing.T) {
	defer ClearBugs()
	if err := InjectBug(BugForgetVote); err != nil {
		t.Fatal(err)
	}
	c := newTestCore(t, "a", three, false)
	if r := c.handleRequestVote(rv(1, "b", 0, 0)); !r.VoteGranted {
		t.Fatal("vote not granted")
	}
	if hs := c.store.HardState(); hs.CurrentTerm != 1 || hs.VotedFor != None {
		t.Fatalf("with the bug, the stored vote should be empty: %+v", hs)
	}
	// After a restart, the same term's second candidate gets a vote too.
	st, _ := c.store.Load()
	restarted := testCore{newCore(c.cfg, st, simEpoch), c.store}
	if r := restarted.handleRequestVote(rv(1, "c", 0, 0)); !r.VoteGranted {
		t.Fatal("restarted node refused a second vote in term 1")
	}
}
