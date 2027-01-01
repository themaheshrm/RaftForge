package raft

import "testing"

// The observability counters in Status (exported as Prometheus metrics).

func TestStatusCountsElectionsAndLeaderChanges(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "a", three, false)

	// A follower hears from leader b in term 1: one leader change. More
	// heartbeats from the same leader in the same term add nothing.
	for range 3 {
		c.handleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: "b"})
	}
	if s := c.status(); s.LeaderChanges != 1 || s.ElectionsStarted != 0 || s.ElectionsWon != 0 || s.Match != nil {
		t.Fatalf("after b's heartbeats: %+v", s)
	}

	// a times out twice (split vote, then success) and wins term 3.
	c.fireElection()
	c.fireElection()
	c.handleRequestVoteReply("b", rv(3, "a", 0, 0), &RequestVoteReply{Term: 3, VoteGranted: true})
	s := c.status()
	if c.role != Leader || s.ElectionsStarted != 2 || s.ElectionsWon != 1 || s.LeaderChanges != 2 {
		t.Fatalf("after winning: role=%v %+v", c.role, s)
	}
	// The leader reports each follower's matchIndex, as a copy.
	if len(s.Match) != 2 || s.Match["b"] != 0 || s.Match["c"] != 0 {
		t.Fatalf("Match = %v", s.Match)
	}
	s.Match["b"] = 99
	if c.matchIndex["b"] == 99 {
		t.Fatal("Status.Match aliases the leader's matchIndex")
	}

	// Deposed by c's term-4 heartbeat: a new leader, a new change.
	c.handleAppendEntries(&AppendEntriesArgs{Term: 4, LeaderID: "c"})
	if s := c.status(); s.LeaderChanges != 3 || s.Match != nil {
		t.Fatalf("after c leads: %+v", s)
	}
	// A higher term with no leader known yet (a vote request) is not one.
	c.handleRequestVote(rv(5, "b", 0, 0))
	if s := c.status(); s.LeaderChanges != 3 {
		t.Fatalf("a vote request counted as a leader change: %+v", s)
	}
}
