package raft

import (
	"errors"
	"math/rand/v2"
	"testing"
	"time"
)

// Rule-by-rule unit tests for the core. Each test names the Figure 2 (or
// thesis §9.6) rule it pins down.

type testCore struct {
	*core
	store *MemoryStorage
}

func newTestCore(t *testing.T, id NodeID, peers []NodeID, preVote bool, log ...LogEntry) testCore {
	t.Helper()
	emin, emax, hb := DefaultTimeouts()
	store := NewMemoryStorage()
	if err := store.AppendLog(log); err != nil {
		t.Fatal(err)
	}
	cfg := &Config{
		ID: id, Peers: peers,
		ElectionTimeoutMin: emin, ElectionTimeoutMax: emax, HeartbeatInterval: hb,
		PreVote: preVote, Clock: NewFakeClock(simEpoch), Rand: rand.New(rand.NewPCG(1, 1)),
		Storage: store, Transport: stubTransport{},
	}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	*cfg = cfg.withDefaults()
	st, _ := store.Load()
	return testCore{newCore(cfg, st, simEpoch), store}
}

var three = []NodeID{"a", "b", "c"}
var five = []NodeID{"a", "b", "c", "d", "e"}

// fireElection moves time to the election deadline and ticks.
func (c testCore) fireElection() {
	c.now = c.electionDeadline
	c.tick()
}

func (c testCore) outbox() []message { return c.takeOutbox() }

func rv(term uint64, cand NodeID, lastIdx, lastTerm uint64) *RequestVoteArgs {
	return &RequestVoteArgs{Term: term, CandidateID: cand, LastLogIndex: lastIdx, LastLogTerm: lastTerm}
}

func TestFollowerStartsElectionOnTimeout(t *testing.T) {
	// Fig2/Followers.2 + Fig2/Candidates.1
	t.Parallel()
	c := newTestCore(t, "a", three, false)
	c.now = c.electionDeadline.Add(-time.Nanosecond)
	c.tick()
	if c.role != Follower {
		t.Fatal("election started before the timeout elapsed")
	}
	c.fireElection()
	if c.role != Candidate || c.currentTerm != 1 || c.votedFor != "a" {
		t.Fatalf("after timeout: role=%v term=%d votedFor=%q", c.role, c.currentTerm, c.votedFor)
	}
	// Persisted BEFORE the RequestVotes leave (they are still in the outbox).
	if hs := c.store.HardState(); hs.CurrentTerm != 1 || hs.VotedFor != "a" {
		t.Fatalf("not persisted before sending: %+v", hs)
	}
	out := c.outbox()
	if len(out) != 2 {
		t.Fatalf("sent %d RequestVotes, want 2", len(out))
	}
	for _, m := range out {
		if m.rv == nil || m.rv.Term != 1 || m.rv.CandidateID != "a" || m.rv.PreVote {
			t.Fatalf("bad RequestVote %+v", m.rv)
		}
	}
	// Fig2/Candidates.4: timeout again => new election, next term.
	c.fireElection()
	if c.role != Candidate || c.currentTerm != 2 {
		t.Fatalf("re-election: role=%v term=%d", c.role, c.currentTerm)
	}
}

func TestElectionTimeoutIsRandomizedPerReset(t *testing.T) {
	// §5.2: a fresh random timeout on every reset.
	t.Parallel()
	c := newTestCore(t, "a", three, false)
	seen := map[time.Duration]bool{}
	for range 50 {
		c.resetElectionTimer()
		d := c.electionDeadline.Sub(c.now)
		if d < c.cfg.ElectionTimeoutMin || d >= c.cfg.ElectionTimeoutMax {
			t.Fatalf("timeout %v out of range", d)
		}
		seen[d] = true
	}
	if len(seen) < 40 {
		t.Fatalf("only %d distinct timeouts in 50 resets", len(seen))
	}
}

func TestRequestVoteRejectsStaleTerm(t *testing.T) {
	// Fig2/RequestVote.1
	t.Parallel()
	c := newTestCore(t, "a", three, false)
	c.currentTerm = 5
	r := c.handleRequestVote(rv(4, "b", 0, 0))
	if r.VoteGranted || r.Term != 5 {
		t.Fatalf("stale RequestVote: %+v", r)
	}
	if c.votedFor != None {
		t.Fatal("voted for a stale candidate")
	}
}

func TestAtMostOneVotePerTerm(t *testing.T) {
	// Fig2/RequestVote.2: "votedFor is null or candidateId"
	t.Parallel()
	c := newTestCore(t, "a", three, false)
	if r := c.handleRequestVote(rv(1, "b", 0, 0)); !r.VoteGranted {
		t.Fatal("first vote not granted")
	}
	if hs := c.store.HardState(); hs.VotedFor != "b" || hs.CurrentTerm != 1 {
		t.Fatalf("vote not persisted before reply: %+v", hs)
	}
	if r := c.handleRequestVote(rv(1, "c", 0, 0)); r.VoteGranted {
		t.Fatal("second vote in the same term granted to a different candidate")
	}
	// A retried request from the same candidate is granted again (idempotent).
	if r := c.handleRequestVote(rv(1, "b", 0, 0)); !r.VoteGranted {
		t.Fatal("retry from the same candidate rejected")
	}
	// A new term clears the vote.
	if r := c.handleRequestVote(rv(2, "c", 0, 0)); !r.VoteGranted || c.votedFor != "c" {
		t.Fatalf("vote in new term: %+v votedFor=%q", r, c.votedFor)
	}
}

func TestVoteSurvivesRestart(t *testing.T) {
	// Fig2 persistent state: a restarted node must remember its vote, or it
	// could vote twice in one term and elect two leaders.
	t.Parallel()
	c := newTestCore(t, "a", three, false)
	c.handleRequestVote(rv(3, "b", 0, 0))
	st, _ := c.store.Load()
	restarted := newCore(c.cfg, st, c.now)
	if r := restarted.handleRequestVote(rv(3, "c", 0, 0)); r.VoteGranted {
		t.Fatal("restarted node voted twice in term 3")
	}
}

func TestRequestVoteLogUpToDate(t *testing.T) {
	// Fig2/RequestVote.2 + §5.4.1. Receiver's log ends at (index 3, term 2).
	t.Parallel()
	log := []LogEntry{{Index: 1, Term: 1}, {Index: 2, Term: 2}, {Index: 3, Term: 2}}
	cases := []struct {
		lastIdx, lastTerm uint64
		grant             bool
	}{
		{3, 2, true},  // identical
		{4, 2, true},  // same term, longer
		{2, 2, false}, // same term, shorter
		{1, 3, true},  // later term wins even if shorter
		{9, 1, false}, // earlier term loses even if longer
		{0, 0, false}, // empty log
	}
	for _, tc := range cases {
		c := newTestCore(t, "a", three, false, log...)
		r := c.handleRequestVote(rv(5, "b", tc.lastIdx, tc.lastTerm))
		if r.VoteGranted != tc.grant {
			t.Errorf("candidate log (%d,%d): granted=%v, want %v", tc.lastIdx, tc.lastTerm, r.VoteGranted, tc.grant)
		}
		// The higher term is adopted either way (Fig2/AllServers.2).
		if c.currentTerm != 5 {
			t.Errorf("term not adopted: %d", c.currentTerm)
		}
	}
}

func TestGrantingVoteResetsTimerButRejectingDoesNot(t *testing.T) {
	// Fig2/Followers.2
	t.Parallel()
	c := newTestCore(t, "a", three, false)
	c.now = c.now.Add(100 * time.Millisecond)
	c.handleRequestVote(rv(1, "b", 0, 0))
	if c.electionDeadline.Sub(c.now) < c.cfg.ElectionTimeoutMin {
		t.Fatal("granting a vote did not reset the election timer")
	}
	afterGrant := c.electionDeadline
	c.now = c.now.Add(10 * time.Millisecond)
	c.handleRequestVote(rv(1, "c", 0, 0)) // rejected: already voted
	if !c.electionDeadline.Equal(afterGrant) {
		t.Fatal("rejecting a vote reset the election timer")
	}
}

func TestCandidateBecomesLeaderWithMajority(t *testing.T) {
	// Fig2/Candidates.2 + Fig2/Leaders.1
	t.Parallel()
	c := newTestCore(t, "a", five, false)
	c.fireElection()
	req := c.outbox()[0].rv
	c.handleRequestVoteReply("b", req, &RequestVoteReply{Term: 1, VoteGranted: true})
	if c.role != Candidate {
		t.Fatal("leader with 2/5 votes")
	}
	c.handleRequestVoteReply("b", req, &RequestVoteReply{Term: 1, VoteGranted: true}) // duplicate
	if c.role != Candidate {
		t.Fatal("duplicate reply counted twice")
	}
	c.handleRequestVoteReply("c", req, &RequestVoteReply{Term: 1, VoteGranted: false})
	c.handleRequestVoteReply("d", req, &RequestVoteReply{Term: 1, VoteGranted: true})
	if c.role != Leader || c.leader != "a" {
		t.Fatalf("3/5 votes: role=%v", c.role)
	}
	hb := c.outbox()
	if len(hb) != 4 {
		t.Fatalf("leader sent %d initial AppendEntries, want 4", len(hb))
	}
	// The initial AppendEntries carries the leader's start-of-term no-op (§8).
	for _, m := range hb {
		if m.ae == nil || m.ae.Term != 1 || m.ae.LeaderID != "a" || m.ae.PrevLogIndex != 0 ||
			len(m.ae.Entries) != 1 || m.ae.Entries[0].Type != EntryNoop || m.ae.Entries[0].Term != 1 {
			t.Fatalf("bad initial AppendEntries %+v", m.ae)
		}
	}
	// Fig2/Leaders.1: repeat during idle periods.
	c.now = c.heartbeatDeadline
	c.tick()
	if len(c.outbox()) != 4 {
		t.Fatal("no periodic heartbeat")
	}
}

func TestStaleVoteRepliesIgnored(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "a", three, false)
	c.fireElection() // term 1
	old := c.outbox()[0].rv
	c.fireElection() // term 2
	c.handleRequestVoteReply("b", old, &RequestVoteReply{Term: 1, VoteGranted: true})
	if c.role == Leader {
		t.Fatal("a vote from term 1 elected a term-2 candidate")
	}
}

func TestHigherTermStepsDownLeader(t *testing.T) {
	// Fig2/AllServers.2, via every path: RV request, RV reply, AE request, AE reply.
	t.Parallel()
	mkLeader := func() testCore {
		c := newTestCore(t, "a", three, false)
		c.fireElection()
		c.handleRequestVoteReply("b", c.outbox()[0].rv, &RequestVoteReply{Term: 1, VoteGranted: true})
		if c.role != Leader {
			t.Fatal("setup: not leader")
		}
		c.outbox()
		return c
	}
	paths := map[string]func(c testCore){
		"RequestVote":        func(c testCore) { c.handleRequestVote(rv(7, "b", 0, 0)) },
		"RequestVoteReply":   func(c testCore) { c.handleRequestVoteReply("b", rv(1, "a", 0, 0), &RequestVoteReply{Term: 7}) },
		"AppendEntries":      func(c testCore) { c.handleAppendEntries(&AppendEntriesArgs{Term: 7, LeaderID: "b"}) },
		"AppendEntriesReply": func(c testCore) { c.handleAppendEntriesReply("b", nil, &AppendEntriesReply{Term: 7}) },
		"InstallSnapshot":    func(c testCore) { c.handleInstallSnapshot(&InstallSnapshotArgs{Term: 7, LeaderID: "b"}) },
	}
	for name, f := range paths {
		c := mkLeader()
		f(c)
		if c.role != Follower || c.currentTerm != 7 {
			t.Errorf("%s: role=%v term=%d, want Follower@7", name, c.role, c.currentTerm)
		}
		if hs := c.store.HardState(); hs.CurrentTerm != 7 {
			t.Errorf("%s: new term not persisted: %+v", name, hs)
		}
		// A deposed leader must arm an election timer again.
		if !c.electionDeadline.After(c.now) {
			t.Errorf("%s: no election timer after stepping down", name)
		}
	}
}

func TestAppendEntriesHeartbeat(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "a", three, false)
	c.currentTerm = 3

	// Fig2/AppendEntries.1: stale leader rejected, timer untouched.
	c.now = c.now.Add(50 * time.Millisecond)
	before := c.electionDeadline
	r := c.handleAppendEntries(&AppendEntriesArgs{Term: 2, LeaderID: "b"})
	if r.Success || r.Term != 3 || c.leader != None || !c.electionDeadline.Equal(before) {
		t.Fatalf("stale AE: reply=%+v leader=%q", r, c.leader)
	}

	// Current leader: accepted, leader learned, timer reset (Fig2/Followers.2).
	r = c.handleAppendEntries(&AppendEntriesArgs{Term: 3, LeaderID: "b"})
	if !r.Success || c.leader != "b" || !c.lastLeaderContact.Equal(c.now) {
		t.Fatalf("heartbeat: reply=%+v leader=%q", r, c.leader)
	}
	if c.electionDeadline.Sub(c.now) < c.cfg.ElectionTimeoutMin {
		t.Fatal("heartbeat did not reset election timer")
	}
}

func TestCandidateStepsDownOnAppendEntriesFromSameTerm(t *testing.T) {
	// Fig2/Candidates.3
	t.Parallel()
	c := newTestCore(t, "a", three, false)
	c.fireElection() // candidate @1
	r := c.handleAppendEntries(&AppendEntriesArgs{Term: 1, LeaderID: "b"})
	if !r.Success || c.role != Follower || c.leader != "b" || c.currentTerm != 1 {
		t.Fatalf("role=%v leader=%q term=%d", c.role, c.leader, c.currentTerm)
	}
	if c.votedFor != "a" {
		t.Fatal("stepping down in the same term must keep votedFor")
	}
}

func TestLeaderPanicsOnSameTermAppendEntries(t *testing.T) {
	// Election Safety: two leaders in one term is a bug, not a condition.
	t.Parallel()
	c := newTestCore(t, "a", []NodeID{"a"}, false)
	c.fireElection() // single node => leader immediately
	if c.role != Leader {
		t.Fatal("single-node cluster did not elect itself")
	}
	defer func() {
		if recover() == nil {
			t.Fatal("no panic")
		}
	}()
	c.handleAppendEntries(&AppendEntriesArgs{Term: c.currentTerm, LeaderID: "z"})
}

func TestStorageFailureIsFatal(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "a", three, false)
	c.store.FailWith(errors.New("disk on fire"))
	defer func() {
		r := recover()
		if _, ok := r.(fatalError); !ok {
			t.Fatalf("recovered %v, want fatalError", r)
		}
		if len(c.out) != 0 {
			t.Fatal("messages queued despite failed persist")
		}
	}()
	c.fireElection()
}

// ---- PreVote (thesis §9.6) ----

func TestPreVoteDoesNotChangeTerm(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "a", three, true)
	c.currentTerm = 4
	saves := c.store.SaveCount()
	c.fireElection()
	if c.role != PreCandidate || c.currentTerm != 4 || c.votedFor != None {
		t.Fatalf("role=%v term=%d votedFor=%q", c.role, c.currentTerm, c.votedFor)
	}
	if c.store.SaveCount() != saves {
		t.Fatal("pre-vote wrote persistent state")
	}
	for _, m := range c.outbox() {
		if !m.rv.PreVote || m.rv.Term != 5 {
			t.Fatalf("pre-vote request %+v, want PreVote at term 5", m.rv)
		}
	}
	// Repeated timeouts in isolation: the term never moves.
	for range 20 {
		c.fireElection()
	}
	if c.currentTerm != 4 {
		t.Fatalf("isolated pre-candidate inflated its term to %d", c.currentTerm)
	}
}

func TestPreVoteReceiverChangesNothing(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "b", three, true)
	c.currentTerm = 4
	saves, deadline := c.store.SaveCount(), c.electionDeadline
	r := c.handleRequestVote(&RequestVoteArgs{Term: 5, CandidateID: "a", PreVote: true})
	if !r.VoteGranted || r.Term != 4 {
		t.Fatalf("pre-vote reply %+v", r)
	}
	if c.currentTerm != 4 || c.votedFor != None || c.store.SaveCount() != saves || !c.electionDeadline.Equal(deadline) {
		t.Fatal("pre-vote changed receiver state (exempt from Fig2/AllServers.2)")
	}
	// Granting a pre-vote does not consume the real vote.
	if r := c.handleRequestVote(rv(5, "c", 0, 0)); !r.VoteGranted {
		t.Fatal("real vote refused after a pre-vote")
	}
}

func TestPreVoteRejectedWhileLeaderAlive(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "b", three, true)
	c.currentTerm = 4
	c.handleAppendEntries(&AppendEntriesArgs{Term: 4, LeaderID: "c"})
	pre := &RequestVoteArgs{Term: 5, CandidateID: "a", PreVote: true}

	c.now = c.now.Add(c.cfg.ElectionTimeoutMin - time.Millisecond)
	if c.handleRequestVote(pre).VoteGranted {
		t.Fatal("pre-vote granted while hearing from a leader")
	}
	c.now = c.now.Add(time.Millisecond) // lease expired
	if !c.handleRequestVote(pre).VoteGranted {
		t.Fatal("pre-vote refused after the leader went quiet")
	}
}

func TestPreVoteRejectedByLeaderAndForStaleOrBehindLogs(t *testing.T) {
	t.Parallel()
	leader := newTestCore(t, "a", []NodeID{"a"}, true)
	leader.fireElection()
	if leader.handleRequestVote(&RequestVoteArgs{Term: leader.currentTerm + 1, CandidateID: "x", PreVote: true}).VoteGranted {
		t.Fatal("leader granted a pre-vote")
	}

	c := newTestCore(t, "b", three, true, LogEntry{Index: 1, Term: 3})
	c.currentTerm = 3
	if c.handleRequestVote(&RequestVoteArgs{Term: 3, CandidateID: "a", LastLogIndex: 1, LastLogTerm: 3, PreVote: true}).VoteGranted {
		t.Fatal("pre-vote granted for a term that is not ahead of ours")
	}
	if c.handleRequestVote(&RequestVoteArgs{Term: 4, CandidateID: "a", LastLogIndex: 0, LastLogTerm: 0, PreVote: true}).VoteGranted {
		t.Fatal("pre-vote granted to a candidate with a stale log")
	}
}

func TestPreVoteMajorityStartsRealElection(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "a", five, true)
	c.currentTerm = 2
	c.fireElection()
	req := c.outbox()[0].rv
	c.handleRequestVoteReply("b", req, &RequestVoteReply{Term: 2, VoteGranted: true})
	if c.role != PreCandidate {
		t.Fatal("2/5 pre-votes started an election")
	}
	c.handleRequestVoteReply("c", req, &RequestVoteReply{Term: 2, VoteGranted: true})
	if c.role != Candidate || c.currentTerm != 3 || c.votedFor != "a" {
		t.Fatalf("after pre-vote majority: role=%v term=%d", c.role, c.currentTerm)
	}
	for _, m := range c.outbox() {
		if m.rv.PreVote || m.rv.Term != 3 {
			t.Fatalf("real RequestVote %+v", m.rv)
		}
	}
}

func TestPreVoteRejectionWithHigherTermCatchesUp(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "a", three, true)
	c.currentTerm = 2
	c.fireElection()
	req := c.outbox()[0].rv
	c.handleRequestVoteReply("b", req, &RequestVoteReply{Term: 6})
	if c.role != Follower || c.currentTerm != 6 {
		t.Fatalf("role=%v term=%d, want Follower@6", c.role, c.currentTerm)
	}
}

func TestSingleNodeElectsItself(t *testing.T) {
	t.Parallel()
	for _, pv := range []bool{false, true} {
		c := newTestCore(t, "a", []NodeID{"a"}, pv)
		c.fireElection()
		if c.role != Leader || c.currentTerm != 1 {
			t.Fatalf("preVote=%v: role=%v term=%d", pv, c.role, c.currentTerm)
		}
	}
}
