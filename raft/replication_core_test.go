package raft

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// ---- helpers ----

func entries(terms ...uint64) []LogEntry {
	out := make([]LogEntry, len(terms))
	for i, t := range terms {
		out[i] = LogEntry{Index: uint64(i + 1), Term: t, Data: fmt.Appendf(nil, "e%d@t%d", i+1, t)}
	}
	return out
}

func logTerms(c *core) []uint64 {
	out := make([]uint64, 0, len(c.log))
	for _, e := range c.log {
		out = append(out, e.Term)
	}
	return out
}

func storedTerms(t *testing.T, s *MemoryStorage) []uint64 {
	t.Helper()
	st, err := s.Load()
	if err != nil {
		t.Fatal(err)
	}
	out := make([]uint64, 0, len(st.Entries))
	for _, e := range st.Entries {
		out = append(out, e.Term)
	}
	return out
}

func ae(term, prev, prevTerm, commit uint64, es ...LogEntry) *AppendEntriesArgs {
	return &AppendEntriesArgs{Term: term, LeaderID: "L", PrevLogIndex: prev, PrevLogTerm: prevTerm, Entries: es, LeaderCommit: commit}
}

// makeLeader turns c into the leader of `term` without an election.
func makeLeader(c testCore, term uint64) {
	c.currentTerm = term
	c.votedFor = c.id
	c.persistState()
	c.role = Leader
	c.leader = c.id
	c.nextIndex, c.matchIndex = map[NodeID]uint64{}, map[NodeID]uint64{}
	c.catchUp, c.lastAck = map[NodeID]*catchUp{}, map[NodeID]time.Time{}
	for _, p := range c.peers {
		c.nextIndex[p] = c.lastIndex() + 1
	}
}

// ---- receiver rules (Fig2/AppendEntries) ----

func TestAppendEntriesLogTooShort(t *testing.T) {
	// Fig2/AppendEntries.2, follower log shorter than prevLogIndex.
	t.Parallel()
	c := newTestCore(t, "a", three, false, entries(1, 1)...)
	r := c.handleAppendEntries(ae(2, 5, 2, 0))
	if r.Success || r.ConflictTerm != 0 || r.ConflictIndex != 3 {
		t.Fatalf("reply %+v, want failure with ConflictIndex=3 (our last+1), ConflictTerm=0", r)
	}
}

func TestAppendEntriesConflictHint(t *testing.T) {
	// Fig2/AppendEntries.2 + §5.3 fast backtracking. Follower terms by
	// index: 1 1 2 2 2. The leader's prev (index 4) has term 3.
	t.Parallel()
	c := newTestCore(t, "a", three, false, entries(1, 1, 2, 2, 2)...)
	r := c.handleAppendEntries(ae(3, 4, 3, 0))
	if r.Success || r.ConflictTerm != 2 || r.ConflictIndex != 3 {
		t.Fatalf("reply %+v, want ConflictTerm=2 ConflictIndex=3 (first index of term 2)", r)
	}
	if len(c.log) != 5 {
		t.Fatal("a failed consistency check must not modify the log")
	}
}

func TestAppendEntriesTruncatesOnlyOnConflict(t *testing.T) {
	// Fig2/AppendEntries.3 and .4.
	t.Parallel()
	c := newTestCore(t, "a", three, false, entries(1, 1, 1)...)
	have := entries(1, 1, 1)

	// A delayed AppendEntries carrying a prefix we already have must not
	// cut off the entries after it.
	if r := c.handleAppendEntries(ae(1, 1, 1, 0, have[1])); !r.Success {
		t.Fatal(r)
	}
	if got := logTerms(c.core); !slices.Equal(got, []uint64{1, 1, 1}) {
		t.Fatalf("stale prefix truncated the log: %v", got)
	}

	// A real conflict at index 2 deletes 2..3, then appends.
	if r := c.handleAppendEntries(ae(2, 1, 1, 0, LogEntry{Index: 2, Term: 2, Data: []byte("new")})); !r.Success {
		t.Fatal(r)
	}
	if got := logTerms(c.core); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("after conflict: %v, want [1 2]", got)
	}
	if got := storedTerms(t, c.store); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("storage not updated before reply: %v", got)
	}

	// Appending past the end extends the log.
	c.handleAppendEntries(ae(2, 2, 2, 0, LogEntry{Index: 3, Term: 2}, LogEntry{Index: 4, Term: 2}))
	if got := logTerms(c.core); !slices.Equal(got, []uint64{1, 2, 2, 2}) {
		t.Fatalf("after append: %v", got)
	}
}

func TestAppendEntriesCommitIsMinOfLeaderCommitAndLastNew(t *testing.T) {
	// Fig2/AppendEntries.5. The follower has stale entries 2..3 that this
	// RPC does not vouch for, so they must not be committed.
	t.Parallel()
	c := newTestCore(t, "a", three, false, entries(1, 1, 1)...)
	c.handleAppendEntries(ae(1, 1, 1, 10)) // heartbeat vouching for index 1 only
	if c.commitIndex != 1 {
		t.Fatalf("commitIndex = %d, want min(leaderCommit=10, lastNew=1) = 1", c.commitIndex)
	}
	// A reordered, older AppendEntries never lowers commitIndex.
	c.handleAppendEntries(ae(1, 3, 1, 3))
	c.handleAppendEntries(ae(1, 0, 0, 1))
	if c.commitIndex != 3 {
		t.Fatalf("commitIndex = %d, want 3 (never decreases)", c.commitIndex)
	}
}

func TestFollowerAppliesInOrderAndSkipsNoops(t *testing.T) {
	// Fig2/AllServers.1 + ApplyMsg contract.
	t.Parallel()
	c := newTestCore(t, "a", three, false)
	es := []LogEntry{
		{Index: 1, Term: 1, Type: EntryNoop},
		{Index: 2, Term: 1, Data: []byte("x")},
		{Index: 3, Term: 1, Data: []byte("y")},
	}
	c.handleAppendEntries(ae(1, 0, 0, 2, es...))
	got := c.takeApplies()
	if len(got) != 1 || got[0].Index != 2 || string(got[0].Command) != "x" || got[0].Kind != ApplyCommand {
		t.Fatalf("applies %+v, want only index 2", got)
	}
	c.handleAppendEntries(ae(1, 3, 1, 3))
	if got := c.takeApplies(); len(got) != 1 || got[0].Index != 3 {
		t.Fatalf("applies %+v, want index 3", got)
	}
	if c.lastApplied != 3 {
		t.Fatalf("lastApplied = %d", c.lastApplied)
	}
}

func TestTruncatingCommittedEntryPanics(t *testing.T) {
	// Leader Completeness makes this impossible; if it happens, stop.
	t.Parallel()
	c := newTestCore(t, "a", three, false, entries(1, 1)...)
	c.handleAppendEntries(ae(1, 2, 1, 2))
	defer func() {
		if recover() == nil {
			t.Fatal("truncating a committed entry did not panic")
		}
	}()
	c.handleAppendEntries(ae(2, 1, 1, 2, LogEntry{Index: 2, Term: 2}))
}

// ---- leader rules (Fig2/Leaders) ----

func TestLeaderSendsFromNextIndexAndAdvancesOnSuccess(t *testing.T) {
	// Fig2/Leaders.3
	t.Parallel()
	c := newTestCore(t, "a", three, false, entries(1, 1, 2)...)
	makeLeader(c, 2)
	c.nextIndex["b"] = 2
	c.sendAppend("b")
	m := c.outbox()[0].ae
	if m.PrevLogIndex != 1 || m.PrevLogTerm != 1 || len(m.Entries) != 2 || m.Entries[0].Index != 2 {
		t.Fatalf("AppendEntries %+v, want prev=(1,1) entries 2..3", m)
	}
	c.handleAppendEntriesReply("b", m, &AppendEntriesReply{Term: 2, Success: true})
	if c.matchIndex["b"] != 3 || c.nextIndex["b"] != 4 {
		t.Fatalf("match=%d next=%d, want 3/4", c.matchIndex["b"], c.nextIndex["b"])
	}
	// A reordered older success must not move matchIndex backwards.
	old := ae(2, 1, 1, 0, entries(1, 1, 2)[1])
	c.handleAppendEntriesReply("b", old, &AppendEntriesReply{Term: 2, Success: true})
	if c.matchIndex["b"] != 3 || c.nextIndex["b"] != 4 {
		t.Fatalf("stale success regressed: match=%d next=%d", c.matchIndex["b"], c.nextIndex["b"])
	}
}

func TestLeaderEntriesAreClonedFromLog(t *testing.T) {
	// The message is read by a sender goroutine after the loop moves on;
	// it must not alias the log's backing array.
	t.Parallel()
	c := newTestCore(t, "a", three, false, entries(1, 1)...)
	makeLeader(c, 1)
	c.nextIndex["b"] = 1
	c.sendAppend("b")
	m := c.outbox()[0].ae
	m.Entries[0].Data[0] = 'X'
	m.Entries[0].Term = 99
	if c.log[0].Term != 1 || c.log[0].Data[0] == 'X' {
		t.Fatal("AppendEntries entries alias the leader's log")
	}
}

func TestLeaderFastBacktracking(t *testing.T) {
	// §5.3 optimization. Leader terms by index: 1 1 1 4 4 5 5 6 6 6.
	t.Parallel()
	cases := []struct {
		name  string
		reply AppendEntriesReply
		want  uint64
	}{
		// Follower log too short (ends at 4): resume at its end.
		{"short follower", AppendEntriesReply{Term: 6, ConflictIndex: 5}, 5},
		// Follower has term 4 from index 4; leader has term 4 up to 5: resume at 6.
		{"leader has conflict term", AppendEntriesReply{Term: 6, ConflictTerm: 4, ConflictIndex: 4}, 6},
		// Follower has term 2 from index 2; leader has no term 2: resume at 2.
		{"leader lacks conflict term", AppendEntriesReply{Term: 6, ConflictTerm: 2, ConflictIndex: 2}, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCore(t, "a", three, false, entries(1, 1, 1, 4, 4, 5, 5, 6, 6, 6)...)
			makeLeader(c, 8)
			probe := ae(8, 10, 6, 0) // nextIndex = 11
			c.handleAppendEntriesReply("b", probe, &tc.reply)
			if c.nextIndex["b"] != tc.want {
				t.Fatalf("nextIndex = %d, want %d", c.nextIndex["b"], tc.want)
			}
			// The retry goes out immediately with the new nextIndex.
			out := c.outbox()
			if len(out) != 1 || out[0].ae.PrevLogIndex != tc.want-1 {
				t.Fatalf("retry %+v", out)
			}
		})
	}
}

func TestLeaderIgnoresFailureForOldProbe(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "a", three, false, entries(1, 1, 1, 1)...)
	makeLeader(c, 2)
	c.nextIndex["b"] = 3
	c.handleAppendEntriesReply("b", ae(2, 4, 1, 0), &AppendEntriesReply{Term: 2, ConflictIndex: 1})
	if c.nextIndex["b"] != 3 || len(c.outbox()) != 0 {
		t.Fatalf("stale failure moved nextIndex to %d", c.nextIndex["b"])
	}
}

func TestLeaderBacktrackNeverBelowMatchIndex(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "a", three, false, entries(1, 1, 1, 1)...)
	makeLeader(c, 2)
	c.matchIndex["b"], c.nextIndex["b"] = 2, 4
	c.handleAppendEntriesReply("b", ae(2, 3, 1, 0), &AppendEntriesReply{Term: 2, ConflictIndex: 1})
	if c.nextIndex["b"] != 3 {
		t.Fatalf("nextIndex = %d, want 3 (= matchIndex+1)", c.nextIndex["b"])
	}
}

func TestSingleNodeCommitsProposals(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "a", []NodeID{"a"}, false)
	c.fireElection()
	for i, cmd := range []string{"x", "y", "z"} {
		idx, term, ok := c.propose([]byte(cmd))
		if !ok || idx != uint64(i+2) || term != 1 { // index 1 is the no-op
			t.Fatalf("propose %q = (%d, %d, %v)", cmd, idx, term, ok)
		}
	}
	var got []string
	for _, a := range c.takeApplies() {
		got = append(got, string(a.Command))
	}
	if !slices.Equal(got, []string{"x", "y", "z"}) || c.commitIndex != 4 {
		t.Fatalf("applied %v, commitIndex %d", got, c.commitIndex)
	}
	follower := newTestCore(t, "b", three, false)
	if _, _, ok := follower.propose([]byte("x")); ok {
		t.Fatal("follower accepted a proposal")
	}
}

// ---- Figure 8 ----

// manualNet routes messages between cores by hand, so a test can script
// exactly which server hears what — the only way to build Figure 8.
type manualNet struct {
	t     *testing.T
	cores map[NodeID]testCore
	// sawUnsafeCommit records whether any core ever committed index 2 while
	// holding the term-2 entry there (what Figure 8 must prevent).
	committedTerm map[uint64]uint64
}

func newManualNet(t *testing.T, ids []NodeID) *manualNet {
	m := &manualNet{t: t, cores: map[NodeID]testCore{}, committedTerm: map[uint64]uint64{}}
	for _, id := range ids {
		m.cores[id] = newTestCore(t, id, ids, false)
	}
	return m
}

// elect makes id run an election in which only `voters` hear it.
func (m *manualNet) elect(id NodeID, voters ...NodeID) bool {
	c := m.cores[id]
	c.startElection()
	m.pump(id, voters, 0, true)
	c.takeOutbox() // drop the initial AppendEntries; replication is scripted separately
	return c.role == Leader
}

// replicate has leader id send AppendEntries to `to` until quiet.
// capIndex > 0 strips entries above it from each message — modelling a
// leader that has so far sent only a prefix of its log.
func (m *manualNet) replicate(id NodeID, capIndex uint64, to ...NodeID) {
	m.cores[id].broadcastAppend()
	m.pump(id, to, capIndex, false)
}

func (m *manualNet) pump(from NodeID, to []NodeID, capIndex uint64, votesOnly bool) {
	leader := m.cores[from]
	seen := map[string]bool{}
	for range 100 {
		out := leader.takeOutbox()
		if len(out) == 0 {
			return
		}
		for _, msg := range out {
			if !slices.Contains(to, msg.to) {
				continue
			}
			f := m.cores[msg.to]
			switch {
			case msg.rv != nil:
				r := f.handleRequestVote(msg.rv)
				leader.handleRequestVoteReply(msg.to, msg.rv, r)
			case msg.ae != nil && !votesOnly:
				args := msg.ae
				if capIndex > 0 {
					trimmed := *args
					trimmed.Entries = slices.DeleteFunc(slices.Clone(args.Entries), func(e LogEntry) bool { return e.Index > capIndex })
					args = &trimmed
				}
				key := fmt.Sprint(msg.to, args.PrevLogIndex, len(args.Entries), args.LeaderCommit)
				if seen[key] {
					continue // identical retry: would loop forever under the cap
				}
				seen[key] = true
				r := f.handleAppendEntries(args)
				leader.handleAppendEntriesReply(msg.to, args, r)
			}
			f.takeOutbox()
			m.record(f)
		}
		m.record(leader)
	}
}

func (m *manualNet) record(c testCore) {
	for i := c.snapIndex + 1; i <= c.commitIndex; i++ {
		if prev, ok := m.committedTerm[i]; ok && prev != c.termAt(i) {
			m.t.Fatalf("State Machine Safety violated at index %d: committed as term %d and %d", i, prev, c.termAt(i))
		}
		m.committedTerm[i] = c.termAt(i)
	}
}

// setupFigure8 drives five servers to Figure 8 (c) of the paper:
//
//	index:      1  2  3
//	S1 (L, t4): 1  2  4     <- leader of term 4
//	S2:         1  2
//	S3:         1  2        <- just received index 2 from S1
//	S4:         1
//	S5:         1  3        <- was leader of term 3, now down
//
// The term-2 entry at index 2 is now on a majority (S1, S2, S3).
func setupFigure8(t *testing.T) *manualNet {
	t.Helper()
	ids := []NodeID{"s1", "s2", "s3", "s4", "s5"}
	m := newManualNet(t, ids)
	s1, s5 := m.cores["s1"], m.cores["s5"]
	terms := func(c testCore) []uint64 { return logTerms(c.core) }

	// Index 1 (term 1) everywhere and committed.
	if !m.elect("s1", "s2", "s3", "s4", "s5") {
		t.Fatal("s1 not elected in term 1")
	}
	m.replicate("s1", 0, "s2", "s3", "s4", "s5")
	m.replicate("s1", 0, "s2", "s3", "s4", "s5") // carries commitIndex=1 to followers

	// (a) S1 leads term 2 and replicates index 2 to S2 only.
	if !m.elect("s1", "s2", "s3") || s1.currentTerm != 2 {
		t.Fatalf("(a) s1 not leader of term 2: %v@%d", s1.role, s1.currentTerm)
	}
	m.replicate("s1", 0, "s2")

	// (b) S1 crashes. S5 is elected for term 3 by S3, S4 and itself, and
	// accepts a different entry at index 2. (Its first try, in term 2,
	// fails: S3 already voted for S1 in term 2.)
	m.elect("s5", "s3", "s4")
	if !m.elect("s5", "s3", "s4") || s5.currentTerm != 3 {
		t.Fatalf("(b) s5 not leader of term 3: %v@%d", s5.role, s5.currentTerm)
	}

	// (c) S5 crashes, S1 restarts and is elected for term 4 by S2, S3
	// (S4 voted for S5 in term 3, so the first try fails), appends its
	// term-4 no-op at index 3, and replicates index 2 — and only index 2 —
	// to S3 (and confirms S2 has it).
	m.elect("s1", "s2", "s3", "s4")
	if !m.elect("s1", "s2", "s3") || s1.currentTerm != 4 {
		t.Fatalf("(c) s1 not leader of term 4: %v@%d", s1.role, s1.currentTerm)
	}
	m.replicate("s1", 2, "s2", "s3")

	for id, want := range map[NodeID][]uint64{
		"s1": {1, 2, 4}, "s2": {1, 2}, "s3": {1, 2}, "s4": {1}, "s5": {1, 3},
	} {
		if got := terms(m.cores[id]); !slices.Equal(got, want) {
			t.Fatalf("setup: %s log terms %v, want %v", id, got, want)
		}
	}
	return m
}

// TestFigure8 reproduces the paper's Figure 8 and checks the rule that
// defeats it.
//
// The scenario: in (c), S1 (leader of term 4) has replicated the term-2
// entry at index 2 to a majority. "Committed once on a majority" would
// say it is committed. It is not safe: if S1 crashes (d), S5 can still win
// term 5 with votes from S2, S3 and S4 — its last log term (3) beats their
// last term (2) under §5.4.1 — and it overwrites index 2 with its own
// term-3 entry. A committed entry would have been lost, and any server
// that had applied it would diverge from the rest.
//
// The fix (Fig2/Leaders.4, §5.4.2): a leader only commits entries from ITS
// OWN term by counting replicas. Once S1's term-4 entry (index 3) is on a
// majority (e), index 3 — and index 2 with it, by Log Matching — is
// committed, and S5 can no longer win: S2 and S3 now end in term 4.
func TestFigure8(t *testing.T) {
	t.Parallel()

	t.Run("old-term entry on a majority is NOT committed", func(t *testing.T) {
		t.Parallel()
		m := setupFigure8(t)
		s1 := m.cores["s1"]
		replicas := 1
		for _, p := range []NodeID{"s2", "s3", "s4", "s5"} {
			if s1.matchIndex[p] >= 2 {
				replicas++
			}
		}
		if replicas < 3 {
			t.Fatalf("setup: index 2 on %d servers per S1, want a majority", replicas)
		}
		// Naive replica counting would commit index 2 here. Raft must not.
		if s1.commitIndex != 1 {
			t.Fatalf("S1 committed index %d holding a term-%d entry by counting replicas", s1.commitIndex, s1.termAt(2))
		}
	})

	t.Run("(d) why: S5 can still be elected and overwrite it", func(t *testing.T) {
		t.Parallel()
		m := setupFigure8(t)
		// S1 crashes; S5 restarts. Term 4: S2, S3 already voted for S1.
		m.elect("s5", "s2", "s3", "s4")
		if !m.elect("s5", "s2", "s3", "s4") {
			t.Fatal("S5 should win term 5: its last log term 3 > 2")
		}
		m.replicate("s5", 0, "s2", "s3", "s4")
		m.replicate("s5", 0, "s2", "s3", "s4")
		for _, id := range []NodeID{"s2", "s3", "s4", "s5"} {
			if got := m.cores[id].termAt(2); got != 3 {
				t.Fatalf("%s index 2 has term %d, want S5's term-3 entry", id, got)
			}
		}
		// Index 2 is now committed with term 3. Because S1 never committed
		// the term-2 entry there, nobody applied it: no safety violation
		// (manualNet.record checks this on every step).
		if m.committedTerm[2] != 3 {
			t.Fatalf("index 2 committed as term %d, want 3", m.committedTerm[2])
		}
	})

	t.Run("(e) fix: committing a current-term entry commits index 2 safely", func(t *testing.T) {
		t.Parallel()
		m := setupFigure8(t)
		s1 := m.cores["s1"]
		m.replicate("s1", 0, "s2", "s3") // index 3 (term 4) reaches a majority
		if s1.commitIndex != 3 {
			t.Fatalf("commitIndex = %d, want 3", s1.commitIndex)
		}
		// S1 crashes. S5 can no longer win any term.
		for range 3 {
			if m.elect("s5", "s2", "s3", "s4") {
				t.Fatalf("S5 elected in term %d despite missing committed entries", m.cores["s5"].currentTerm)
			}
		}
		if m.committedTerm[2] != 2 || m.committedTerm[3] != 4 {
			t.Fatalf("committed terms %v", m.committedTerm)
		}
	})
}
