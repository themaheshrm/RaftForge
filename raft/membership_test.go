package raft

import (
	"errors"
	"slices"
	"testing"
	"time"
)

// mnet drives a few cores by hand: the test says who hears whom.
type mnet struct {
	t     *testing.T
	now   time.Time
	cores map[NodeID]testCore
}

var four = []NodeID{"s1", "s2", "s3", "s4"}

// newMnet: voters s1..s4, and s5 joining.
func newMnet(t *testing.T) *mnet {
	n := &mnet{t: t, now: simEpoch, cores: map[NodeID]testCore{}}
	for _, id := range four {
		n.cores[id] = newTestCore(t, id, four, false)
	}
	n.cores["s5"] = newJoinCore(t, "s5")
	return n
}

func newJoinCore(t *testing.T, id NodeID) testCore {
	t.Helper()
	c := newTestCore(t, id, []NodeID{id}, false)
	cfg := *c.cfg
	cfg.Peers, cfg.Join = nil, true
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	return testCore{newCore(&cfg, PersistentState{}, simEpoch), c.store}
}

// deliver sends from's pending messages, and those their replies cause, to
// the servers in to; messages to anyone else are lost.
func (n *mnet) deliver(from NodeID, to ...NodeID) {
	s := n.cores[from]
	for range 100 {
		out := s.takeOutbox()
		if len(out) == 0 {
			return
		}
		for _, m := range out {
			if !slices.Contains(to, m.to) {
				continue
			}
			r := n.cores[m.to]
			r.now, s.now = n.now, n.now
			switch {
			case m.rv != nil:
				was := s.role
				s.handleRequestVoteReply(m.to, m.rv, r.handleRequestVote(m.rv.Clone()))
				if was != Leader && s.role == Leader {
					return // leave its first AppendEntries in the outbox
				}
			case m.ae != nil:
				s.handleAppendEntriesReply(m.to, m.ae, r.handleAppendEntries(m.ae.Clone()))
			case m.is != nil:
				s.handleInstallSnapshotReply(m.to, m.is, r.handleInstallSnapshot(m.is.Clone()))
			}
		}
	}
	n.t.Fatalf("%s: messages never settle", from)
}

// heartbeat lets a leader send another round to the servers in to.
func (n *mnet) heartbeat(leader NodeID, to ...NodeID) {
	n.now = n.now.Add(60 * time.Millisecond)
	c := n.cores[leader]
	c.now = n.now
	c.takeOutbox()
	c.broadcastAppend()
	n.deliver(leader, to...)
}

// lead elects id and delivers its no-op.
func (n *mnet) lead(id NodeID, reach ...NodeID) {
	n.t.Helper()
	if !n.elect(id, reach...) {
		n.t.Fatalf("%s not elected", id)
	}
	n.heartbeat(id, reach...)
}

// elect makes id campaign, a long silence after whatever came before. A new
// leader's messages stay in its outbox.
func (n *mnet) elect(id NodeID, reach ...NodeID) bool {
	n.now = n.now.Add(time.Second)
	c := n.cores[id]
	c.now = n.now
	c.takeOutbox()
	if c.role == Leader {
		c.becomeFollower(None)
	}
	c.startElection()
	n.deliver(id, reach...)
	return c.role == Leader
}

func (n *mnet) change(leader NodeID, op ConfOp, id NodeID) (uint64, error) {
	c := n.cores[leader]
	c.now = n.now
	return c.changeMembership(ConfChange{Op: op, ID: id})
}

func (n *mnet) mustChange(leader NodeID, op ConfOp, id NodeID) uint64 {
	n.t.Helper()
	i, err := n.change(leader, op, id)
	if err != nil {
		n.t.Fatalf("%v %s on %s: %v", op, id, leader, err)
	}
	return i
}

// bugScenario builds the state of the post-thesis bug up to term 2: s1 led
// term 1 and appended "promote s5", which only s5 received; s2 then leads
// term 2 with the votes of s3 and s4.
func bugScenario(t *testing.T) *mnet {
	n := newMnet(t)
	n.lead("s1", "s2", "s3", "s4")
	n.mustChange("s1", AddLearner, "s5")
	n.deliver("s1", "s2", "s3", "s4", "s5")
	n.heartbeat("s1", "s2", "s3", "s4", "s5")
	n.mustChange("s1", Promote, "s5")
	n.deliver("s1", "s5")
	if !n.cores["s2"].conf.IsVoter("s4") || n.cores["s2"].conf.IsVoter("s5") || !n.cores["s5"].conf.IsVoter("s5") {
		t.Fatal("setup: only s5 should have the promotion")
	}
	// s2 wins term 2. Its no-op is not delivered yet.
	n.elect("s2", "s3", "s4")
	if n.cores["s2"].role != Leader {
		t.Fatal("s2 not elected")
	}
	return n
}

func TestMembershipNoopRule(t *testing.T) {
	// The fix: no configuration change before the leader has committed an
	// entry of its term.
	n := bugScenario(t)
	// Its initial AppendEntries (made before anything else) reaches nobody.
	n.cores["s2"].takeOutbox()
	if _, err := n.change("s2", Remove, "s1"); !errors.Is(err, ErrLeaderNotReady) {
		t.Fatalf("change before the no-op committed: %v, want ErrLeaderNotReady", err)
	}
	// Two of four is not enough to commit the no-op...
	n.heartbeat("s2", "s3")
	if _, err := n.change("s2", Remove, "s1"); !errors.Is(err, ErrLeaderNotReady) {
		t.Fatalf("change with the no-op on 2 of 4: %v, want ErrLeaderNotReady", err)
	}
	// ...three of four is.
	n.heartbeat("s2", "s3", "s4")
	i := n.mustChange("s2", Remove, "s1")
	n.deliver("s2", "s3")
	if n.cores["s2"].commitIndex < i {
		t.Fatalf("removal not committed: commit %d < %d", n.cores["s2"].commitIndex, i)
	}
	// s1 still believes in "promote s5" and campaigns. s4 has the term-2
	// no-op, so s1 cannot win, however often it tries.
	for range 3 {
		if n.elect("s1", "s4", "s5") {
			t.Fatal("s1 was elected under the abandoned configuration")
		}
	}
}

func TestMembershipAppliesOnAppendAndRevertsOnTruncate(t *testing.T) {
	// §4.1: the latest configuration in the log is in force, committed or not.
	t.Parallel()
	n := newMnet(t)
	n.lead("s1", "s2", "s3", "s4")
	i := n.mustChange("s1", Remove, "s4")
	s1 := n.cores["s1"]
	if s1.commitIndex >= i || s1.conf.IsVoter("s4") || slices.Contains(s1.peers, "s4") {
		t.Fatalf("not in force on append: commit %d, entry %d, conf %+v", s1.commitIndex, i, s1.conf)
	}
	s1.takeOutbox() // the entry reaches nobody
	// A leader without it overwrites it: s1 goes back.
	n.lead("s2", "s3", "s4")
	n.heartbeat("s2", "s1", "s3", "s4")
	n.heartbeat("s2", "s1", "s3", "s4")
	if !s1.conf.IsVoter("s4") || s1.confIndex != 0 || !slices.Contains(s1.peers, "s4") {
		t.Fatalf("configuration not reverted: conf %+v at %d", s1.conf, s1.confIndex)
	}
}

func TestOneChangeAtATime(t *testing.T) {
	t.Parallel()
	n := newMnet(t)
	n.lead("s1", "s2", "s3", "s4")
	n.mustChange("s1", Remove, "s4")
	if _, err := n.change("s1", Remove, "s3"); !errors.Is(err, ErrConfigInProgress) {
		t.Fatalf("second change while the first is uncommitted: %v", err)
	}
	n.heartbeat("s1", "s2", "s3")
	n.mustChange("s1", Remove, "s3")
}

func TestLearnerDoesNotVoteOrCountAndIsPromotedOnlyWhenCaughtUp(t *testing.T) {
	// §4.2.1.
	t.Parallel()
	n := newMnet(t)
	n.lead("s1", "s2", "s3", "s4")
	i := n.mustChange("s1", AddLearner, "s5")
	s1, s5 := n.cores["s1"], n.cores["s5"]

	// The learner plus one voter is not a majority of the four voters.
	n.deliver("s1", "s2", "s5")
	if s1.commitIndex >= i {
		t.Fatal("a learner counted towards commitment")
	}
	n.heartbeat("s1", "s2", "s3")
	if s1.commitIndex < i {
		t.Fatal("three of four voters did not commit")
	}

	// It never campaigns.
	s5.now = n.now.Add(time.Hour)
	s5.takeOutbox()
	s5.tick()
	if s5.role != Follower || len(s5.outbox()) != 0 {
		t.Fatalf("learner campaigned: role %v", s5.role)
	}

	// Silent since it was added: not caught up, so not promotable.
	n.now = n.now.Add(time.Second)
	if _, err := n.change("s1", Promote, "s5"); !errors.Is(err, ErrNotCaughtUp) {
		t.Fatalf("promoting a silent learner: %v", err)
	}
	n.heartbeat("s1", "s2", "s3", "s4", "s5")
	n.heartbeat("s1", "s2", "s3", "s4", "s5")
	n.mustChange("s1", Promote, "s5")
	if !s1.conf.IsVoter("s5") || len(s1.conf.Voters()) != 5 {
		t.Fatalf("not promoted: %+v", s1.conf)
	}
}

func TestLeaderRemovesItself(t *testing.T) {
	// §4.2.2.
	t.Parallel()
	n := newMnet(t)
	n.lead("s1", "s2", "s3", "s4")
	i := n.mustChange("s1", Remove, "s1")
	s1 := n.cores["s1"]
	// s1's own copy does not count: one of the three others is no majority.
	n.deliver("s1", "s2")
	if s1.role != Leader || s1.commitIndex >= i {
		t.Fatalf("role %v commit %d: must keep leading, uncommitted", s1.role, s1.commitIndex)
	}
	n.heartbeat("s1", "s2", "s3")
	if s1.role == Leader || s1.commitIndex < i {
		t.Fatalf("role %v commit %d: must step down once committed", s1.role, s1.commitIndex)
	}
	if n.cores["s2"].commitIndex < i {
		t.Fatal("the farewell heartbeat did not carry the commit index")
	}
	// It does not campaign any more, and the rest elect among themselves.
	s1.now = n.now.Add(time.Hour)
	s1.takeOutbox()
	s1.tick()
	if len(s1.outbox()) != 0 {
		t.Fatal("removed server campaigned")
	}
	if !n.elect("s2", "s3") {
		t.Fatal("two of the three remaining voters must be enough")
	}
}

func TestRemovedServerCannotDisrupt(t *testing.T) {
	// §4.2.3. s4 is removed without ever hearing of it.
	t.Parallel()
	n := newMnet(t)
	n.lead("s1", "s2", "s3", "s4")
	n.mustChange("s1", Remove, "s4")
	n.deliver("s1", "s2", "s3")
	n.heartbeat("s1", "s2", "s3")
	term := n.cores["s1"].currentTerm
	s4 := n.cores["s4"]
	for range 3 {
		s4.now = n.now
		s4.takeOutbox()
		s4.startElection()
		n.deliver("s4", "s1", "s2", "s3")
	}
	for _, id := range []NodeID{"s1", "s2", "s3"} {
		if got := n.cores[id].currentTerm; got != term {
			t.Fatalf("%s: term %d, want %d: a removed server disrupted the cluster", id, got, term)
		}
	}
}

func TestSnapshotCarriesConfiguration(t *testing.T) {
	t.Parallel()
	n := newMnet(t)
	n.lead("s1", "s2", "s3", "s4")
	n.mustChange("s1", Remove, "s4")
	n.deliver("s1", "s2", "s3")
	n.heartbeat("s1", "s2", "s3")
	s1 := n.cores["s1"]
	if err := s1.takeSnapshot(s1.lastApplied, []byte("state")); err != nil {
		t.Fatal(err)
	}
	if s1.snapIndex != s1.lastIndex() || s1.conf.IsVoter("s4") {
		t.Fatalf("after snapshot: snap %d last %d conf %+v", s1.snapIndex, s1.lastIndex(), s1.conf)
	}
	// Restart: the configuration comes from the snapshot, not from Peers.
	st, err := s1.store.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := newCore(s1.cfg, st, n.now).conf; got.IsVoter("s4") || len(got.Voters()) != 3 {
		t.Fatalf("after restart: %+v", got)
	}
	// A joining server that needs the snapshot learns it from there.
	n.mustChange("s1", AddLearner, "s5")
	for range 4 {
		n.heartbeat("s1", "s2", "s3", "s5")
	}
	s5 := n.cores["s5"]
	if s5.snapIndex == 0 || s5.snapConf.IsVoter("s4") || len(s5.snapConf.Voters()) != 3 {
		t.Fatalf("joiner: snap %d, snapshot conf %+v", s5.snapIndex, s5.snapConf)
	}
}

func TestSnapshotAtCommitIndexKeepsReadsWorking(t *testing.T) {
	// A snapshot taken exactly at commitIndex must not look as if nothing of
	// this term had committed (it would stall reads on an idle leader).
	t.Parallel()
	n := newMnet(t)
	n.lead("s1", "s2", "s3", "s4")
	s1 := n.cores["s1"]
	if err := s1.takeSnapshot(s1.lastApplied, []byte("state")); err != nil {
		t.Fatal(err)
	}
	s1.requestReads([]uint64{1})
	n.deliver("s1", "s2", "s3")
	if r := s1.takeReads(); len(r) != 1 || r[0].err != nil {
		t.Fatalf("read not confirmed after snapshot at commitIndex: %+v", r)
	}
}

func TestConfigurationEncoding(t *testing.T) {
	t.Parallel()
	for _, cf := range []Configuration{
		{},
		{Members: []Member{{ID: "a", Addr: "h:1"}, {ID: "b", Learner: true}}},
	} {
		got, err := DecodeConfiguration(encodeConfiguration(cf))
		if err != nil || !slices.Equal(got.Members, cf.Members) {
			t.Fatalf("round trip %+v = %+v, %v", cf, got, err)
		}
	}
	for _, bad := range [][]byte{nil, {1}, {1, 5, 'a'}, {0, 0}} {
		if _, err := DecodeConfiguration(bad); err == nil {
			t.Errorf("decoded %v", bad)
		}
	}
}
