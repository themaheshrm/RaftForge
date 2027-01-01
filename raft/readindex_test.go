package raft

import (
	"errors"
	"slices"
	"testing"
	"time"
)

// ---- helpers ----

// deliver hands each message in msgs addressed to one of `to` to its
// destination and feeds the reply back to `from`. One pass, no looping.
func (m *manualNet) deliver(from NodeID, msgs []message, to ...NodeID) {
	leader := m.cores[from]
	for _, msg := range msgs {
		if !slices.Contains(to, msg.to) {
			continue
		}
		peer := m.cores[msg.to]
		switch {
		case msg.rv != nil:
			leader.handleRequestVoteReply(msg.to, msg.rv, peer.handleRequestVote(msg.rv))
		case msg.ae != nil:
			leader.handleAppendEntriesReply(msg.to, msg.ae, peer.handleAppendEntries(msg.ae))
		}
		peer.takeOutbox()
	}
}

// settle keeps delivering from's outbox to `to` until it is empty.
func (m *manualNet) settle(from NodeID, to ...NodeID) {
	for range 20 {
		out := m.cores[from].takeOutbox()
		if len(out) == 0 {
			return
		}
		m.deliver(from, out, to...)
	}
}

// leaderOf elects id with every other server and commits its no-op
// everywhere.
func leaderOf(t *testing.T, ids []NodeID, id NodeID) *manualNet {
	t.Helper()
	m := newManualNet(t, ids)
	others := slices.DeleteFunc(slices.Clone(ids), func(x NodeID) bool { return x == id })
	if !m.elect(id, others...) {
		t.Fatalf("%s not elected", id)
	}
	m.replicate(id, 0, others...)
	m.replicate(id, 0, others...)
	if c := m.cores[id]; !c.currentTermCommitted() {
		t.Fatalf("no-op not committed: commitIndex %d", c.commitIndex)
	}
	return m
}

func readResults(c testCore) map[uint64]readResult {
	out := map[uint64]readResult{}
	for _, r := range c.takeReads() {
		out[r.id] = r
	}
	return out
}

// ---- ReadIndex ----

// A read is confirmed only once a majority (leader included) has answered
// a heartbeat sent after the read arrived.
func TestReadIndexNeedsMajorityAck(t *testing.T) {
	t.Parallel()
	m := leaderOf(t, five, "a")
	a := m.cores["a"]
	a.requestReads([]uint64{1})
	out := a.takeOutbox()
	if len(out) != 4 {
		t.Fatalf("read sent %d heartbeats, want one per peer", len(out))
	}
	m.deliver("a", out, "b")
	if r := readResults(a); len(r) != 0 {
		t.Fatalf("read confirmed by 2 of 5: %+v", r)
	}
	m.deliver("a", out, "c")
	r := readResults(a)[1]
	if r.err != nil || r.index != a.readPoint() {
		t.Fatalf("read result %+v, want index %d", r, a.readPoint())
	}
}

// Acks of heartbeats sent BEFORE the read prove nothing about leadership
// at the time of the read: a newer leader could have been elected in
// between, and acknowledged writes we never saw.
func TestReadIndexIgnoresAcksFromBeforeTheRead(t *testing.T) {
	t.Parallel()
	m := leaderOf(t, five, "a")
	a := m.cores["a"]
	a.broadcastAppend()
	old := a.takeOutbox()
	a.requestReads([]uint64{1})
	fresh := a.takeOutbox()
	m.deliver("a", old, "b", "c", "d", "e")
	if r := readResults(a); len(r) != 0 {
		t.Fatalf("read confirmed by acks to messages sent before it: %+v", r)
	}
	m.deliver("a", fresh, "b", "c")
	if r := readResults(a)[1]; r.err != nil {
		t.Fatalf("read not confirmed by fresh acks: %+v", r)
	}
}

// TestReadIndexWaitsForNoop is why ReadIndex needs the §8 no-op.
//
//  1. a leads term 1 and commits x=1 at index 2 with b's ack, answering
//     the client. a crashes before telling b that index 2 is committed, so
//     b.commitIndex is still 1.
//  2. b wins term 2 (c votes for it: b's log is longer). b holds x=1
//     (Leader Completeness) but its commitIndex is 1, and the Figure 8
//     rule forbids it from committing index 2 by counting replicas.
//  3. A read arrives at b. If b used commitIndex (1) as the read index as
//     soon as leadership is confirmed, the read would be served from a
//     state without x=1: a stale read of an acknowledged write.
//
// The rule: no read index until an entry of the current term (the no-op,
// index 3) is committed, which commits index 2 with it.
func TestReadIndexWaitsForNoop(t *testing.T) {
	t.Parallel()
	m := leaderOf(t, three, "a")
	a, b := m.cores["a"], m.cores["b"]
	a.propose([]byte("x=1"))
	m.deliver("a", a.takeOutbox(), "b") // index 2 on a and b only
	if a.commitIndex != 2 || b.commitIndex != 1 {
		t.Fatalf("setup: commitIndex a=%d b=%d, want 2 and 1", a.commitIndex, b.commitIndex)
	}
	// a crashes. b runs and wins with c's vote.
	b.startElection()
	m.deliver("b", b.takeOutbox(), "c")
	if b.role != Leader || b.commitIndex != 1 {
		t.Fatalf("setup: b %v with commitIndex %d", b.role, b.commitIndex)
	}
	b.takeOutbox()

	b.requestReads([]uint64{1})
	// First round to c: c's log ends at 1, so it rejects the consistency
	// check, but the reply still confirms b's leadership.
	m.deliver("b", b.takeOutbox(), "c")
	if r := readResults(b); len(r) != 0 {
		t.Fatalf("read answered at index %d before any term-2 entry committed (x=1 is at 2): %+v", r[1].index, r)
	}
	m.settle("b", "c") // backtrack, replicate 2 and 3, commit 3
	r := readResults(b)[1]
	if r.err != nil || r.index < 2 {
		t.Fatalf("read result %+v: must cover the acknowledged write at index 2", r)
	}
}

func TestPendingReadsFailOnStepDown(t *testing.T) {
	t.Parallel()
	m := leaderOf(t, three, "a")
	a := m.cores["a"]
	a.requestReads([]uint64{1})
	out := a.takeOutbox()
	a.handleAppendEntriesReply("b", out[0].ae, &AppendEntriesReply{Term: a.currentTerm + 1})
	if r := readResults(a)[1]; !errors.Is(r.err, ErrLeadershipLost) {
		t.Fatalf("result after step-down: %+v", r)
	}
	a.requestReads([]uint64{2})
	if r := readResults(a)[2]; !errors.Is(r.err, ErrNotLeader) {
		t.Fatalf("read on a follower: %+v", r)
	}
}

func TestReadTimesOutWithoutMajority(t *testing.T) {
	t.Parallel()
	m := leaderOf(t, three, "a")
	a := m.cores["a"]
	a.requestReads([]uint64{1})
	a.takeOutbox() // lost
	a.now = a.now.Add(a.cfg.ElectionTimeoutMax)
	a.tick()
	if r := readResults(a)[1]; !errors.Is(r.err, ErrReadTimeout) {
		t.Fatalf("unconfirmable read: %+v", r)
	}
}

func TestReadIndexOnSingleNode(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "a", []NodeID{"a"}, false)
	c.startElection()
	c.requestReads([]uint64{1})
	// commitIndex is 1, the no-op; nothing has been delivered, so the
	// read is served at index 0: the empty state.
	if r := readResults(c)[1]; r.err != nil || r.index != 0 || c.commitIndex != 1 {
		t.Fatalf("single-node read: %+v (commitIndex %d)", r, c.commitIndex)
	}
}

// ---- leases ----

func withLeases(m *manualNet) {
	for _, c := range m.cores {
		c.cfg.LeaseReads = true
		c.cfg.MaxClockDrift = 0.1
	}
}

func leaseLeader(t *testing.T) *manualNet {
	t.Helper()
	m := newManualNet(t, three)
	withLeases(m)
	if !m.elect("a", "b", "c") {
		t.Fatal("a not elected")
	}
	m.replicate("a", 0, "b", "c")
	m.replicate("a", 0, "b", "c")
	return m
}

func TestLeaseReadSkipsTheRound(t *testing.T) {
	t.Parallel()
	m := leaseLeader(t)
	a := m.cores["a"]
	a.requestReads([]uint64{1})
	if r := readResults(a)[1]; r.err != nil || r.index != a.readPoint() {
		t.Fatalf("lease read: %+v", r)
	}
	if out := a.takeOutbox(); len(out) != 0 {
		t.Fatalf("lease read sent %d messages", len(out))
	}
	// Past the lease (on the leader's clock) a round is needed again.
	a.now = a.now.Add(a.cfg.leaseDuration())
	a.requestReads([]uint64{2})
	if r := readResults(a); len(r) != 0 || len(a.takeOutbox()) == 0 {
		t.Fatalf("expired lease served a read without a round: %+v", r)
	}
}

// With leases on, a follower that heard from a leader within the minimum
// election timeout neither adopts a higher term nor votes.
func TestLeaseVoteFence(t *testing.T) {
	t.Parallel()
	m := leaseLeader(t)
	b := m.cores["b"]
	term := b.currentTerm
	req := rv(term+1, "c", b.lastIndex(), b.termAt(b.lastIndex()))
	if r := b.handleRequestVote(req); r.VoteGranted || b.currentTerm != term {
		t.Fatalf("fenced follower voted or changed term: %+v term=%d", r, b.currentTerm)
	}
	b.now = b.now.Add(b.cfg.ElectionTimeoutMin)
	if r := b.handleRequestVote(req); !r.VoteGranted {
		t.Fatalf("vote refused after the fence: %+v", r)
	}
}

// TestLeaseReadsNeedBoundedClockDrift: the lease is safe only if clocks
// tick at about the same rate.
//
// a holds a lease. It is partitioned. Real time passes: on b's and c's
// clocks, well over an election timeout. b is elected and commits x=2.
//
//   - a's clock is accurate: by its own clock the lease has expired, so a
//     read needs a heartbeat round, which cannot reach a majority. Safe.
//   - a's clock runs slow (a paused VM, a suspended laptop): only a
//     fraction of the real elapsed time registers, so a still "holds" its
//     lease and serves a read at its old commitIndex, without x=2. Stale.
func TestLeaseReadsNeedBoundedClockDrift(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		leaderRan time.Duration // how much of the elapsed time a's clock saw
		stale     bool
	}{
		{"accurate clock", 400 * time.Millisecond, false},
		{"slow clock", 10 * time.Millisecond, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := leaseLeader(t)
			a, b, c := m.cores["a"], m.cores["b"], m.cores["c"]
			// a is cut off. 400ms of real time pass for b and c.
			b.now, c.now = b.now.Add(400*time.Millisecond), c.now.Add(400*time.Millisecond)
			if !m.elect("b", "c") {
				t.Fatal("b not elected after the fence expired")
			}
			b.propose([]byte("x=2"))
			m.settle("b", "c")
			m.replicate("b", 0, "c")
			newWrite := b.lastIndex()
			if b.commitIndex != newWrite {
				t.Fatalf("setup: b did not commit x=2 (commit %d, last %d)", b.commitIndex, newWrite)
			}

			a.now = a.now.Add(tc.leaderRan)
			a.requestReads([]uint64{1})
			r, served := readResults(a)[1]
			stale := served && r.err == nil && r.index < newWrite
			if stale != tc.stale {
				t.Fatalf("served=%v %+v (x=2 committed at %d by the new leader); want stale=%v", served, r, newWrite, tc.stale)
			}
		})
	}
}
