package raft

import (
	"errors"
	"slices"
	"time"
)

// ---- linearizable reads: ReadIndex (thesis §6.4) and leases (§6.4.1) ----
//
// A read must reflect every write that completed before it started. The
// leader's local state is not enough: a leader cut off from the majority
// keeps believing it leads while a new leader commits writes it never
// sees. ReadIndex closes that gap without writing the read to the log:
//
//  1. If the leader has not committed an entry from its current term yet,
//     wait until it has (the §8 no-op does this at the start of the term).
//  2. readIndex := commitIndex (minus trailing no-ops; see readPoint).
//  3. Confirm it is still the leader: a heartbeat round acknowledged by a
//     majority, all sent after the read arrived. Then no newer leader
//     existed at the moment the read was registered, so no write it could
//     have missed had completed.
//  4. The state machine waits until lastApplied >= readIndex and serves
//     the read locally (kv.Replica).
//
// Why step 1 needs the no-op: a new leader holds every committed entry
// (Leader Completeness) but does not know how far commitment went; its
// commitIndex can lag. The Figure 8 rule forbids it from committing the
// previous term's entries by counting replicas, so until an entry of its
// own term commits, commitIndex may sit below a write the old leader
// already acknowledged. Serving at that index would hide the write: a
// stale read. Committing the no-op (an entry of the current term, at the
// end of the log) commits everything before it, so from then on
// commitIndex covers every acknowledged write. See TestReadIndexWaitsForNoop.

// readRingSize bounds how many round send times are remembered for leases.
const readRingSize = 64

type pendingRead struct {
	id    uint64
	round uint64    // the read is confirmed once a majority acks this round
	since time.Time // for expiry: a leader cut off from the majority never confirms
}

type readResult struct {
	id    uint64
	index uint64
	err   error
}

// Read errors. In both cases the read was not served; retrying is safe.
var (
	// ErrLeadershipLost: the leader stepped down before confirming the read.
	ErrLeadershipLost = errors.New("raft: leadership lost before the read was confirmed")
	// ErrReadTimeout: no majority acknowledged a round within
	// ElectionTimeoutMax. The leader is probably cut off; it may not know
	// yet that it has been replaced.
	ErrReadTimeout = errors.New("raft: could not confirm leadership in time")
)

// startRound begins a new heartbeat round: every AppendEntries sent from
// now on carries it, and its send time is remembered for the lease.
func (c *core) startRound() {
	c.readRound++
	c.roundSent[c.readRound%readRingSize] = roundStamp{round: c.readRound, at: c.now}
}

type roundStamp struct {
	round uint64
	at    time.Time
}

// requestReads registers reads; their results appear in takeReads.
func (c *core) requestReads(ids []uint64) {
	if c.role != Leader {
		for _, id := range ids {
			c.readsDone = append(c.readsDone, readResult{id: id, err: ErrNotLeader})
		}
		return
	}
	if c.cfg.LeaseReads && c.now.Before(c.leaseUntil) && c.currentTermCommitted() {
		// Within the lease no other leader can exist (see leaseDuration),
		// so leadership needs no fresh confirmation.
		for _, id := range ids {
			c.readsDone = append(c.readsDone, readResult{id: id, index: c.readPoint()})
		}
		return
	}
	if n := len(c.reads); c.cfg.MaxReadBatch > 1 && n > 0 && c.reads[n-1].round >= c.readRound && c.roundInFlight() {
		// ReadIndex batching: wait for the NEXT round, which starts when
		// this one returns (startDeferredRound) and then confirms everything
		// that queued meanwhile. It must be a later round: this one may have
		// been sent before these reads arrived.
		for _, id := range ids {
			c.reads = append(c.reads, pendingRead{id: id, round: c.readRound + 1, since: c.now})
		}
		return
	}
	c.confirmRound() // a new round, sent after these reads arrived
	for _, id := range ids {
		c.reads = append(c.reads, pendingRead{id: id, round: c.readRound, since: c.now})
	}
	c.checkReads() // a single-node cluster confirms immediately
}

// roundInFlight reports whether the latest round still awaits its majority.
// After a heartbeat interval it is presumed lost.
func (c *core) roundInFlight() bool {
	s := c.roundSent[c.readRound%readRingSize]
	return s.round == c.readRound && c.quorumRound() < c.readRound && c.now.Sub(s.at) < c.cfg.HeartbeatInterval
}

// startDeferredRound starts the round that reads are waiting for, once the
// one before it has returned. Leader only.
func (c *core) startDeferredRound() {
	if c.role != Leader || len(c.reads) == 0 || c.reads[len(c.reads)-1].round <= c.readRound || c.roundInFlight() {
		return
	}
	c.confirmRound()
	c.checkReads()
}

// confirmRound starts a heartbeat round for reads. A follower with entries
// outstanding gets an empty AppendEntries: confirming leadership needs no
// log data, and resending the entries would only delay the answer.
func (c *core) confirmRound() {
	c.startRound()
	for _, p := range c.peers {
		s, waiting := c.outstanding[p]
		if pr := c.progress(p); (pr == nil || !pr.replicating) && waiting && s.last > 0 &&
			c.now.Before(s.at.Add(c.cfg.RPCTimeout)) && c.nextIndex[p] > c.snapIndex {
			c.sendEntries(p, c.nextIndex[p]-1, c.nextIndex[p]-1)
			continue
		}
		c.forceAppend(p)
	}
}

// ackRound records that `from` acknowledged our leadership in this term
// for every round up to `round`.
func (c *core) ackRound(from NodeID, round uint64) {
	if round > c.ackedRound[from] {
		c.ackedRound[from] = round
		c.checkReads()
	}
}

// quorumRound is the highest round a majority (us included) has acked.
func (c *core) quorumRound() uint64 {
	rounds := make([]uint64, 0, len(c.conf.Members))
	for _, m := range c.conf.Members {
		switch {
		case m.Learner:
		case m.ID == c.id:
			rounds = append(rounds, c.readRound) // we always "ack" our own rounds
		default:
			rounds = append(rounds, c.ackedRound[m.ID])
		}
	}
	if len(rounds) == 0 {
		return 0
	}
	slices.Sort(rounds)
	slices.Reverse(rounds)
	return rounds[len(rounds)/2] // the majority-th highest
}

// readPoint is the read index handed to the state machine: commitIndex,
// moved back past trailing no-ops. No-ops are never delivered on ApplyCh
// and change nothing, so the state at commitIndex equals the state at the
// last delivered entry at or before it, and a state machine waiting for
// "applied >= index" only ever waits for an index it will actually see.
// (A new leader's commitIndex is very often its no-op.)
func (c *core) readPoint() uint64 {
	i := c.commitIndex
	for i > c.snapIndex && c.entry(i).Type != EntryNormal {
		i--
	}
	return i
}

func (c *core) currentTermCommitted() bool {
	// commitIndex may equal snapIndex (snapshot taken at the commit point);
	// termAt answers that from snapTerm.
	return c.commitIndex >= c.snapIndex && c.termAt(c.commitIndex) == c.currentTerm
}

// checkReads answers confirmed reads and renews the lease.
func (c *core) checkReads() {
	if c.role != Leader {
		return
	}
	q := c.quorumRound()
	if c.cfg.LeaseReads {
		if s := c.roundSent[q%readRingSize]; s.round == q && q >= c.leaseFloor && !s.at.IsZero() {
			if until := s.at.Add(c.cfg.leaseDuration()); until.After(c.leaseUntil) {
				c.leaseUntil = until
			}
		}
	}
	if len(c.reads) == 0 || !c.currentTermCommitted() {
		return // step 1: wait for a current-term commit (the no-op)
	}
	keep := c.reads[:0]
	for _, r := range c.reads {
		if r.round <= q {
			c.readsDone = append(c.readsDone, readResult{id: r.id, index: c.readPoint()})
		} else {
			keep = append(keep, r)
		}
	}
	c.reads = keep
}

// expireReads fails reads that waited longer than ElectionTimeoutMax.
// Called on the leader's heartbeat tick.
func (c *core) expireReads() {
	keep := c.reads[:0]
	for _, r := range c.reads {
		if c.now.Sub(r.since) >= c.cfg.ElectionTimeoutMax {
			c.readsDone = append(c.readsDone, readResult{id: r.id, err: ErrReadTimeout})
		} else {
			keep = append(keep, r)
		}
	}
	c.reads = keep
}

// dropReads fails every pending read: we are no longer the leader.
func (c *core) dropReads() {
	for _, r := range c.reads {
		c.readsDone = append(c.readsDone, readResult{id: r.id, err: ErrLeadershipLost})
	}
	c.reads = nil
	c.leaseUntil = time.Time{}
}

func (c *core) takeReads() []readResult {
	r := c.readsDone
	c.readsDone = nil
	return r
}

// voteFenced reports whether lease mode forbids granting a vote (or
// adopting a higher term) right now: we heard from a leader, or booted,
// less than ElectionTimeoutMin ago (thesis §4.2.3). This is what makes a
// leader's lease mean something: while it lasts, no follower helps elect
// a successor.
func (c *core) voteFenced() bool {
	return c.cfg.LeaseReads && c.role != Leader && c.now.Before(c.voteFence)
}
