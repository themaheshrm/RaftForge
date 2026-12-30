package raft

import "time"

// ---- AppendEntries pipelining (thesis §10.2.1) ----
//
// With Config.MaxInflightAppends > 1 the leader does not wait for a reply
// before sending the next entries. Each follower is in one of two states:
//
//	probing      the leader does not know where the follower's log ends:
//	             one message at a time, nextIndex moves only on replies.
//	             This is exactly the behaviour without pipelining.
//	replicating  a probe succeeded: nextIndex advances as soon as entries
//	             are SENT, up to MaxInflightAppends messages unanswered.
//
// Nothing here affects safety. matchIndex, and so commitment, still moves
// only on successful replies, and a follower rejects entries that do not
// fit its log (Fig2/AppendEntries.2). A lost or reordered message shows up
// as such a rejection, or as a window that has not moved for RPCTimeout;
// either sends the follower back to probing from matchIndex+1.

type progress struct {
	replicating bool
	inflight    []inflight // oldest first
}

type inflight struct {
	last uint64 // index of the last entry sent
	at   time.Time
}

// progress is nil unless pipelining is on.
func (c *core) progress(p NodeID) *progress {
	if c.cfg.MaxInflightAppends <= 1 || c.pipe == nil {
		return nil
	}
	pr := c.pipe[p]
	if pr == nil {
		pr = &progress{}
		c.pipe[p] = pr
	}
	return pr
}

// ack records a successful reply: the follower's log matches through match.
// The first one starts replication.
func (pr *progress) ack(match uint64) {
	if !pr.replicating {
		pr.replicating = true
		return
	}
	n := 0
	for n < len(pr.inflight) && pr.inflight[n].last <= match {
		n++
	}
	pr.inflight = pr.inflight[n:]
}

// stop returns to probing.
func (pr *progress) stop() { pr.replicating, pr.inflight = false, nil }

// fillWindow sends a replicating follower as much as its window allows.
func (c *core) fillWindow(to NodeID, pr *progress) {
	if len(pr.inflight) > 0 && c.now.Sub(pr.inflight[0].at) >= c.cfg.RPCTimeout {
		pr.stop() // presumed lost
		c.nextIndex[to] = c.matchIndex[to] + 1
		c.forceAppend(to)
		return
	}
	for len(pr.inflight) < c.cfg.MaxInflightAppends && c.nextIndex[to] <= c.lastIndex() {
		prev := c.nextIndex[to] - 1
		if prev < c.snapIndex {
			pr.stop()
			c.forceAppend(to) // sends the snapshot
			return
		}
		end := min(c.lastIndex(), prev+uint64(c.cfg.MaxEntriesPerAppend))
		pr.inflight = append(pr.inflight, inflight{last: end, at: c.now})
		c.nextIndex[to] = end + 1
		c.sendEntries(to, prev, end)
	}
}

// sendHeartbeat sends an empty AppendEntries to a replicating follower. It
// probes at matchIndex, which the follower is known to hold: heartbeats
// travel apart from entries and would otherwise often overtake them and be
// rejected.
func (c *core) sendHeartbeat(to NodeID) {
	prev := c.matchIndex[to]
	if prev < c.snapIndex {
		prev = c.nextIndex[to] - 1
		if prev < c.snapIndex {
			c.pipe[to].stop()
			c.forceAppend(to)
			return
		}
	}
	c.sendEntries(to, prev, prev)
}
