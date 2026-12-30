package raft

import (
	"errors"
	"fmt"
)

// ---- snapshots and InstallSnapshot (§7, Figure 13) ---------------------------
//
// The state machine decides WHEN to snapshot (kv does it when the log grows
// past a byte threshold) and hands Raft its serialized state at an index it
// has applied. Raft makes that durable, drops the covered log prefix, and
// keeps the bytes to send to followers that fall behind the new start of
// the log.
//
// Sending is chunked (Figure 13's offset/done): one chunk of at most
// Config.SnapshotChunkSize in flight per follower, the next sent when the
// previous is acknowledged, the current one resent on each heartbeat until
// it is. The reply carries the follower's next expected offset, so lost or
// duplicated chunks, and a follower that restarted mid-transfer (offset 0),
// all converge without guessing.

// ErrSnapshotAhead: the state machine asked for a snapshot at an index
// Raft has not delivered to it yet.
var ErrSnapshotAhead = errors.New("raft: snapshot index beyond lastApplied")

// snapTransfer is a leader's progress sending a snapshot to one follower.
// It keeps the snapshot it started with even if the leader compacts again
// meanwhile: every snapshot covers only committed entries, so an older one
// is still valid to install, and restarting on each new snapshot would
// starve a follower whose transfer takes longer than the snapshot interval.
type snapTransfer struct {
	index, term uint64 // LastIncludedIndex/Term of the snapshot being sent
	data        []byte
	config      []byte // the configuration as of index
	offset      uint64 // next byte to send
}

// incomingSnap is a follower's partially received snapshot.
type incomingSnap struct {
	index, term uint64
	leaderTerm  uint64 // the sender's term: chunks never mix across leaders
	buf         []byte
}

// takeSnapshot compacts the log through index, with data the state
// machine's state after applying it. Durable before the log shrinks.
func (c *core) takeSnapshot(index uint64, data []byte) error {
	if index <= c.snapIndex {
		return nil // an older or equal snapshot: nothing to do
	}
	if index > c.lastApplied {
		return fmt.Errorf("%w: %d > %d", ErrSnapshotAhead, index, c.lastApplied)
	}
	term := c.termAt(index)
	conf, _ := c.configAt(index)
	snap := Snapshot{LastIncludedIndex: index, LastIncludedTerm: term, Data: cloneBytes(data), Config: encodeConfiguration(conf)}
	if err := c.store.SaveSnapshot(snap); err != nil {
		panic(fatalError{err})
	}
	c.resetLog(index, term, c.entriesAfterSnapshot(index, term))
	c.snapData, c.snapConf = snap.Data, conf
	c.reloadConfig()
	return nil
}

// sendSnapshot sends follower `to` the current chunk of our snapshot.
// Called by sendAppend when the entries `to` needs were compacted.
func (c *core) sendSnapshot(to NodeID) {
	if c.snapSend == nil {
		c.snapSend = map[NodeID]*snapTransfer{}
	}
	tr := c.snapSend[to]
	if tr == nil {
		tr = &snapTransfer{index: c.snapIndex, term: c.snapTerm, data: c.snapData, config: encodeConfiguration(c.snapConf)}
		c.snapSend[to] = tr
	}
	end := min(tr.offset+uint64(c.cfg.SnapshotChunkSize), uint64(len(tr.data)))
	c.send(message{to: to, is: &InstallSnapshotArgs{
		Term:              c.currentTerm,
		LeaderID:          c.id,
		LastIncludedIndex: tr.index,
		LastIncludedTerm:  tr.term,
		Offset:            tr.offset,
		Data:              cloneBytes(tr.data[tr.offset:end]),
		Done:              end == uint64(len(tr.data)),
		Config:            tr.config,
		round:             c.readRound,
	}})
}

func (c *core) handleInstallSnapshotReply(from NodeID, args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	if c.maybeStepDown(reply.Term) { // Fig2/AllServers.2
		return
	}
	if c.role != Leader || args.Term != c.currentTerm {
		return
	}
	if _, ok := c.nextIndex[from]; !ok {
		return // removed since we sent to it
	}
	c.lastAck[from] = c.now
	defer c.startDeferredRound()
	c.ackRound(from, args.round) // a current-term reply confirms leadership
	c.replied(from)
	tr := c.snapSend[from]
	if tr == nil || tr.index != args.LastIncludedIndex {
		return // reply about a transfer we abandoned
	}
	if reply.Installed {
		delete(c.snapSend, from)
		c.matchIndex[from] = max(c.matchIndex[from], args.LastIncludedIndex)
		c.nextIndex[from] = max(c.nextIndex[from], args.LastIncludedIndex+1)
		c.advanceCatchUp(from)
		c.advanceCommitIndex()
		if c.role == Leader && c.nextIndex[from] <= c.lastIndex() {
			c.sendAppend(from) // continue with the entries after the snapshot
		}
		return
	}
	// The follower tells us where to continue: past this chunk normally,
	// or earlier (0 after a restart). Ignore replies to chunks already
	// superseded, so a duplicate cannot move us backwards needlessly.
	if args.Offset != tr.offset {
		return
	}
	tr.offset = min(reply.NextOffset, uint64(len(tr.data)))
	c.sendAppend(from) // the next chunk (or entries, if we moved on)
}

// handleInstallSnapshot is the receiver side of Figure 13.
func (c *core) handleInstallSnapshot(args *InstallSnapshotArgs) *InstallSnapshotReply {
	c.maybeStepDown(args.Term) // Fig2/AllServers.2
	// Fig13/InstallSnapshot.1: "Reply immediately if term < currentTerm".
	if args.Term < c.currentTerm {
		return &InstallSnapshotReply{Term: c.currentTerm}
	}
	// From the current leader: same bookkeeping as AppendEntries.
	if c.role == Leader {
		panic(fmt.Sprintf("raft: %s is leader of term %d but got InstallSnapshot from %s for the same term",
			c.id, c.currentTerm, args.LeaderID))
	}
	if c.role != Follower {
		c.becomeFollower(args.LeaderID)
	}
	c.leader = args.LeaderID
	c.sawLeader()
	c.lastLeaderContact = c.now
	c.voteFence = c.now.Add(c.cfg.ElectionTimeoutMin)
	c.resetElectionTimer()

	// Everything up to commitIndex is already ours (and maybe applied):
	// installing an older snapshot would roll the state machine back.
	if args.LastIncludedIndex <= c.commitIndex {
		c.incoming = nil
		return &InstallSnapshotReply{Term: c.currentTerm, Installed: true}
	}

	// Fig13/InstallSnapshot.2: "Create new snapshot file if first chunk
	// (offset is 0)". Any other snapshot in progress is abandoned.
	in := c.incoming
	if args.Offset == 0 {
		in = &incomingSnap{index: args.LastIncludedIndex, term: args.LastIncludedTerm, leaderTerm: args.Term}
		c.incoming = in
	}
	if in == nil || in.index != args.LastIncludedIndex || in.term != args.LastIncludedTerm || in.leaderTerm != args.Term {
		// A middle chunk of a snapshot we are not receiving (we restarted,
		// or the leader moved to a newer snapshot): start over.
		return &InstallSnapshotReply{Term: c.currentTerm, NextOffset: 0}
	}
	if args.Offset != uint64(len(in.buf)) {
		// A duplicate or a gap: tell the leader what we have.
		return &InstallSnapshotReply{Term: c.currentTerm, NextOffset: uint64(len(in.buf))}
	}
	// Fig13/InstallSnapshot.3: "Write data into snapshot file at given offset".
	in.buf = append(in.buf, args.Data...)
	// Fig13/InstallSnapshot.4: "Reply and wait for more data chunks if done is false".
	if !args.Done {
		return &InstallSnapshotReply{Term: c.currentTerm, NextOffset: uint64(len(in.buf))}
	}

	// Fig13/InstallSnapshot.5: "Save snapshot file, discard any existing or
	// partial snapshot with a smaller index". Storage applies rules 6–7 to
	// the stored log itself, after the snapshot is durable.
	conf := c.snapConf
	if len(args.Config) > 0 {
		conf = mustDecodeConfiguration(args.Config)
	}
	snap := Snapshot{LastIncludedIndex: in.index, LastIncludedTerm: in.term, Data: in.buf, Config: encodeConfiguration(conf)}
	if err := c.store.SaveSnapshot(snap); err != nil {
		panic(fatalError{err})
	}
	// Fig13/InstallSnapshot.6: "If existing log entry has same index and
	// term as snapshot's last included entry, retain log entries following
	// it and reply". 7: "Discard the entire log" otherwise.
	c.resetLog(in.index, in.term, c.entriesAfterSnapshot(in.index, in.term))
	c.snapData, c.snapConf = in.buf, conf
	c.reloadConfig()
	c.incoming = nil
	// Fig13/InstallSnapshot.8: "Reset state machine using snapshot contents".
	c.commitIndex = max(c.commitIndex, in.index)
	c.lastApplied = in.index
	c.applies = append(c.applies, ApplyMsg{Kind: ApplySnapshot, Index: in.index, Term: in.term, Snapshot: cloneBytes(in.buf)})
	return &InstallSnapshotReply{Term: c.currentTerm, Installed: true, NextOffset: uint64(len(in.buf))}
}
