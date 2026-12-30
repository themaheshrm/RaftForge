package raft

import (
	"fmt"
	"maps"
	"slices"
	"time"
)

// Role is a server's state in Figure 2 (plus PreCandidate from thesis §9.6).
type Role uint8

// Roles.
const (
	Follower Role = iota
	// PreCandidate is running a pre-vote round (thesis §9.6). It has NOT
	// incremented its term; only Config.PreVote nodes enter this role.
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "Follower"
	case PreCandidate:
		return "PreCandidate"
	case Candidate:
		return "Candidate"
	case Leader:
		return "Leader"
	default:
		return fmt.Sprintf("Role(%d)", uint8(r))
	}
}

// sent is one outstanding message: when it went and the index of its last
// entry (0 for a snapshot chunk).
type sent struct {
	at   time.Time
	last uint64
}

// message is an outbound RPC request produced by the core. Exactly one
// payload field is set.
type message struct {
	to NodeID
	rv *RequestVoteArgs
	ae *AppendEntriesArgs
	is *InstallSnapshotArgs
}

// fatalError wraps a Storage failure. The core panics with it so that no
// reply or message based on unpersisted state can leave the node; the
// Node's event loop recovers it and stops (crash-stop, which Raft tolerates).
type fatalError struct{ err error }

func (f fatalError) Error() string { return "raft: fatal storage error: " + f.err.Error() }
func (f fatalError) Unwrap() error { return f.err }

// core is the Raft state machine: pure logic, no goroutines, no I/O except
// synchronous Storage writes. It is driven by exactly one goroutine (Node's
// event loop, or the test simulator). Every method assumes c.now has been
// set to the current time by the driver.
//
// Driver contract (this is what makes "persist before respond" hold):
//   - Persistent state is written to Storage synchronously inside handlers.
//   - The driver sends c.out and returns RPC replies only AFTER the handler
//     returns, so nothing leaves the node before it is durable.
type core struct {
	id    NodeID
	peers []NodeID // all other members, voters and learners (excludes id)
	cfg   *Config
	store Storage

	// Membership (membership.go): the latest configuration in the log, the
	// index of its entry, and the configuration as of snapIndex.
	conf      Configuration
	confIndex uint64
	snapConf  Configuration
	confDirty bool // conf changed since the driver last looked
	// Leader only.
	catchUp    map[NodeID]*catchUp
	lastAck    map[NodeID]time.Time // last reply in this term
	electedAt  time.Time
	leaseFloor uint64 // heartbeat rounds before this one do not renew the lease

	// Fig2 "Persistent state on all servers" (mirrored in Storage).
	currentTerm uint64
	votedFor    NodeID
	// log holds the entries after the snapshot: log[k].Index == snapIndex+1+k.
	log       []LogEntry
	snapIndex uint64 // LastIncludedIndex of the snapshot (0 if none)
	snapTerm  uint64
	snapData  []byte // the snapshot itself, for followers that need it
	logBytes  uint64 // approximate memory held by log (entrySize)

	// Snapshot transfer (snapshot.go): per follower on a leader, and the
	// one being received on a follower.
	snapSend map[NodeID]*snapTransfer
	incoming *incomingSnap
	// Flow control (leader): the outstanding entries or snapshot chunk to
	// each follower; absent if none.
	outstanding map[NodeID]sent
	// Pipelining (pipeline.go): per follower on a leader.
	pipe map[NodeID]*progress

	// Fig2 "Volatile state on all servers".
	commitIndex uint64 // highest log entry known to be committed
	lastApplied uint64 // highest log entry handed to the apply queue

	// Fig2 "Volatile state on leaders" (reinitialized after election).
	nextIndex  map[NodeID]uint64 // next log entry to send to each server
	matchIndex map[NodeID]uint64 // highest log entry known to be replicated on each server

	role   Role
	leader NodeID          // current leader as far as we know (None if unknown)
	votes  map[NodeID]bool // (pre-)candidate: servers that granted us a (pre-)vote

	now               time.Time
	electionDeadline  time.Time // followers / (pre-)candidates
	heartbeatDeadline time.Time // leaders
	lastLeaderContact time.Time // when we last accepted AppendEntries from the leader

	out     []message
	applies []ApplyMsg

	// Linearizable reads (read.go). readRound counts heartbeat rounds;
	// ackedRound is the latest round each peer acknowledged in this term.
	readRound  uint64
	roundSent  [readRingSize]roundStamp
	ackedRound map[NodeID]uint64
	reads      []pendingRead
	readsDone  []readResult
	leaseUntil time.Time // lease reads: no other leader can exist before this
	voteFence  time.Time // lease mode: grant no vote before this

	// Observability counters (Status); never read by the protocol.
	electionsStarted uint64
	electionsWon     uint64
	leaderChanges    uint64
	leaderSeenTerm   uint64 // the last term in which we learned a leader
}

func newCore(cfg *Config, st PersistentState, now time.Time) *core {
	c := &core{
		id:          cfg.ID,
		snapConf:    bootstrapConfig(cfg),
		cfg:         cfg,
		store:       cfg.Storage,
		currentTerm: st.HardState.CurrentTerm,
		votedFor:    st.HardState.VotedFor,
		log:         st.Entries,
		role:        Follower, // Fig2/Followers: servers start as followers (§5.2)
		now:         now,
	}
	for _, e := range c.log {
		c.logBytes += entrySize(e)
	}
	if s := st.Snapshot; s != nil {
		c.snapIndex, c.snapTerm, c.snapData = s.LastIncludedIndex, s.LastIncludedTerm, s.Data
		if len(s.Config) > 0 {
			c.snapConf = mustDecodeConfiguration(s.Config)
		}
		// Everything in the snapshot is committed and applied by definition.
		c.commitIndex, c.lastApplied = c.snapIndex, c.snapIndex
		// ApplyMsg rule 3: a new apply channel starts with the snapshot.
		c.applies = append(c.applies, ApplyMsg{Kind: ApplySnapshot, Index: s.LastIncludedIndex, Term: s.LastIncludedTerm, Snapshot: cloneBytes(s.Data)})
	}
	if cfg.LeaseReads {
		// We may have acked a leader just before crashing: refuse votes
		// for a minimum election timeout after boot, as if we just had.
		c.voteFence = now.Add(cfg.ElectionTimeoutMin)
	}
	c.reloadConfig()
	c.resetElectionTimer()
	return c
}

// ---- time ----------------------------------------------------------------

// nextDeadline is when the driver must call tick next.
func (c *core) nextDeadline() time.Time {
	if c.role == Leader {
		return c.heartbeatDeadline
	}
	return c.electionDeadline
}

// tick fires whichever timer is due.
func (c *core) tick() {
	if c.role == Leader {
		if !c.now.Before(c.heartbeatDeadline) {
			// Fig2/Leaders.1: "repeat during idle periods to prevent election timeouts (§5.2)"
			c.broadcastAppend()
		}
		c.expireReads()
		return
	}
	if !c.now.Before(c.electionDeadline) {
		// Fig2/Followers.2: "If election timeout elapses without receiving
		// AppendEntries RPC from current leader or granting vote to
		// candidate: convert to candidate."
		// Fig2/Candidates.4: "If election timeout elapses: start new election."
		if !c.mayCampaign() {
			c.resetElectionTimer() // a learner, or not (or no longer) a member
			return
		}
		if c.cfg.PreVote {
			c.startPreVote()
		} else {
			c.startElection()
		}
	}
}

func (c *core) resetElectionTimer() {
	c.electionDeadline = c.now.Add(c.cfg.randomElectionTimeout())
}

// ---- state transitions ----------------------------------------------------

// maybeStepDown applies Fig2/AllServers.2: "If RPC request or response
// contains term T > currentTerm: set currentTerm = T, convert to follower
// (§5.1)". It reports whether the term changed.
func (c *core) maybeStepDown(term uint64) bool {
	if term <= c.currentTerm {
		return false
	}
	c.currentTerm = term
	c.votedFor = None // a new term has no vote yet
	c.persistState()
	c.becomeFollower(None)
	return true
}

func (c *core) becomeFollower(leader NodeID) {
	wasLeader := c.role == Leader
	c.role = Follower
	c.leader = leader
	c.votes = nil
	c.nextIndex, c.matchIndex = nil, nil
	c.catchUp, c.lastAck = nil, nil
	if wasLeader {
		c.dropReads()
		c.snapSend, c.outstanding, c.pipe = nil, nil, nil // a deposed leader sends nothing more
		// Leaders run no election timer; arm one now. For (pre-)candidates
		// the running timer is kept: Fig2/Followers.2 resets it only on
		// AppendEntries from the leader or on granting a vote.
		c.resetElectionTimer()
	}
}

// startPreVote begins a pre-vote round (thesis §9.6). Unlike startElection
// it changes no persistent state: currentTerm stays put, so a node that
// cannot reach a majority never inflates its term.
func (c *core) startPreVote() {
	c.role = PreCandidate
	c.leader = None
	c.votes = map[NodeID]bool{c.id: true}
	c.resetElectionTimer()
	if c.hasQuorum() { // single-node cluster
		c.startElection()
		return
	}
	lastIndex, lastTerm := c.lastLog()
	for _, p := range c.peers {
		if !c.conf.IsVoter(p) {
			continue
		}
		c.send(message{to: p, rv: &RequestVoteArgs{
			Term:         c.currentTerm + 1, // the term we WOULD campaign in
			CandidateID:  c.id,
			LastLogIndex: lastIndex,
			LastLogTerm:  lastTerm,
			PreVote:      true,
		}})
	}
}

// startElection implements Fig2/Candidates.1: "On conversion to candidate,
// start election: increment currentTerm, vote for self, reset election
// timer, send RequestVote RPCs to all other servers."
func (c *core) startElection() {
	c.role = Candidate
	c.leader = None
	c.currentTerm++
	c.votedFor = c.id
	c.persistState() // durable BEFORE any RequestVote leaves (driver contract)
	c.electionsStarted++
	c.votes = map[NodeID]bool{c.id: true}
	c.resetElectionTimer()
	if c.hasQuorum() { // single-node cluster
		c.becomeLeader()
		return
	}
	lastIndex, lastTerm := c.lastLog()
	for _, p := range c.peers {
		if !c.conf.IsVoter(p) {
			continue
		}
		c.send(message{to: p, rv: &RequestVoteArgs{
			Term:         c.currentTerm,
			CandidateID:  c.id,
			LastLogIndex: lastIndex,
			LastLogTerm:  lastTerm,
		}})
	}
}

// becomeLeader implements Fig2/Candidates.2 ("If votes received from
// majority of servers: become leader") and Fig2/Leaders.1 ("Upon election:
// send initial empty AppendEntries RPCs (heartbeat) to each server").
func (c *core) becomeLeader() {
	c.role = Leader
	c.leader = c.id
	c.electionsWon++
	c.sawLeader()
	c.votes = nil
	// Fig2/State on leaders: nextIndex "initialized to leader last log
	// index + 1", matchIndex "initialized to 0".
	c.nextIndex = make(map[NodeID]uint64, len(c.peers))
	c.matchIndex = make(map[NodeID]uint64, len(c.peers))
	c.ackedRound = make(map[NodeID]uint64, len(c.peers))
	c.snapSend = map[NodeID]*snapTransfer{}
	c.pipe = map[NodeID]*progress{}
	c.outstanding = make(map[NodeID]sent, len(c.peers))
	c.catchUp = make(map[NodeID]*catchUp, len(c.peers))
	c.lastAck = make(map[NodeID]time.Time, len(c.peers))
	c.electedAt, c.leaseFloor = c.now, 0
	for _, p := range c.peers {
		c.trackPeer(p)
	}
	// §8: "each leader commit a blank no-op entry into the log at the start
	// of its term". Entries from earlier terms can only be committed
	// indirectly, by committing a current-term entry after them (§5.4.2);
	// the no-op makes that happen now rather than at the next client write.
	// The initial AppendEntries then carries the no-op instead of being empty.
	c.appendLocal(LogEntry{Index: c.lastIndex() + 1, Term: c.currentTerm, Type: EntryNoop})
	c.broadcastAppend()
	c.advanceCommitIndex() // single-node cluster commits immediately
}

// ---- client proposals -------------------------------------------------------

// propose appends a client command to the leader's log (Fig2/Leaders.2:
// "If command received from client: append entry to local log, respond
// after entry applied to state machine"). The response half is the KV
// layer's job: it waits for an ApplyMsg at (index, term).
func (c *core) propose(data []byte) (index, term uint64, ok bool) {
	return c.proposeBatch([][]byte{data})
}

// proposeBatch appends several commands with ONE durable AppendLog call
// (group commit: one fsync for the batch) and one AppendEntries per peer.
// The commands get consecutive indexes starting at first.
func (c *core) proposeBatch(cmds [][]byte) (first, term uint64, ok bool) {
	if c.role != Leader || len(cmds) == 0 {
		return 0, 0, false
	}
	first = c.lastIndex() + 1
	es := make([]LogEntry, len(cmds))
	for i, d := range cmds {
		es[i] = LogEntry{Index: first + uint64(i), Term: c.currentTerm, Type: EntryNormal, Data: cloneBytes(d)}
	}
	c.appendLocal(es...)
	for _, p := range c.peers {
		c.sendAppend(p)
	}
	c.advanceCommitIndex() // single-node cluster
	return first, c.currentTerm, true
}

// ---- RequestVote ----------------------------------------------------------

func (c *core) handleRequestVote(args *RequestVoteArgs) *RequestVoteReply {
	if args.PreVote {
		return c.handlePreVote(args)
	}
	if !c.conf.IsVoter(args.CandidateID) && c.leaderActive() {
		// §4.2.3: a removed server that does not know it was removed times
		// out and campaigns for ever. While there is a working leader, do
		// not let it push up our term. Voters are judged by Figure 2 alone,
		// and servers grant votes whether or not they are voters themselves
		// (§4.2.2): the candidate counts only its own voters.
		return &RequestVoteReply{Term: c.currentTerm}
	}
	if args.Term > c.currentTerm && c.voteFenced() {
		// Lease mode (thesis §4.2.3): we heard from a leader less than a
		// minimum election timeout ago, so it may hold a read lease.
		// Neither adopt the term nor vote. Ordinary Raft has no such rule,
		// which is why leases are opt-in.
		return &RequestVoteReply{Term: c.currentTerm}
	}
	c.maybeStepDown(args.Term) // Fig2/AllServers.2

	// Fig2/RequestVote.1: "Reply false if term < currentTerm (§5.1)"
	if args.Term < c.currentTerm {
		return &RequestVoteReply{Term: c.currentTerm}
	}

	// Fig2/RequestVote.2: "If votedFor is null or candidateId, and
	// candidate's log is at least as up-to-date as receiver's log, grant
	// vote (§5.2, §5.4)". At most one vote per term: votedFor is set and
	// persisted once, and only cleared by a term change.
	if (c.votedFor == None || c.votedFor == args.CandidateID) &&
		c.isUpToDate(args.LastLogIndex, args.LastLogTerm) {
		if c.votedFor == None {
			c.votedFor = args.CandidateID
			c.persistState() // durable before the reply is returned
		}
		// Fig2/Followers.2: granting a vote resets the election timer.
		c.resetElectionTimer()
		return &RequestVoteReply{Term: c.currentTerm, VoteGranted: true}
	}
	return &RequestVoteReply{Term: c.currentTerm}
}

// handlePreVote answers "would you vote for me if I started an election at
// args.Term?" (thesis §9.6). It is the one RPC that is EXEMPT from
// Fig2/AllServers.2: a pre-vote request carries a future term but must not
// change currentTerm, votedFor, or the election timer, or the pre-vote
// would cause the very disruption it exists to prevent.
func (c *core) handlePreVote(args *RequestVoteArgs) *RequestVoteReply {
	grant := args.Term > c.currentTerm &&
		c.isUpToDate(args.LastLogIndex, args.LastLogTerm) &&
		!c.leaderIsAlive()
	return &RequestVoteReply{Term: c.currentTerm, VoteGranted: grant}
}

// leaderIsAlive reports whether we believe a leader is currently active:
// we are the leader, or we accepted AppendEntries from one within the
// minimum election timeout. Such a server refuses pre-votes (§9.6).
func (c *core) leaderIsAlive() bool {
	if c.role == Leader {
		return true
	}
	return c.leader != None && c.now.Sub(c.lastLeaderContact) < c.cfg.ElectionTimeoutMin
}

func (c *core) handleRequestVoteReply(from NodeID, args *RequestVoteArgs, reply *RequestVoteReply) {
	if args.PreVote {
		// A granted pre-vote always has reply.Term < args.Term, i.e.
		// <= currentTerm. A higher term therefore means a rejection by a
		// server that is ahead of us: adopt its term so our next attempt
		// can succeed (this is a normal response, so Fig2/AllServers.2
		// applies again).
		if c.maybeStepDown(reply.Term) {
			return
		}
		// Ignore stale replies from an earlier round or role.
		if c.role != PreCandidate || args.Term != c.currentTerm+1 || !reply.VoteGranted {
			return
		}
		c.votes[from] = true
		if c.hasQuorum() {
			c.startElection()
		}
		return
	}

	if c.maybeStepDown(reply.Term) { // Fig2/AllServers.2
		return
	}
	// Ignore replies for an election we are no longer running.
	if c.role != Candidate || args.Term != c.currentTerm || !reply.VoteGranted {
		return
	}
	c.votes[from] = true
	if c.hasQuorum() {
		c.becomeLeader() // Fig2/Candidates.2
	}
}

// isUpToDate is §5.4.1: "If the logs have last entries with different
// terms, then the log with the later term is more up-to-date. If the logs
// end with the same term, then whichever log is longer is more up-to-date."
func (c *core) isUpToDate(lastIndex, lastTerm uint64) bool {
	myIndex, myTerm := c.lastLog()
	if lastTerm != myTerm {
		return lastTerm > myTerm
	}
	return lastIndex >= myIndex
}

// ---- AppendEntries: follower side ----------------------------------------------

func (c *core) handleAppendEntries(args *AppendEntriesArgs) *AppendEntriesReply {
	c.maybeStepDown(args.Term) // Fig2/AllServers.2

	// Fig2/AppendEntries.1: "Reply false if term < currentTerm (§5.1)".
	// The stale leader learns our term from the reply and steps down.
	if args.Term < c.currentTerm {
		return &AppendEntriesReply{Term: c.currentTerm}
	}

	// args.Term == currentTerm: the sender is THE leader of this term.
	if c.role == Leader {
		// Election Safety (§5.2): at most one leader per term. Reaching
		// here means that invariant is already broken; refuse to continue.
		panic(fmt.Sprintf("raft: %s is leader of term %d but got AppendEntries from %s for the same term",
			c.id, c.currentTerm, args.LeaderID))
	}
	// Fig2/Candidates.3: "If AppendEntries RPC received from new leader:
	// convert to follower" (also applies to pre-candidates).
	if c.role != Follower {
		c.becomeFollower(args.LeaderID)
	}
	c.leader = args.LeaderID
	c.sawLeader()
	c.lastLeaderContact = c.now
	c.voteFence = c.now.Add(c.cfg.ElectionTimeoutMin)
	// Fig2/Followers.2: AppendEntries from the current leader resets the
	// election timer.
	c.resetElectionTimer()

	prev := args.PrevLogIndex
	entries := args.Entries
	// Entries covered by our snapshot are committed, hence identical to the
	// leader's (Log Matching); treat that prefix as already matched.
	if prev < c.snapIndex {
		skip := c.snapIndex - prev
		if uint64(len(entries)) <= skip {
			return &AppendEntriesReply{Term: c.currentTerm, Success: true}
		}
		entries = entries[skip:]
		prev = c.snapIndex
	}

	// Fig2/AppendEntries.2: "Reply false if log doesn't contain an entry at
	// prevLogIndex whose term matches prevLogTerm (§5.3)". The Conflict*
	// fields let the leader skip a whole term per round trip (end of §5.3).
	last := c.lastIndex()
	if prev > last {
		// Our log is too short.
		return &AppendEntriesReply{Term: c.currentTerm, ConflictIndex: last + 1}
	}
	// prev == snapIndex always matches: snapshotted entries are committed.
	if prev > c.snapIndex {
		if t := c.termAt(prev); t != args.PrevLogTerm {
			// Report our conflicting term and its first index.
			first := prev
			for first-1 > c.snapIndex && c.termAt(first-1) == t {
				first--
			}
			return &AppendEntriesReply{Term: c.currentTerm, ConflictTerm: t, ConflictIndex: first}
		}
	}

	// Fig2/AppendEntries.3: "If an existing entry conflicts with a new one
	// (same index but different terms), delete the existing entry and all
	// that follow it (§5.3)".
	// Fig2/AppendEntries.4: "Append any new entries not already in the log".
	// Only a real conflict truncates: a delayed AppendEntries carrying a
	// prefix of what we already have must not cut off later entries.
	for i, e := range entries {
		if e.Index > c.lastIndex() {
			c.appendLocal(entries[i:]...)
			break
		}
		if c.termAt(e.Index) != e.Term {
			c.truncateFrom(e.Index)
			c.appendLocal(entries[i:]...)
			break
		}
	}

	// Fig2/AppendEntries.5: "If leaderCommit > commitIndex, set commitIndex =
	// min(leaderCommit, index of last new entry)". "Last new entry" is the
	// last one THIS RPC vouched for, not our last index: entries after it
	// may be stale leftovers from an old term.
	lastNew := args.PrevLogIndex + uint64(len(args.Entries))
	if args.LeaderCommit > c.commitIndex {
		c.setCommitIndex(min(args.LeaderCommit, lastNew))
	}
	return &AppendEntriesReply{Term: c.currentTerm, Success: true}
}

// ---- AppendEntries: leader side ---------------------------------------------------

// broadcastAppend sends AppendEntries to every peer: entries from its
// nextIndex if it is behind, an empty heartbeat otherwise. It always sends,
// whatever is outstanding: heartbeats keep followers' timers reset, carry
// read rounds, and retransmit whatever was lost.
func (c *core) broadcastAppend() {
	c.startRound()
	for _, p := range c.peers {
		c.forceAppend(p)
	}
	c.heartbeatDeadline = c.now.Add(c.cfg.HeartbeatInterval)
}

// sendAppend sends `to` what it needs next, unless a message to it is
// still outstanding: then the entries go out when its reply arrives
// (handleAppendEntriesReply calls back here), batched with whatever else
// was proposed meanwhile. Without this window, every proposal and every
// reply under load spawns another RPC that carries the same entries again,
// replies queue up faster than the leader drains them, and replication
// collapses. An outstanding message is presumed lost after RPCTimeout.
func (c *core) sendAppend(to NodeID) {
	if pr := c.progress(to); pr != nil && pr.replicating {
		c.fillWindow(to, pr)
		return
	}
	if s, ok := c.outstanding[to]; ok && c.now.Before(s.at.Add(c.cfg.RPCTimeout)) {
		return
	}
	c.forceAppend(to)
}

// replied marks the outstanding message to `from` as answered.
func (c *core) replied(from NodeID) { delete(c.outstanding, from) }

// sendAppend implements Fig2/Leaders.3: "If last log index ≥ nextIndex for
// a follower: send AppendEntries RPC with log entries starting at nextIndex".
func (c *core) forceAppend(to NodeID) {
	if pr := c.progress(to); pr != nil && pr.replicating {
		c.fillWindow(to, pr)
		if pr.replicating {
			c.sendHeartbeat(to)
		}
		return
	}
	if c.outstanding == nil {
		c.outstanding = map[NodeID]sent{}
	}
	next := c.nextIndex[to]
	prev := next - 1
	if prev < c.snapIndex {
		// The entries this follower needs were compacted (§7): send the
		// snapshot instead.
		c.outstanding[to] = sent{at: c.now}
		c.sendSnapshot(to)
		return
	}
	delete(c.snapSend, to) // caught up by entries (e.g. after a reset)
	end := min(c.lastIndex(), prev+uint64(c.cfg.MaxEntriesPerAppend))
	if s, ok := c.outstanding[to]; ok && s.last > prev && s.last <= c.lastIndex() && c.now.Before(s.at.Add(c.cfg.RPCTimeout)) {
		// A heartbeat or read round while entries are outstanding
		// retransmits exactly those. Sending more would move the range the
		// window is waiting for, and it might never be released.
		end = s.last
	} else if end > prev {
		c.outstanding[to] = sent{at: c.now, last: end}
	} else {
		delete(c.outstanding, to) // nothing to wait for
	}
	c.sendEntries(to, prev, end)
}

// sendEntries sends (prev, end] to `to`; end == prev is a heartbeat.
func (c *core) sendEntries(to NodeID, prev, end uint64) {
	c.send(message{to: to, ae: &AppendEntriesArgs{
		Term:         c.currentTerm,
		LeaderID:     c.id,
		PrevLogIndex: prev,
		PrevLogTerm:  c.termAt(prev),
		// Cloned: c.log's backing array is reused after truncation, and the
		// message is read by a sender goroutine after this call returns.
		Entries:      CloneEntries(c.slice(prev+1, end)),
		LeaderCommit: c.commitIndex,
		round:        c.readRound,
	}})
}

func (c *core) handleAppendEntriesReply(from NodeID, args *AppendEntriesArgs, reply *AppendEntriesReply) {
	if c.maybeStepDown(reply.Term) { // Fig2/AllServers.2
		return
	}
	if c.role != Leader || args.Term != c.currentTerm {
		return // reply to a previous term's leadership
	}
	if _, ok := c.nextIndex[from]; !ok {
		return // removed since we sent to it
	}
	c.lastAck[from] = c.now
	defer c.startDeferredRound() // after nextIndex etc. are up to date
	// Any reply in our term, success or not, shows `from` still accepted
	// us as leader when it handled a message sent in args.round.
	c.ackRound(from, args.round)

	if reply.Success {
		// Fig2/Leaders.3: "If successful: update nextIndex and matchIndex for
		// follower (§5.3)". max(): replies can arrive out of order, and a
		// stale success must never move matchIndex backwards.
		match := args.PrevLogIndex + uint64(len(args.Entries))
		c.matchIndex[from] = max(c.matchIndex[from], match)
		c.nextIndex[from] = max(c.nextIndex[from], match+1)
		// Only a reply that covers what was sent releases the window: not a
		// heartbeat's, nor a late duplicate's.
		if s, ok := c.outstanding[from]; ok && match >= s.last {
			c.replied(from)
		}
		if pr := c.progress(from); pr != nil {
			if _, waiting := c.outstanding[from]; pr.replicating || !waiting {
				pr.ack(c.matchIndex[from])
			}
		}
		c.advanceCatchUp(from)
		c.advanceCommitIndex()
		if c.role == Leader && c.nextIndex[from] <= c.lastIndex() {
			c.sendAppend(from) // more to send: don't wait for the heartbeat
		}
		return
	}

	// Fig2/Leaders.3: "If AppendEntries fails because of log inconsistency:
	// decrement nextIndex and retry (§5.3)". Ignore failures that answer an
	// older probe than the one nextIndex reflects now. While pipelining,
	// nextIndex is ahead of every message in flight, so there a failure is
	// old only if it probed at or below matchIndex.
	pr := c.progress(from)
	if pr != nil && pr.replicating {
		if args.PrevLogIndex <= c.matchIndex[from] {
			return
		}
		pr.stop() // something was lost or reordered: back to one at a time
	} else if args.PrevLogIndex+1 != c.nextIndex[from] {
		return
	}
	// Fast backtracking (§5.3, last paragraphs): skip the whole conflicting
	// term. If we have entries of ConflictTerm, resume after our last one;
	// otherwise resume at the follower's first entry of that term.
	next := reply.ConflictIndex
	if reply.ConflictTerm != 0 {
		if idx, ok := c.lastIndexOfTerm(reply.ConflictTerm); ok {
			next = idx + 1
		}
	}
	// Always make progress (strictly below the failed probe) and never go
	// below what the follower is known to hold.
	next = min(next, args.PrevLogIndex)
	next = max(next, c.matchIndex[from]+1, 1)
	c.nextIndex[from] = next
	c.replied(from) // whatever was outstanding does not fit either
	c.sendAppend(from)
}

// advanceCommitIndex implements Fig2/Leaders.4: "If there exists an N such
// that N > commitIndex, a majority of matchIndex[i] ≥ N, and log[N].term ==
// currentTerm: set commitIndex = N (§5.3, §5.4)".
//
// The `log[N].term == currentTerm` condition is the Figure 8 rule: a leader
// never commits an entry from an earlier term by counting replicas, because
// a server with a newer-term entry at that index could still be elected
// and overwrite it. Earlier-term entries are committed indirectly, by Log
// Matching, once a current-term entry after them is.
func (c *core) advanceCommitIndex() {
	for n := c.lastIndex(); n > c.commitIndex; n-- {
		if c.termAt(n) != c.currentTerm && !bugOn(BugCommitOldTerm) {
			return // terms only decrease going back; nothing older qualifies
		}
		// Voters only. That includes ourselves only if we are one: a leader
		// removing itself commits the change without counting itself.
		if c.majority(func(id NodeID) bool { return id == c.id || c.matchIndex[id] >= n }) {
			c.setCommitIndex(n)
			c.stepDownIfRemoved()
			return
		}
	}
}

// setCommitIndex raises commitIndex (it never decreases) and queues newly
// committed entries for the state machine. Fig2/AllServers.1: "If
// commitIndex > lastApplied: increment lastApplied, apply log[lastApplied]
// to state machine (§5.3)".
func (c *core) setCommitIndex(n uint64) {
	if n <= c.commitIndex {
		return
	}
	if n > c.lastIndex() {
		panic(fmt.Sprintf("raft: %s commitIndex %d beyond last index %d", c.id, n, c.lastIndex()))
	}
	c.commitIndex = n
	for c.lastApplied < c.commitIndex {
		c.lastApplied++
		e := c.entry(c.lastApplied)
		if e.Type != EntryNormal {
			continue // no-ops are not delivered (ApplyMsg contract rule 2)
		}
		c.applies = append(c.applies, ApplyMsg{
			Kind: ApplyCommand, Index: e.Index, Term: e.Term, Command: cloneBytes(e.Data),
		})
	}
	c.checkReads() // reads may have been waiting for a current-term commit
}

// ---- log helpers ------------------------------------------------------------

// ---- misc ---------------------------------------------------------------

func (c *core) send(m message) { c.out = append(c.out, m) }

// takeOutbox returns and clears the pending outbound messages.
func (c *core) takeOutbox() []message {
	out := c.out
	c.out = nil
	return out
}

// takeApplies returns and clears the committed entries awaiting delivery.
func (c *core) takeApplies() []ApplyMsg {
	a := c.applies
	c.applies = nil
	return a
}

func (c *core) hasQuorum() bool { return c.majority(func(id NodeID) bool { return c.votes[id] }) }

// persistState writes currentTerm and votedFor. Fig2: "Updated on stable
// storage before responding to RPCs".
func (c *core) persistState() {
	vote := c.votedFor
	if bugOn(BugForgetVote) {
		vote = None
	}
	if err := c.store.SaveState(c.currentTerm, vote); err != nil {
		panic(fatalError{err})
	}
}

// sawLeader counts a leader change the first time this node learns of a
// leader in a term: there is at most one leader per term (Election
// Safety), so every new leader comes with a new term.
func (c *core) sawLeader() {
	if c.leader != None && c.leaderSeenTerm < c.currentTerm {
		c.leaderSeenTerm = c.currentTerm
		c.leaderChanges++
	}
}

// Status is a point-in-time view of a node, for tests and observability.
type Status struct {
	ID          NodeID
	Role        Role
	Term        uint64
	Leader      NodeID
	VotedFor    NodeID
	LastIndex   uint64
	CommitIndex uint64
	LastApplied uint64
	// Snapshot and log size, for observability and memory tests.
	SnapshotIndex uint64
	LogEntries    int
	LogBytes      uint64
	// Match is the leader's matchIndex for each other server (nil unless
	// Role is Leader): how far each follower's log is known to agree.
	Match map[NodeID]uint64
	// Members is the configuration in force and ConfigIndex the index of
	// the entry (or snapshot) that set it.
	Members     []Member
	ConfigIndex uint64
	// Counters since this node started (they reset on restart):
	// elections it started (became Candidate), elections it won, and
	// leaders it has learned of, itself included.
	ElectionsStarted uint64
	ElectionsWon     uint64
	LeaderChanges    uint64
}

func (c *core) status() Status {
	s := Status{
		ID: c.id, Role: c.role, Term: c.currentTerm, Leader: c.leader, VotedFor: c.votedFor,
		LastIndex: c.lastIndex(), CommitIndex: c.commitIndex, LastApplied: c.lastApplied,
		SnapshotIndex: c.snapIndex, LogEntries: len(c.log), LogBytes: c.logBytes,
		ElectionsStarted: c.electionsStarted, ElectionsWon: c.electionsWon, LeaderChanges: c.leaderChanges,
		Members: slices.Clone(c.conf.Members), ConfigIndex: c.confIndex,
	}
	if c.role == Leader {
		s.Match = maps.Clone(c.matchIndex)
	}
	return s
}
