package raft

// NodeID identifies a server in the cluster.
// The zero value None means "no server" (votedFor == null in Figure 2).
type NodeID string

// None is the zero NodeID: no vote cast, no known leader.
const None NodeID = ""

// EntryType distinguishes client commands from Raft-internal entries.
type EntryType uint8

const (
	// EntryNormal carries a client command; it is delivered to the state
	// machine as an ApplyMsg once committed.
	EntryNormal EntryType = iota
	// EntryNoop is appended by a newly elected leader at the start of its
	// term (§8) so that entries from earlier terms become committable
	// (§5.4.2 / Figure 8) and ReadIndex has a current-term commit point.
	// It is never delivered to the state machine.
	EntryNoop
	// EntryConfig holds a whole cluster configuration (membership.go). It
	// takes effect when appended and is never delivered to the state machine.
	EntryConfig
)

func (t EntryType) String() string {
	switch t {
	case EntryNormal:
		return "Normal"
	case EntryNoop:
		return "Noop"
	case EntryConfig:
		return "Config"
	default:
		return "Unknown"
	}
}

// LogEntry is one entry of the replicated log.
// Fig2/State: "log[]: log entries; each entry contains command for state
// machine, and term when entry was received by leader (first index is 1)".
type LogEntry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// Clone returns a deep copy of e.
func (e LogEntry) Clone() LogEntry {
	e.Data = cloneBytes(e.Data)
	return e
}

// CloneEntries deep-copies a slice of entries. A nil input yields nil.
func CloneEntries(in []LogEntry) []LogEntry {
	if in == nil {
		return nil
	}
	out := make([]LogEntry, len(in))
	for i := range in {
		out[i] = in[i].Clone()
	}
	return out
}

// RequestVoteArgs — Figure 2 "RequestVote RPC / Arguments".
type RequestVoteArgs struct {
	Term         uint64 // candidate's term
	CandidateID  NodeID // candidate requesting vote
	LastLogIndex uint64 // index of candidate's last log entry (§5.4)
	LastLogTerm  uint64 // term of candidate's last log entry (§5.4)

	// PreVote marks a pre-vote request (thesis §9.6, not in Figure 2):
	// "would you vote for me at Term?" Term is the candidate's currentTerm+1,
	// and neither side changes persistent state because of it.
	PreVote bool
}

// RequestVoteReply — Figure 2 "RequestVote RPC / Results".
type RequestVoteReply struct {
	Term        uint64 // currentTerm, for candidate to update itself
	VoteGranted bool   // true means candidate received vote
}

// AppendEntriesArgs — Figure 2 "AppendEntries RPC / Arguments".
type AppendEntriesArgs struct {
	Term         uint64     // leader's term
	LeaderID     NodeID     // so follower can redirect clients
	PrevLogIndex uint64     // index of log entry immediately preceding new ones
	PrevLogTerm  uint64     // term of PrevLogIndex entry
	Entries      []LogEntry // log entries to store (empty for heartbeat)
	LeaderCommit uint64     // leader's commitIndex

	// round is the leader's heartbeat round when it sent this (read.go).
	// Local bookkeeping only: transports do not carry it, and the leader
	// reads it from its own copy when the reply comes back.
	round uint64
}

// AppendEntriesReply — Figure 2 "AppendEntries RPC / Results", plus the
// fast-backtracking hint described at the end of §5.3 (not in Figure 2;
// it is an optimization and must not affect safety).
type AppendEntriesReply struct {
	Term    uint64 // currentTerm, for leader to update itself
	Success bool   // true if follower contained entry matching PrevLogIndex and PrevLogTerm

	// Set only when Success == false because of a log mismatch.
	// ConflictTerm == 0 means the follower's log is too short and
	// ConflictIndex is its last index + 1. Otherwise ConflictTerm is the
	// term of the follower's entry at PrevLogIndex and ConflictIndex is the
	// first index the follower stores for that term.
	ConflictIndex uint64
	ConflictTerm  uint64
}

// InstallSnapshotArgs — Figure 13 "InstallSnapshot RPC / Arguments".
// The core sends a snapshot in chunks of at most Config.SnapshotChunkSize,
// one RPC each, so no single message has to hold the whole state.
type InstallSnapshotArgs struct {
	Term              uint64 // leader's term
	LeaderID          NodeID // so follower can redirect clients
	LastIncludedIndex uint64 // the snapshot replaces all entries up through and including this index
	LastIncludedTerm  uint64 // term of LastIncludedIndex
	Offset            uint64 // byte offset where chunk is positioned in the snapshot file
	Data              []byte // raw bytes of the snapshot chunk, starting at offset
	Done              bool   // true if this is the last chunk
	// Config is the encoded configuration as of LastIncludedIndex (§4.1).
	Config []byte

	round uint64 // leader's heartbeat round (read.go); local only, like AppendEntriesArgs.round
}

// InstallSnapshotReply — Figure 13 "InstallSnapshot RPC / Results", plus
// two fields (not in Figure 13) that make chunk transfer self-correcting.
type InstallSnapshotReply struct {
	Term uint64 // currentTerm, for leader to update itself

	// NextOffset is the next byte the follower expects: past the chunk
	// just accepted, or what it already holds after a duplicate or a gap,
	// or 0 if it is not receiving this snapshot (e.g. it restarted).
	NextOffset uint64
	// Installed: the follower now holds the snapshot's state (it just
	// installed it, or its commitIndex already covered it). The leader
	// may continue with the entries after LastIncludedIndex.
	Installed bool
}

// Clone methods are nil-safe deep copies. Transports that do not serialize
// (the in-memory one) must clone so that sender and receiver never share
// memory — a real network never would, and sharing would hide data races.

// Clone returns a deep copy of a, or nil if a is nil.
func (a *RequestVoteArgs) Clone() *RequestVoteArgs {
	if a == nil {
		return nil
	}
	c := *a
	return &c
}

// Clone returns a deep copy of r, or nil if r is nil.
func (r *RequestVoteReply) Clone() *RequestVoteReply {
	if r == nil {
		return nil
	}
	c := *r
	return &c
}

// Clone returns a deep copy of a, or nil if a is nil.
func (a *AppendEntriesArgs) Clone() *AppendEntriesArgs {
	if a == nil {
		return nil
	}
	c := *a
	c.Entries = CloneEntries(a.Entries)
	return &c
}

// Clone returns a deep copy of r, or nil if r is nil.
func (r *AppendEntriesReply) Clone() *AppendEntriesReply {
	if r == nil {
		return nil
	}
	c := *r
	return &c
}

// Clone returns a deep copy of a, or nil if a is nil.
func (a *InstallSnapshotArgs) Clone() *InstallSnapshotArgs {
	if a == nil {
		return nil
	}
	c := *a
	c.Data = cloneBytes(a.Data)
	c.Config = cloneBytes(a.Config)
	return &c
}

// Clone returns a deep copy of r, or nil if r is nil.
func (r *InstallSnapshotReply) Clone() *InstallSnapshotReply {
	if r == nil {
		return nil
	}
	c := *r
	return &c
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append(make([]byte, 0, len(b)), b...)
}
