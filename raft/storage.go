package raft

// HardState is Figure 2's "Persistent state on all servers" minus the log.
type HardState struct {
	CurrentTerm uint64 // latest term server has seen (initialized to 0, increases monotonically)
	VotedFor    NodeID // candidateId that received vote in current term (None if none)
}

// Snapshot is a state-machine snapshot plus the log position it covers (§7).
type Snapshot struct {
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Data              []byte
	// Config is the encoded configuration as of LastIncludedIndex. Empty in
	// snapshots written before membership changes existed.
	Config []byte
}

// PersistentState is everything Load returns after a restart.
type PersistentState struct {
	HardState HardState
	// Snapshot is nil if no snapshot has been saved.
	Snapshot *Snapshot
	// Entries are the log entries after Snapshot.LastIncludedIndex (or after
	// index 0 if there is no snapshot), with contiguous ascending indexes.
	Entries []LogEntry
}

// Storage makes Raft's persistent state durable. Implementations:
// storage (WAL + snapshot files) and an in-memory one for tests.
//
// Contract:
//   - Every mutating method is durable (fsynced) when it returns nil.
//     Fig2/AllServers: "Updated on stable storage before responding to RPCs";
//     Raft relies on this ordering for Election Safety and Leader Completeness.
//   - Called only from the Raft event loop, so it need not be safe for
//     concurrent use, and calls are never interleaved.
//   - A non-nil error is fatal to the node: Raft stops rather than continue
//     with in-memory state that disk does not reflect.
//   - Implementations must copy any slices they keep; the caller may reuse
//     its buffers after the call returns.
type Storage interface {
	// SaveState persists currentTerm and votedFor atomically.
	SaveState(term uint64, votedFor NodeID) error

	// AppendLog appends entries to the end of the stored log. entries[0].Index
	// must equal lastIndex+1, where lastIndex is the last stored index (or the
	// snapshot's LastIncludedIndex if the log is empty).
	AppendLog(entries []LogEntry) error

	// TruncateLog deletes every stored entry with Index >= from (a suffix).
	// Fig2/AppendEntries.3: "If an existing entry conflicts with a new one
	// (same index but different terms), delete the existing entry and all
	// that follow it."
	TruncateLog(from uint64) error

	// SaveSnapshot durably stores snap and then discards stored entries with
	// Index <= snap.LastIncludedIndex. Entries after it are kept if present
	// (Fig13/InstallSnapshot.6); otherwise the whole log is discarded
	// (Fig13/InstallSnapshot.7). The snapshot must be durable before any
	// entry is discarded, so a crash in between loses nothing.
	SaveSnapshot(snap Snapshot) error

	// Load returns the persisted state; a fresh store returns the zero value.
	Load() (PersistentState, error)
}

// BatchStorage is a Storage that can make several appends durable with one
// fsync (Config.GroupSync).
type BatchStorage interface {
	Storage
	// BeginBatch lets AppendLog return before its entries are durable,
	// until the next Sync. Every other method still first makes pending
	// entries durable.
	BeginBatch()
	// Sync makes everything appended since BeginBatch durable and ends the
	// batch.
	Sync() error
}
