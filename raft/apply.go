package raft

// ApplyKind says what an ApplyMsg carries.
type ApplyKind uint8

const (
	// ApplyCommand delivers one committed client command.
	ApplyCommand ApplyKind = iota + 1
	// ApplySnapshot tells the state machine to replace its entire state.
	ApplySnapshot
)

// ApplyMsg is what Raft sends to the state machine on its apply channel.
//
// Channel contract (the node exposes it as `ApplyCh() <-chan ApplyMsg`):
//
//  1. Only committed entries are delivered. Fig2/AllServers: "If
//     commitIndex > lastApplied: increment lastApplied, apply
//     log[lastApplied] to state machine."
//  2. Index strictly increases across messages for the lifetime of the
//     channel. Gaps are allowed: EntryNoop entries are not delivered.
//  3. Each index is delivered at most once per channel. After a restart
//     the node has a NEW channel, which starts by replaying from the latest
//     snapshot (an ApplySnapshot message, if one exists) followed by
//     committed commands. The state machine must therefore be rebuilt from
//     what the channel delivers, not from memory it kept before the crash.
//  4. ApplySnapshot replaces ALL state-machine state with Snapshot. Every
//     later ApplyCommand has Index > that message's Index.
//  5. Delivery runs on a dedicated goroutine with a buffer; the Raft event
//     loop never blocks on the consumer. A consumer that stops reading
//     only stalls application of new entries, never elections or
//     replication.
//  6. The channel is closed when Stop returns. Committed entries the
//     consumer has not received by then are discarded (the consumer may
//     not be reading, and Stop must not wait for it); a restarted node
//     replays them, per rule 3.
//  7. The consumer owns the Command and Snapshot byte slices.
//  8. Term is the term of the entry (or LastIncludedTerm for a snapshot).
//     The KV layer compares it with the term returned by Propose to detect
//     that a different leader's entry was committed at that index.
type ApplyMsg struct {
	Kind  ApplyKind
	Index uint64
	Term  uint64

	Command  []byte // valid when Kind == ApplyCommand
	Snapshot []byte // valid when Kind == ApplySnapshot
}
