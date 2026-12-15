// Package kv is the replicated key-value state machine.
//
// Writes and session registrations are Raft log entries. Reads use
// Replica.Read: Raft's ReadIndex confirms leadership, the replica waits
// until it has applied that index, then reads locally, with no log entry
// (thesis §6.4). A Replica consumes
// its node's ApplyMsg stream, applies each committed Command to the
// StateMachine in log order, and hands the result to the caller that
// proposed it, matched by a per-proposal nonce. If a different entry wins
// the caller's index (leadership changed), the caller gets ErrRetry.
//
// # Exactly-once writes: client sessions (thesis §6.3)
//
// A client registers a session (its ID is the registration entry's log
// index) and tags every write with (ClientID, Seq): Seq increases by one
// per new operation, and a retry of the same operation reuses it. The
// state machine keeps, per session, the last applied Seq and its Result:
//
//   - Seq == last: a retry of an operation already applied. Return the
//     cached Result; do not apply again.
//   - Seq < last: an old duplicate the client stopped waiting for. Refuse.
//   - Seq > last: new. Apply and cache.
//
// Why the cached Result and not just "skip": a retried CompareAndSwap
// re-evaluated after it took effect would report failure, and the client
// would act on a wrong answer. Dedup must replay the original answer.
//
// Sessions are evicted least-recently-active first, by log index, so all
// replicas evict the same ones. Session state is part of Snapshot/Restore:
// a replica restored from a snapshot must still recognize retries of
// operations applied before it.
//
// # Snapshots
//
// With ReplicaConfig.SnapshotBytes set, the Replica snapshots once that many
// bytes of log have been applied since the last snapshot: on the apply
// loop, so the bytes are exactly the state at the index it passes to
// raft.Node.Snapshot. Raft persists the snapshot before discarding any log,
// and replays it (ApplySnapshot) at the next start or to a lagging follower.
package kv
