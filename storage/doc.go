// Package storage implements raft.Storage durably: a write-ahead log (WAL)
// plus a snapshot file, both in one directory.
//
// # What must be persistent, and why (Figure 2)
//
// Figure 2 lists three fields as "Persistent state on all servers (updated
// on stable storage before responding to RPCs)". Each one protects a
// different safety property, and each must be durable BEFORE the reply,
// or the vote or the AppendEntries acknowledgement that relies on it,
// leaves the server:
//
//   - currentTerm. Terms are Raft's logical clock, and a server must never
//     go back in time. A restarted server that forgot its term (say it
//     fell back from 5 to 3) would again obey a deposed term-3 leader that
//     it had already rejected. That leader's AppendEntries can conflict
//     with entries this server acknowledged to the term-5 leader, so it
//     truncates and overwrites them, and those may have been counted
//     toward a commit. It could also vote again in term 4 or 5, where it
//     may already have voted, which is the failure described next.
//
//   - votedFor. Election Safety ("at most one leader per term", §5.2)
//     holds only because every server votes at most once per term. What
//     breaks if votedFor is not fsynced: b votes for a in term 1 and
//     replies, then crashes before the vote reaches disk. It restarts in
//     term 1 with votedFor = null and votes for c in term 1. a and c are
//     both leaders of term 1. Each can now commit a DIFFERENT entry at the
//     same index with the SAME term (both are "term 1"). Log Matching
//     assumes (index, term) identifies an entry, so followers accept both
//     and no later check can tell them apart. Two state machines apply
//     different commands at one index: State Machine Safety is gone, and
//     silently. raft.TestLostVoteElectsTwoLeadersInOneTerm runs exactly this
//     script. Persisting term and vote together in one record (SaveState)
//     also rules out the torn variant "new term on disk, old vote not".
//
//   - log[]. A follower's "success" reply to AppendEntries is a promise that
//     the entries are stored. The leader counts that promise toward a
//     majority and commits (§5.3). If the follower then loses the entries
//     in a crash, a committed entry may now sit on only a minority. A new
//     leader can be elected without it (the up-to-date check in §5.4.1
//     only sees what survived) and overwrite it: Leader Completeness, and
//     with it durability of committed entries, is broken.
//
// The volatile state (commitIndex, lastApplied, nextIndex[], matchIndex[])
// can be rebuilt after a restart: commitIndex from the leader's next
// AppendEntries, the state machine by replaying the log (or from a
// snapshot, which is persistent too: Figure 13).
//
// The raft core keeps the ordering half of the rule: it calls Storage
// synchronously inside each handler and only sends messages after the
// handler returns (see raft/core.go). This package keeps the durability
// half: when a method returns nil, the data is fsynced.
//
// # On-disk format
//
//	dir/wal        append-only sequence of frames
//	dir/snapshot   one frame; replaced atomically (write .tmp, fsync, rename, fsync dir)
//
// A frame is a 12-byte header (payload length, CRC-32C of the payload,
// CRC-32C of the first 8 header bytes) followed by the payload: one record
// (SaveState's term+vote, AppendLog's entries, TruncateLog's index, or the
// base index a rewritten WAL starts from). Every mutating Storage call
// writes exactly one frame with one write and then one fsync, so a crash
// can damage only the last frame, the one whose call never returned.
//
// # Recovery
//
// Open replays the WAL. At the first frame that does not read back intact
// it looks for any intact frame after it:
//
//   - none: a torn tail write. Those bytes belong to a call that never
//     returned, so nothing acknowledged is lost by cutting them off. Open
//     truncates the file there and fsyncs before accepting new writes.
//   - one exists: the damaged frame had been fsynced (a later write
//     followed it), so this is corruption of acknowledged state. Open
//     returns ErrCorrupt and refuses to start; dropping it silently could
//     break the promises above.
//
// The rule can be fooled only towards refusing to start, never towards
// silently losing data, with one exception no checksum scheme can cover:
// if the media corrupts the LAST frame after it was fsynced, it looks
// exactly like a torn write and is dropped.
//
// SaveSnapshot writes the snapshot file first, then rewrites the WAL
// without the covered entries. If it crashes in between, Open sees a
// snapshot newer than the WAL, drops the covered entries by the
// Figure 13 rule, and finishes the rewrite before accepting writes.
//
// # Failure model
//
// After a failed write or fsync the Store is permanently failed and every
// later call returns the error. A failed fsync may have dropped the dirty
// pages, and a retried fsync can report success anyway (PostgreSQL
// "fsyncgate", 2018), so the only safe recovery is a restart, which
// re-reads what actually reached the disk. raft treats any Storage error
// as fatal and stops the node, which is what makes that restart happen.
//
// # Throughput: group commit
//
// An fsync costs about 0.4–1.5 ms on the disks this was measured on, and
// one is paid per Storage call, not per entry. So the lever is entries per
// call: raft.Node batches every proposal queued while the loop was busy
// into one AppendLog (Config.MaxProposalBatch), and followers already get
// many entries per AppendEntries. See bench_test.go and the README.
package storage
