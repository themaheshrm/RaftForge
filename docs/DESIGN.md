# Design

## Figure 2, rule by rule

Where each rule of the [Raft paper](https://raft.github.io/raft.pdf)'s Figure 2
is implemented, as `file: function`. `c` is the consensus core.

### State

| Rule | Where |
|---|---|
| Persistent `currentTerm`, `votedFor` | `raft/core.go: persistState`; `storage/wal.go: Store.SaveState` |
| Persistent `log[]` | `raft/log.go: appendLocal`, `truncateFrom`; `storage/wal.go: Store.AppendLog`, `Store.TruncateLog` |
| Loaded on restart | `raft/core.go: newCore`; `storage/wal.go: Open` |
| Volatile `commitIndex`, `lastApplied` | `raft/core.go: setCommitIndex` |
| Leader `nextIndex[]`, `matchIndex[]` | `raft/core.go: becomeLeader`; `raft/membership.go: trackPeer` |

### AppendEntries, receiver

| Rule | Where |
|---|---|
| 1. Reject a term older than mine | `raft/core.go: handleAppendEntries` |
| 2. Reject if the log has no matching entry at `prevLogIndex` (with the conflict hint) | `raft/core.go: handleAppendEntries` |
| 3. Delete a conflicting entry and all after it | `raft/core.go: handleAppendEntries` → `raft/log.go: truncateFrom` |
| 4. Append new entries | `raft/core.go: handleAppendEntries` → `raft/log.go: appendLocal` |
| 5. Advance `commitIndex` to `min(leaderCommit, last new entry)` | `raft/core.go: handleAppendEntries` → `setCommitIndex` |

### RequestVote, receiver

| Rule | Where |
|---|---|
| 1. Reject a term older than mine | `raft/core.go: handleRequestVote` |
| 2. Vote once per term, only for a log at least as up to date | `raft/core.go: handleRequestVote`, `isUpToDate` |

### Rules for servers

| Rule | Where |
|---|---|
| All: apply up to `commitIndex` | `raft/core.go: setCommitIndex`; `raft/node.go: applier`; `kv/replica.go: applyLoop` |
| All: a higher term makes me a follower | `raft/core.go: maybeStepDown` |
| Followers: respond to RPCs | `raft/node.go: HandleRequestVote`, `HandleAppendEntries` |
| Followers: election timeout starts a campaign | `raft/core.go: tick`, `resetElectionTimer` |
| Candidates: new term, vote for self, request votes | `raft/core.go: startElection` |
| Candidates: a majority makes a leader | `raft/core.go: handleRequestVoteReply`, `becomeLeader` |
| Candidates: AppendEntries from a leader makes me a follower | `raft/core.go: handleAppendEntries` |
| Candidates: timeout starts a new election | `raft/core.go: tick` |
| Leaders: heartbeats on election and when idle | `raft/core.go: becomeLeader`, `broadcastAppend`, `tick` |
| Leaders: append client commands, answer after applying | `raft/core.go: proposeBatch`; `kv/replica.go: Do` |
| Leaders: send from `nextIndex`; on success advance, on failure back up | `raft/core.go: forceAppend`, `handleAppendEntriesReply` |
| Leaders: commit a current-term entry held by a majority | `raft/core.go: advanceCommitIndex` |

### Beyond Figure 2

| Feature | Where |
|---|---|
| PreVote (thesis §9.6) | `raft/core.go: startPreVote`, `handlePreVote` |
| InstallSnapshot (Figure 13) | `raft/snapshot.go: sendSnapshot`, `handleInstallSnapshot` |
| ReadIndex and leases (thesis §6.4) | `raft/read.go: requestReads`, `ackRound`, `checkReads` |
| Membership (thesis §4) | `raft/membership.go: changeMembership`, `setConfig`, `leaderActive` |
| Pipelining | `raft/pipeline.go: fillWindow` |
| Sessions (thesis §6.3) | `kv/state.go: Apply`, `evict`, `Snapshot` |

## Choices and tradeoffs

**A pure core driven by one event loop.** `raft/`'s core takes events and the
time, and leaves messages and applies in queues; `Node.run` does the I/O. A lint
rule bans clocks, randomness and network imports. *Gain:* the simulator runs
several cores in virtual time and replays a seed exactly, and no mutex guards
Raft state. *Cost:* the loop stops while it fsyncs.

**Persist before speak.** The loop releases replies and outgoing messages only
after what they depend on is durable. A storage error is fatal: carrying on
could break a promise already made.

**Group fsync.** The loop handles every input already queued, fsyncs once, then
releases everything. It costs no added delay when idle, and it was one of the two
largest throughput gains. The leader does not write its disk in parallel with
replication (thesis §10.2.1), which is the next thing to try.

**One AppendEntries outstanding per follower.** Without a window, every proposal
and reply re-sent the same entries and replication collapsed under load.
Entries proposed while one is in flight go together in the next. Pipelining
exists but is off: on loopback it showed no consistent gain.

**ReadIndex by default, leases optional.** ReadIndex costs a heartbeat round per
batch of reads and assumes nothing about clocks. Leases skip the round but are
only safe if clock drift stays within the configured bound.

**PreVote.** It stops a partitioned node from disrupting the cluster. It also
masks the forgotten-vote bug, so the chaos demonstration of that bug turns it
off.

**Single-server membership changes, not joint consensus.** Simpler, because old
and new majorities always overlap, but it needs the 2015 fix: a leader commits
an entry of its own term before changing the configuration.

**Own WAL.** One file of checksummed frames. A torn last frame is cut off on
recovery; damage before an intact frame is reported as corruption, not silently
dropped. The file is not preallocated, and it is rewritten at each snapshot.

**Sessions in the state machine.** Deduplication is replicated and snapshotted
like data, so a new leader still recognizes a retry. The table is bounded, so an
evicted client loses the guarantee and is told so.

**gRPC with two lanes per peer.** Heartbeats and votes never queue behind a
snapshot chunk. Queues are bounded and refuse work when full; Raft treats that
as a lost message.
