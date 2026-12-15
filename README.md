# RaftForge

[![ci](https://github.com/themaheshrm/RaftForge/actions/workflows/ci.yml/badge.svg)](https://github.com/themaheshrm/RaftForge/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/go-1.26%2B-00ADD8?logo=go)

**raftkv** — a replicated, fault-tolerant, **linearizable** key-value store in Go,
built on a from-scratch implementation of the Raft consensus algorithm.
No `hashicorp/raft`, no `etcd/raft`: every rule of the
[extended Raft paper](https://raft.github.io/raft.pdf)'s Figure 2 maps to a line
of code, and the code cites the rule.

> **Status: Phase 6 of 8 complete — snapshots and log compaction.**
> Raft (election, replication, a checksummed fsynced WAL) drives a KV state
> machine with Put/Get/Delete/CAS and exactly-once writes through client
> sessions. Reads use ReadIndex: one heartbeat round to a majority, no log
> entry, and never a stale answer from a deposed leader. The state machine
> snapshots itself (data and sessions) as the log grows; Raft discards the
> covered log and brings lagging followers up to date with chunked
> `InstallSnapshot`, so memory stays flat over any number of operations.
> See the [roadmap](#roadmap).

---

## Contents

- [Why this project](#why-this-project)
- [Design principles](#design-principles)
- [Architecture](#architecture)
- [Repository layout](#repository-layout)
- [Getting started](#getting-started)
- [Testing](#testing)
- [The contracts](#the-contracts)
- [Client API](#client-api)
- [Roadmap](#roadmap)
- [References](#references)

## Why this project

Raft is famous for being "understandable", yet most real implementations hide
their correctness arguments inside thousands of lines of code. RaftForge aims to
be the opposite: small, deterministic and **auditable against the paper**:

- Each Figure 2 / Figure 13 rule appears in a comment next to the code that
  implements it (`// Fig2/RequestVote.2: ...`).
- Every phase ends with tests that pass under `go test -race -count=50`.
- Correctness is checked from the outside too: client histories are verified
  for linearizability with [Porcupine](https://github.com/anishathalye/porcupine).

## Design principles

| Principle | How it is enforced |
|---|---|
| **The consensus core is pure.** `raft/` knows nothing about networks, disks or the KV store. | `depguard` lint rule: `raft/` may not import `net`, `os`, gRPC, protobuf, `math/rand`, or any other package of this repo. |
| **Deterministic and testable.** Time, randomness and I/O are injected. | `forbidigo` lint rule: `time.Now`, `time.Sleep`, `time.After`, `rand.*` … are banned in `raft/` (except the one `RealClock` adapter). Tests drive a `FakeClock` and seeded RNG. |
| **One owner of Raft state.** A single event-loop goroutine owns all mutable state; no mutex guards it. | RPCs, replies, timer firings and proposals arrive as events. Outbound RPCs run on their own goroutines and report back, so the loop never blocks on I/O, and stale replies are re-checked against `currentTerm`. |
| **Persist before you speak.** | `Storage` methods are durable when they return; handlers reply only after persisting (Fig. 2 "Persistent state … updated on stable storage before responding to RPCs"). |
| **Assume the network lies.** | Transport errors mean *outcome unknown*. The in-memory network drops request and reply legs independently, so a handler can run while its caller sees a failure. |

## Architecture

```mermaid
flowchart LR
    C[client<br/>leader redirect + retry] -- gRPC KV API --> S

    subgraph Node["raftkv node"]
        S[server<br/>gRPC wiring] --> KV[kv<br/>state machine +<br/>session dedup]
        KV -- Propose --> R[raft<br/>event loop]
        R -- ApplyMsg --> KV
        R --> ST[(storage<br/>WAL + snapshots)]
        R <--> T[transport<br/>gRPC / in-memory]
    end

    T <-- Raft RPCs --> P1[peer]
    T <-- Raft RPCs --> P2[peer]
```

A write travels: **client → leader's KV server → `raft.Propose` → replicated to a
majority → committed → `ApplyMsg` → KV state machine → reply.** Duplicate
retries are detected with per-client sessions, so every write is applied
exactly once (§8 of the paper, §6.3 of Ongaro's thesis).

## Repository layout

```
raft/        consensus core: pure state machine (core), event loop (Node), contracts
transport/   raft.Transport implementations
  inmem/     simulated network for tests: drop, delay, reorder, partition
storage/     WAL + snapshot store                              (Phase 3)
kv/          state machine + client session dedup             (Phase 4)
server/      gRPC KV API wiring                               (Phase 4)
client/      Go client with leader redirect + retry           (Phase 4)
chaos/       fault-injection harness                          (Phase 7)
bench/       load generator                                   (Phase 7)
proto/       .proto files + generated Go code
  raftpb/    Raft RPCs
  kvpb/      client-facing KV API
```

## Getting started

### Prerequisites

- **Go 1.26+** (required by gRPC 1.86)
- **A C compiler** (`gcc`/`clang`) — the race detector needs cgo
- `make`, `curl`, `unzip`, `git`
- On **Windows**, work inside **WSL2**:
  `sudo apt-get install -y build-essential unzip`

`protoc` and `golangci-lint` are not needed up front — `make tools` downloads
pinned versions into `./bin`.

### Build and test

```sh
git clone https://github.com/themaheshrm/RaftForge.git
cd RaftForge

make test     # fast unit tests
make race     # the phase gate: go test -race -count=50 ./...
make lint     # golangci-lint (installs a pinned version on first run)
make ci       # everything CI runs
```

### All make targets

| Target | What it does |
|---|---|
| `make test` | `go test ./...` |
| `make race` | `go test -race -count=$(RACE_COUNT) ./...` (default 50) |
| `make lint` | golangci-lint v2 with the determinism / layering rules |
| `make vet` / `make fmt` | `go vet` / `go fmt` |
| `make proto` | regenerate Go code from `proto/*/*.proto` |
| `make proto-check` | fail if committed generated code is stale |
| `make tools` | download pinned `protoc` and `golangci-lint` into `./bin` |
| `make ci` | `proto-check lint vet race` |

Useful overrides: `make race PKG=./transport/... RACE_COUNT=200`.

## Testing

Raft is tested at two levels:

1. **Deterministic simulator** (`raft/sim_test.go`). The consensus logic is a
   pure `core` struct with no goroutines; the simulator drives several cores
   through virtual time with seeded delays, drops, partitions and crashes.
   Each seed replays exactly, and every safety property of Figure 3 —
   Election Safety, Log Matching, Leader Completeness, State Machine Safety —
   plus term monotonicity and "persisted state equals memory" is checked
   after **every event**. A failure names a seed that fails every time.
   The Figure 8 scenario is also scripted step by step
   (`raft/replication_core_test.go`), and the test fails if the
   current-term commit rule is removed.
2. **Integration tests** (`raft/node_test.go`). Real `Node` goroutines, the
   real clock, and the in-memory network below.

### Durability

`storage/` is a write-ahead log of CRC-32C-framed records plus an atomically
replaced snapshot file; [`storage/doc.go`](storage/doc.go) explains the
format, the recovery rule, and **why each Figure 2 field must be persistent**
(and what breaks if `votedFor` is not fsynced). The tests:

| Test | What it shows |
|---|---|
| `storage.TestRandomCrashesNeverLoseAcknowledgedWrites` | Random calls with crashes injected mid-write (torn, zero-padded, or complete-but-unacknowledged frames), at failed fsyncs, at every step of `SaveSnapshot`, and during recovery itself. After each recovery the state is exactly the last acknowledged one (or that plus the interrupted call, if its frame landed whole). |
| `storage.TestTornTailWriteIsRecovered` | A torn final write, cut at every byte or zero-filled, is detected, truncated away on disk, and the store keeps working. |
| `storage.TestMidLogCorruptionIsReported` | Damage *before* an intact frame is not a torn write, so `Open` refuses with `ErrCorrupt` instead of cutting off acknowledged data. |
| `storage.TestClusterCrashRestartNeverLosesCommittedEntries` | A 3-node cluster on real WAL stores under load; nodes are killed mid-write or abruptly and restarted from disk. Every command ever applied is, at the end, applied at the same index on every node and present in every WAL. |
| `raft.TestLostVoteElectsTwoLeadersInOneTerm` | Losing `votedFor` across a crash elects two leaders in one term, which then commit different commands at the same `(index, term)`. |
| `raft.TestProposalsAreGroupCommitted` | 64 concurrent proposals need 2 `AppendLog` calls, not 64; `MaxProposalBatch=1` turns batching off. |

#### Group commit: before and after

Every `Storage` call costs one fsync, whatever its size, so throughput is
set by entries per fsync. The leader therefore appends all proposals that
queued up during the previous fsync with one `AppendLog`
(`Config.MaxProposalBatch`, default 256). Measured with
`go test -run '^$' -bench . -benchtime 2000x ./storage/` (i5-13420H,
128-byte entries, ext4 under WSL2, median of 3):

| Benchmark | Setting | Throughput | Per entry |
|---|---|---|---|
| `WALAppend` | 1 entry / fsync | 699 entries/s | 1.43 ms |
| | 8 entries / fsync | 5,648 entries/s | 177 µs |
| | 64 entries / fsync | 38,244 entries/s | 26 µs |
| | 256 entries / fsync | 152,024 entries/s | 6.6 µs |
| `ClusterCommit` (3 nodes, 64 clients) | `MaxProposalBatch=1` (before) | 368 commits/s | 2.72 ms |
| | `MaxProposalBatch=256` (after) | 4,128 commits/s | 242 µs |

Group commit gives the cluster about **11×** more commits per second.
Batching also removes one AppendEntries per follower and one event-loop
round trip for each proposal: on tmpfs, where fsync is free, the gain is
still about 13×.

### The KV layer

Each write carries `(client_id, seq)`; the state machine caches the last
seq and its result per session, so a retried write gets the original
answer instead of a second application ([`kv/doc.go`](kv/doc.go)). The
end-to-end tests run real servers and clients over gRPC while a churn loop
keeps crashing the leader and an interceptor drops 10% of replies *after*
the write took effect, which is exactly the case where a retry is a
duplicate:

| Test | What it shows |
|---|---|
| `server.TestConcurrentClientsExactlyOnce` | 8 concurrent clients. Every replica applies exactly as many writes as clients issued distinct `(client_id, seq)` pairs, and the shared counter equals the increments clients saw succeed. Hundreds of retries per run are answered from the session cache. |
| `server.TestCASSequenceUnderLeaderChurn` | A single writer's chain `CAS(i → i+1)` reports success at every step, and 4 contending incrementers set each value 1..N exactly once. |
| `server.TestFollowerAnswersNotLeaderWithHint` | A follower returns `NOT_LEADER` with the leader's ID and applies nothing. |
| `kv.Test*` | Dedup returns the cached result, stale and unknown sessions are refused, CAS absent vs. empty, deterministic LRU eviction, snapshots carry sessions. |

With dedup disabled, both churn tests fail: replicas apply more writes
than clients issued, and a retried chain step reports "failed".

### Linearizable reads

`Get` is served with **ReadIndex** (thesis §6.4) instead of a log entry; the
reasoning is in [`raft/read.go`](raft/read.go):

1. The leader waits until an entry of its **current term** is committed.
   That is what the term-start **no-op** is for: a new leader holds every
   committed entry but may not *know* how far commitment went (the
   Figure 8 rule stops it from committing older-term entries by counting
   replicas), so until its no-op commits, its `commitIndex` can sit below a
   write the previous leader already acknowledged.
2. `readIndex := commitIndex`.
3. It sends a heartbeat round and waits for a majority to acknowledge a
   round **sent after the read arrived**: proof that no newer leader
   existed when the read began. One round serves every read queued behind it.
4. The state machine waits until it has applied `readIndex`, then reads
   locally.

**Leases** (`raft.Config.LeaseReads`, off by default) skip step 3 for
`ElectionTimeoutMin·(1−ρ)/(1+ρ)` after a confirmed round, and make
followers refuse votes for `ElectionTimeoutMin` after hearing from a leader
(thesis §4.2.3), so no successor can be elected during the lease. The catch
is time: the lease runs on the leader's clock and the vote fence on the
followers'. If the leader's clock runs slower than the bound ρ assumes
(a paused VM, a suspended host, a bad NTP slew), it keeps "holding" a lease
that has expired in real time, and serves stale reads while a new leader
commits writes. ReadIndex assumes nothing about clocks.

| Test | What it shows |
|---|---|
| `server.TestNoStaleReadFromDeposedLeader` | A leader cut off from the majority, still believing it leads, is asked for `x` after the new leader committed `x=2`. ReadIndex (with or without leases) and log reads refuse with `RETRY`; none returns the stale `x=1`. |
| `server.TestLocalReadsAreStale` | The same scenario with reads served from local state returns the stale `x=1`, so the test above would fail without ReadIndex. |
| `raft.TestReadIndexWaitsForNoop` | A new leader whose `commitIndex` lags behind an acknowledged write does not answer until its no-op commits. |
| `raft.TestReadIndexIgnoresAcksFromBeforeTheRead` | Acks of heartbeats sent before the read do not confirm it. |
| `raft.TestLeaseReadsNeedBoundedClockDrift` | Same partition, two leader clocks: an accurate one lets the lease expire (safe); a slow one serves a stale lease read. |

Breaking each rule on purpose (skip confirmation, skip the no-op wait,
count old acks) makes the matching test fail.

### Snapshots

When the log entries applied since the last snapshot pass
`server.Config.SnapshotBytes` (8 MiB by default), the KV replica serializes
its state (the map and every client session) at the index it has applied and
hands it to `raft.Node.Snapshot`. Raft writes the snapshot durably first
(temp file, fsync, rename, then the WAL rewritten without the covered
entries), and only then drops those entries from memory. A follower whose
next entry has been compacted away gets the snapshot instead, through
`InstallSnapshot` (Figure 13), in chunks of `SnapshotChunkSize` (64 KiB):

- one chunk in flight per follower; each reply says which offset the
  follower expects next, so lost, duplicated or reordered chunks and a
  follower restarting mid-transfer all converge without guessing;
- a transfer keeps the snapshot it started with even if the leader compacts
  again meanwhile (any committed snapshot is valid), so a large snapshot
  cannot be restarted forever; chunks are tied to the sending leader's
  term and never mix across leaders;
- the follower installs only when the last chunk arrives, keeps the log
  entries after the snapshot if they match it (Fig. 13 rule 6), otherwise
  discards its log (rule 7), and delivers `ApplySnapshot` to the state
  machine (rule 8). A snapshot no newer than its commit index is ignored,
  so the state machine never moves backwards.

After a snapshot the log no longer starts at index 1. All the offset
arithmetic (index to slice position, the snapshot point's term, ranges,
truncation, rules 6–7) lives in `raft/log.go` behind range-checked helpers
that panic on a stray index. `raft/log_test.go` tests each one at its
boundaries, with and without an offset.

Compaction exposed a replication flaw that only shows at high load. With no
limit on AppendEntries in flight, each proposal and each reply sent another
RPC carrying the same entries, and replies arrived faster than the leader
could drain them. With 256 writers, replication stopped completely. The
leader now keeps at most one AppendEntries or chunk outstanding per follower
outside heartbeats, so entries proposed meanwhile go out together when the
reply arrives. Throughput in the test below went from about 14k to 54–79k
ops/s.

| Test | What it shows |
|---|---|
| `server.TestFollowerOffline10kEntriesCatchesUpViaInstallSnapshot` | A follower is down for 10,000 writes while the others compact past its log. On restart it catches up through a multi-chunk snapshot and ends byte-identical to the leader, sessions included. |
| `raft.TestSimFollowerOffline10kEntriesCatchesUpViaInstallSnapshot` | The same scenario in the simulator, with and without 20% message loss, safety checked after every event. |
| `raft.TestSimSnapshotsUnderChaos` | A snapshot every 5 entries, 16-byte chunks, crashes, restarts and delays. Each installed snapshot must be exactly the committed prefix. |
| `storage.TestCrashDuringSnapshotWriteRecoversConsistentState` | Real stack on the WAL. The process dies inside the 1st or 4th snapshot, at each write step (including a half-written temp file). Every acknowledged write survives, sessions still deduplicate a retried request, and the node keeps working. |
| `server.TestMemoryStaysBoundedOver1MOps` | One million writes on a 3-node cluster (100k with `-short`). Every node's Raft log stays under ~1 MB and the live heap stays flat at ~5–13 MB. With compaction off, the log reaches 16 MB and the heap 110 MB after only 100k ops. |

Breaking any of these on purpose makes a test fail: reinstalling an older
snapshot, an off-by-one in the index-to-position helper, keeping a
conflicting suffix (rule 7), restarting a transfer on every new snapshot,
or turning compaction off.

### The in-memory network

Integration tests run on **`transport/inmem`**, a simulated network that
can misbehave on command — deterministically when seeded and driven by a
`FakeClock`:

```go
clk := raft.NewFakeClock(time.Unix(0, 0))
net := inmem.New(inmem.Options{Clock: clk, Seed: 42})
defer net.Close()

net.Register("a", nodeA)            // anything implementing raft.Handler
tr := net.Endpoint("a")             // the raft.Transport node "a" sends with

net.Partition([]raft.NodeID{"a", "b"}, []raft.NodeID{"c"}) // unlisted nodes are isolated
net.Cut("a", "b")                   // one-way fault: a→b lost, b→a requests run but replies are lost
net.Disconnect("c")                 // pull c's cable (Reconnect undoes it)
net.SetDropRate(0.1)                // per leg: request and reply drop independently
net.SetDelay(time.Millisecond, 5*time.Millisecond)
net.SetReorder(0.05, 20*time.Millisecond)
net.Heal()                          // remove partitions and cuts

stats := net.Stats(inmem.KindAppendEntries) // Sent / Delivered / Replied / Lost
```

Properties of the simulated network:

- **No shared memory.** Every request and reply is deep-copied, as a real
  wire would; aliasing bugs cannot hide in tests.
- **Mid-flight partitions.** Reachability is checked at send *and* delivery.
- **Realistic loss.** A lost message blocks until the caller's deadline, like a
  timeout. `Options{FailFast: true}` returns immediately for fast unit tests.
- **Restarts.** Re-`Register`ing an ID routes new messages to the new handler.

With a `FakeClock`, `clk.WaitForTimers(n)` blocks until `n` timers are pending,
so a test can wait for "the RPC is sitting in its delay" before calling
`clk.Advance(d)` — no sleeps, no flakes.

## The contracts

The Phase 0 interfaces live in `raft/` and are documented in place:

| Contract | File | Key guarantees |
|---|---|---|
| `Transport` / `Handler` | [`raft/transport.go`](raft/transport.go) | Concurrent-safe; callers always pass a deadline; an error means *outcome unknown*; handlers reply only after persisting. |
| `Storage` | [`raft/storage.go`](raft/storage.go) | `SaveState`, `AppendLog`, `TruncateLog`, `SaveSnapshot`, `Load`. Durable on return; called only from the event loop; any error is fatal; snapshot is durable before the log prefix is discarded. |
| `ApplyMsg` | [`raft/apply.go`](raft/apply.go) | Committed entries only; strictly increasing index (gaps for no-ops); new channel per restart replays from the latest snapshot; the event loop never blocks on the consumer. |
| `Config` | [`raft/config.go`](raft/config.go) | Randomized election timeout range, heartbeat interval, injected `Clock`/`Rand`/`Transport`/`Storage`. `Validate()` reports every problem at once. |
| `Clock` / `Rand` | [`raft/clock.go`](raft/clock.go) | Go 1.23 timer semantics (no stale fires after `Stop`/`Reset`); `*math/rand/v2.Rand` satisfies `Rand`. |

## Client API

Defined in [`proto/kvpb/kv.proto`](proto/kvpb/kv.proto). All operations are
linearizable.

| RPC | Semantics |
|---|---|
| `RegisterSession` | Returns a `client_id` (the log index of the registration entry). |
| `Get(key)` | Returns `found` and `value`. |
| `Put(session, key, value)` | Sets the key. |
| `Delete(session, key)` | Removes the key; reports whether it existed. |
| `CompareAndSwap(session, key, expected, new)` | Atomic conditional write. `expect_absent` makes it "create if not exists". Returns the prior state on failure. |

Writes carry a `Session{client_id, seq}`: `seq` increases by one per new
operation, and a retry reuses the same `seq`, so the server replays the cached
result instead of applying it twice. Responses carry a status:

| Status | Meaning | Client action |
|---|---|---|
| `OK` | Done. | — |
| `NOT_LEADER` | Not applied. | Retry at `leader_hint`. |
| `RETRY` | Leadership changed mid-flight; may or may not be applied. | Retry with the **same** `seq` (safe). |
| `SESSION_EXPIRED` | Session evicted; exactly-once no longer guaranteed. | Register a new session. |

Raft's own RPCs are in [`proto/raftpb/raft.proto`](proto/raftpb/raft.proto);
`InstallSnapshot` carries one Figure 13 `offset`/`done` chunk per call, and
its reply names the next offset.

## Roadmap

| Phase | Scope | Paper | Status |
|---|---|---|---|
| 0 | Module layout, contracts, protobuf, in-memory network, CI | — | ✅ done |
| 1 | Leader election: terms, `RequestVote`, randomized timeouts, heartbeats, PreVote | §5.2, §5.4.1, thesis §9.6 | ✅ done |
| 2 | Log replication: `AppendEntries`, consistency check, current-term commit rule, fast backtracking | §5.3, §5.4.2, Fig. 8 | ✅ done |
| 3 | Write-ahead log persistence, torn-write recovery, group commit; crash/restart tests | Fig. 2 | ✅ done |
| 4 | KV state machine, client sessions (exactly-once), gRPC KV API, Go client with leader redirect and backoff | §8, thesis §6.3 | ✅ done |
| 5 | Linearizable reads: ReadIndex with the term-start no-op, optional leader leases | thesis §6.4, §6.4.1 | ✅ done |
| 6 | Snapshots and chunked `InstallSnapshot` (sessions included), replication flow control | §7, Fig. 13 | ✅ done |
| 7 | gRPC Raft transport, runnable server binary, Porcupine linearizability checks; chaos harness, metrics, load generator | — | ⏳ next |
| 8 | *(optional)* CheckQuorum, single-server membership changes | §6, thesis §4 | |

Every phase is gated on `make race` (`-race -count=50`) passing in CI.

## References

- Diego Ongaro and John Ousterhout,
  [*In Search of an Understandable Consensus Algorithm (Extended Version)*](https://raft.github.io/raft.pdf), 2014 — the ground truth for this repo.
- Diego Ongaro, [*Consensus: Bridging Theory and Practice*](https://github.com/ongardie/dissertation), PhD thesis, 2014 — client sessions, ReadIndex, membership changes.
- [raft.github.io](https://raft.github.io/) — visualizations and other implementations.
- Anish Athalye, [Porcupine](https://github.com/anishathalye/porcupine) — the linearizability checker.
