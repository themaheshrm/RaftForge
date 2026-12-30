# RaftForge

[![ci](https://github.com/themaheshrm/RaftForge/actions/workflows/ci.yml/badge.svg)](https://github.com/themaheshrm/RaftForge/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/go-1.26%2B-00ADD8?logo=go)

**raftkv** — a replicated, fault-tolerant, **linearizable** key-value store in Go,
built on a from-scratch implementation of the Raft consensus algorithm.
No `hashicorp/raft`, no `etcd/raft`: every rule of the
[extended Raft paper](https://raft.github.io/raft.pdf)'s Figure 2 maps to a line
of code, and the code cites the rule.

> **Status: Phase 8 of 9 complete — Jepsen-style chaos testing.**
> Raft (election, replication, a checksummed fsynced WAL, snapshots with
> chunked `InstallSnapshot`) drives a KV state machine with Put/Get/Delete/CAS,
> exactly-once writes through client sessions, and ReadIndex reads that never
> return a stale answer. Nodes talk over a gRPC transport with per-peer
> connection pools, bounded send queues, deadlines and backpressure. The
> `raftkv` binary runs a node, Docker Compose runs 3- or 5-node clusters,
> `raftctl` reads, writes and inspects them, and every node exports
> Prometheus metrics and pprof. In its last in-memory run, a chaos harness
> checked 1,000 fault-injected scenarios for linearizability with Porcupine
> and found no violations, and it caught each of three deliberately injected
> bugs.
> See [chaos testing](#chaos-testing) and the [roadmap](#roadmap).

---

## Contents

- [Why this project](#why-this-project)
- [Design principles](#design-principles)
- [Architecture](#architecture)
- [Repository layout](#repository-layout)
- [Getting started](#getting-started)
- [Running a cluster](#running-a-cluster)
- [Changing membership](#changing-membership)
- [Testing](#testing)
- [Chaos testing](#chaos-testing)
- [Performance](#performance)
- [Limitations](#limitations)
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
  grpc/      production transport: pools, lanes, queues, backpressure (Phase 7)
storage/     WAL + snapshot store                              (Phase 3)
kv/          state machine + client session dedup             (Phase 4)
server/      gRPC KV and Admin API wiring                     (Phase 4, 7)
client/      Go client with leader redirect + retry           (Phase 4)
metrics/     Prometheus exporter                              (Phase 7)
daemon/      assembles a full node: storage, transport, servers (Phase 7)
cmd/
  raftkv/    the node binary: flags, env, config file          (Phase 7)
  raftctl/   CLI: put/get/del, status, leader                  (Phase 7)
deploy/      docker-compose for 3 and 5 nodes, Prometheus      (Phase 7)
chaos/       Jepsen-style harness: workload, nemesis, Porcupine (Phase 8)
skewclock/   a clock whose rate can change (clock-skew fault)  (Phase 8)
cmd/chaos/   runs chaos scenarios, prints the summary table   (Phase 8)
bench/       load generator                                   (Phase 9)
proto/       .proto files + generated Go code
  raftpb/    Raft RPCs
  kvpb/      client-facing KV API
  adminpb/   operator API (node status)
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
| `make build` | build `raftkv` and `raftctl` into `./bin` |
| `make docker` | build the `raftkv:dev` image |
| `make up3` / `make up5` / `make down` | start a 3- or 5-node cluster in Docker; stop it and delete its volumes |
| `make proto` | regenerate Go code from `proto/*/*.proto` |
| `make proto-check` | fail if committed generated code is stale |
| `make tools` | download pinned `protoc` and `golangci-lint` into `./bin` |
| `make ci` | `proto-check lint vet race` |

Useful overrides: `make race PKG=./transport/... RACE_COUNT=200`.

## Running a cluster

### With Docker Compose

```sh
docker compose -f deploy/docker-compose.yml up -d --build     # 3 nodes
# or deploy/docker-compose.5.yml for 5 nodes (same ports; run one at a time)
# add --profile monitoring to also run Prometheus on localhost:9090

export RAFTCTL_ENDPOINTS=localhost:7001,localhost:7002,localhost:7003
go run ./cmd/raftctl put greeting hello
go run ./cmd/raftctl get greeting           # hello
go run ./cmd/raftctl status
go run ./cmd/raftctl leader

docker compose -f deploy/docker-compose.yml kill n1     # try losing a node
docker compose -f deploy/docker-compose.yml down -v     # stop, delete data
```

Node `nK` serves gRPC on host port `700K` and HTTP on `900K`. The image
also contains `raftctl`, so
`docker compose -f deploy/docker-compose.yml exec n1 raftctl --endpoints n1:7000,n2:7000,n3:7000 status`
works without Go installed. The image is a static binary on distroless,
runs as non-root, keeps its WAL in the `/data` volume, and its health check
is `raftctl status` against itself.

### Without Docker

```sh
make build
P=n1=localhost:7001,n2=localhost:7002,n3=localhost:7003
bin/raftkv --id n1 --peers $P --listen :7001 --http :9001 --data-dir data/n1 &
bin/raftkv --id n2 --peers $P --listen :7002 --http :9002 --data-dir data/n2 &
bin/raftkv --id n3 --peers $P --listen :7003 --http :9003 --data-dir data/n3 &
bin/raftctl --endpoints localhost:7001,localhost:7002,localhost:7003 status
```

### raftctl

```
$ raftctl status
ENDPOINT        ID  ROLE      TERM  LEADER  LAST  COMMIT  APPLIED  SNAPSHOT
localhost:7001  n1  follower  2     n2      1207  1207    1207     1024
localhost:7002  n2  leader    2     n2      1207  1207    1207     1024
localhost:7003  n3  follower  2     n2      1207  1207    1206     1024

$ raftctl leader
n2 (localhost:7002) term 2, confirmed, 3/3 endpoints agree
```

| Command | Does |
|---|---|
| `put <key> <value>` | Sets a key; a value of `-` reads stdin. |
| `get <key>` | Prints the value; exits 1 if the key does not exist. |
| `del <key>` | Deletes a key. |
| `status` | Every endpoint's ID, role, term, leader, last/commit/applied/snapshot index; exits 1 if any endpoint is unreachable. `--json` for the full Admin status, including the leader's per-follower `match_index`. |
| `leader` | The leader of the newest term any endpoint knows, and whether it confirmed that itself. A deposed leader that has not noticed yet reports an older term, so it loses. |
| `member list\|add\|promote\|remove` | [Changing membership](#changing-membership). |

Endpoints come from `--endpoints` or `RAFTCTL_ENDPOINTS`, as `host:port` or
`id=host:port`. raftctl asks each endpoint for its node ID (Admin API), so
it can follow `NOT_LEADER` hints even when the addresses nodes use among
themselves (`n1:7000` inside Docker) are not reachable from where it runs.
Every `put`/`del` opens a new client session (one log entry); use the Go
`client` package for real workloads.

## Changing membership

```sh
raftkv --join --id n4 --peers n4=host4:7000 ...   # start the new server
raftctl member add n4 host4:7000                  # as a learner
raftctl member promote n4                         # waits until it has caught up
raftctl member remove n2                          # the leader may remove itself
raftctl member list
```

Keep the leader, or enough members to find it, in `--endpoints`. A removed
server can be stopped. Do not give a new server the ID of an old one unless
it also has the old one's data directory: an empty store would forget a
vote that ID had cast.

The protocol is the single-server change of thesis §4.1
([`raft/membership.go`](raft/membership.go)):

- The configuration is a log entry holding the whole member list. A server
  uses the latest one in its log **as soon as it is appended**, committed or
  not, and reverts if the entry is truncated. Snapshots carry it.
- One voter changes at a time, so any majority of the old configuration
  overlaps any majority of the new one.
- A new server is first a **learner** (§4.2.1): replicated to, but with no
  vote and no weight in any majority. `promote` is refused until it completes
  a replication round in under an election timeout.
- A leader that removes itself keeps leading, without counting itself, until
  the change commits, then steps down (§4.2.2).
- A removed server may never learn of it and campaign for ever. While there
  is a working leader, servers ignore vote requests from non-voters (§4.2.3).

### The bug found after the thesis

The overlap argument holds between a configuration and the next. It says
nothing about two *competing* next configurations. Diego Ongaro reported the
resulting safety bug on raft-dev in 2015. Voters S1–S4, learner S5:

1. S1 leads term 1 and appends D, "promote S5". Only S5 receives it.
2. S2 leads term 2 (votes from S3 and S4), appends E, "remove S1", and
   commits it with E's majority {S2, S3}.
3. S1 campaigns again. Under D, {S1, S4, S5} is a majority of five and S1's
   log beats S4's. S1 wins and overwrites E, a **committed** entry.

D and E are each one server from the old configuration but two from each
other, so their majorities need not intersect.

**The fix:** a leader must commit an entry of its own term (the no-op it
appends on election) before it appends any configuration change. S2 then
needs three of {S1…S4} for its no-op, which puts a term-2 entry on S4. S4
now refuses S1, whose log ends in term 1, so D can never win.

`raft.TestMembershipNoopRule` replays this and shows the change refused.
`raft.TestMembershipBugWithoutNoopRule` (`-tags raftbugs`) turns the rule
off with the `early-config` bug and watches a committed entry get
overwritten. It is scripted, not part of the chaos bug runs: random faults
are very unlikely to line up this sequence.

| Test | What it shows |
|---|---|
| `raft.TestMembershipChurnSim` | 200 seeds of adds, promotions and removals (leaders included) with crashes, partitions, loss and snapshots; safety invariants checked after every event, and the cluster converges when healed. |
| `chaos.TestMembershipUnderChaosIsLinearizable` | The same churn on real nodes under client load while every chaos fault runs; every history checked with Porcupine. |
| `cmd/raftctl.TestMemberAddPromoteRemoveLeader` | Over gRPC: grow a three-node cluster to four with `raftctl`, then remove its leader. |
| `raft/membership_test.go` | Each rule on its own: append and truncation, one change at a time, learners, leader removal, disruption, snapshots. |

### Configuration

Every setting can be a flag, a `RAFTKV_*` environment variable, or a key
in a JSON file given with `--config`. Flags override variables, which
override the file, which overrides the defaults (`raftkv --help` lists
them all):

| Flag | Default | |
|---|---|---|
| `--id`, `--peers` | — | This node's ID, and every member as `id=host:port,...` (itself included). |
| `--listen` / `--http` | `:7000` / `:9000` | gRPC (Raft, KV, Admin) and HTTP (metrics, health, pprof) addresses. |
| `--data-dir` | `data` | WAL and snapshot directory. |
| `--election-min`, `--election-max`, `--heartbeat` | 150ms, 300ms, 50ms | Raft timers (§9.3). |
| `--prevote`, `--lease-reads`, `--reads` | true, false, `readindex` | See [Linearizable reads](#linearizable-reads). |
| `--snapshot-bytes`, `--snapshot-chunk` | 8 MiB, 64 KiB | When to compact, and the `InstallSnapshot` chunk size. |
| `--peer-conns`, `--peer-queue`, `--peer-workers` | 2, 64, 4 | Transport: connections per peer, queue depth and concurrent RPCs per lane. |

```json
{
  "id": "n1",
  "peers": {"n1": "10.0.0.1:7000", "n2": "10.0.0.2:7000", "n3": "10.0.0.3:7000"},
  "data_dir": "/var/lib/raftkv",
  "heartbeat_interval": "50ms"
}
```

Unknown keys in the file are an error, not silently ignored. On SIGTERM a
node stops taking requests, lets in-flight ones finish (up to
`--shutdown-timeout`), then stops Raft and closes the WAL.

### Metrics, health and pprof

Each node's HTTP port serves:

| Path | |
|---|---|
| `/metrics` | Prometheus metrics (below), plus Go runtime and process metrics. |
| `/healthz` | 200 while the Raft node runs (it stops on a fatal storage error). |
| `/readyz` | 200 when the node knows a leader for its current term. |
| `/debug/pprof/` | CPU, heap, goroutine, mutex and block profiles, execution traces. |

| Metric | Type | Meaning |
|---|---|---|
| `raft_term` | gauge | Current term. |
| `raft_role{role}` | gauge | 1 for the current role (`follower`, `precandidate`, `candidate`, `leader`), 0 for the others; also `raft_is_leader`, `raft_has_leader`. |
| `raft_last_index`, `raft_commit_index`, `raft_applied_index`, `raft_snapshot_index` | gauge | Log positions; applied is the KV state machine's. |
| `raft_commit_lag_entries` | gauge | `last − commit`: entries in this node's log not yet known to be committed. |
| `raft_apply_lag_entries` | gauge | `commit − applied`: committed but not yet applied. |
| `raft_follower_lag_entries{peer}` | gauge | Leader only: `last − matchIndex[peer]`. |
| `raft_elections_started_total`, `raft_elections_won_total`, `raft_leader_changes_total` | counter | Elections this node started and won; leaders it learned of (one per term). |
| `raft_rpc_duration_seconds{peer,method,outcome}` | histogram | Outbound Raft RPC latency. `method` splits `Heartbeat` from `AppendEntries` and `PreVote` from `RequestVote`. |
| `raft_rpc_handle_duration_seconds{method,outcome}` | histogram | Inbound Raft RPC handling time, fsync included. |
| `raftkv_request_duration_seconds{method,status}` | histogram | Client API latency; `status` is `ok`, `not_leader`, `retry`, `session_expired` or a gRPC code. |
| `raft_transport_queue_depth{peer,lane}`, `raft_transport_inflight{peer,lane}` | gauge | Send queue occupancy. |
| `raft_transport_rpcs_total{peer,lane,result}` | counter | `ok`, `failed`, `rejected` (backpressure), `expired` (deadline passed in the queue). |

Raft state is read from `Node.Status()` at scrape time, not pushed from the
event loop, so `raft/` has no instrumentation code and its determinism
rules still hold.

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

### The gRPC transport

`transport/grpc` implements `raft.Transport` over gRPC. Each peer gets a
pool of connections and two **lanes**, each a bounded queue drained by a
fixed set of workers ([`transport/grpc/doc.go`](transport/grpc/doc.go)):

| Lane | Carries | Connection |
|---|---|---|
| control | `RequestVote` (and pre-votes), heartbeats | its own: connection 0 |
| data | `AppendEntries` with entries, `InstallSnapshot` chunks | the rest of the pool |

- **Bounded concurrency.** At most `--peer-workers` RPCs per lane are in
  flight to a peer, and at most `--peer-queue` wait behind them.
- **Backpressure.** A full queue refuses the RPC at once
  (`ErrBackpressure`) instead of piling up goroutines and memory behind a
  dead or slow peer. Raft treats it as a lost message and resends on the
  next heartbeat.
- **Deadlines.** The caller's deadline goes to the server (which stops
  waiting for its event loop once the sender has given up), and an RPC
  whose deadline passes while queued is dropped unsent.
- **No head-of-line blocking.** A 64 KiB snapshot chunk never delays a
  heartbeat, neither in the queue nor in a shared HTTP/2 flow-control
  window. Without this, a large transfer to a slow follower could stall
  heartbeats long enough for it to start an election.
- **Fast reconnects.** 50 ms base backoff capped at 1 s (gRPC's default
  grows to 2 minutes), plus keepalives for peers that vanish silently.

| Test | What it shows |
|---|---|
| `grpctransport.TestFullQueueRefusesImmediately` | With the peer's handler stuck, the lane's worker and queue fill; the next RPC fails with `ErrBackpressure` immediately, and every queued RPC is delivered once the peer recovers. |
| `grpctransport.TestControlLaneIsNotBlockedByData` | While the data lane is saturated and its handler stuck, 20 heartbeats and 20 votes still go through. |
| `grpctransport.TestRPCExpiredInQueueIsNeverSent` | An RPC whose deadline passes in the queue returns on time and is never sent. |
| `grpctransport.TestDeadlinePropagatesToPeer` | The handler sees the caller's deadline (or `DefaultTimeout` if it had none). |
| `grpctransport.TestReconnectsAfterPeerRestart` | A peer restarted on the same address is reachable again within seconds. |
| `daemon.TestClusterOverGRPCSurvivesLeaderCrashAndRestart` | Three full nodes (WAL on disk, gRPC everywhere). The leader is stopped mid-workload, the others keep committing, and the old leader restarts from its WAL and catches up through `InstallSnapshot`. |
| `daemon.TestAdminStatusAndHTTPEndpoints` | Admin status, every metric family above, `/healthz`, `/readyz` and pprof on a live cluster. |

CI also builds the Docker image and runs the 3-node compose cluster:
a write read back from every node, then the leader killed, a new one
elected, and the old one restarted.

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

## Chaos testing

Unit and integration tests check the rules one at a time. The chaos harness
in [`chaos/`](chaos/) checks the guarantee itself. It runs concurrent
clients against a real cluster while a nemesis breaks things, records
every operation, and asks [Porcupine](https://github.com/anishathalye/porcupine)
whether any sequential order of those operations explains what the
clients saw. This is the method of Jepsen.

```sh
make chaos SCENARIOS=1000      # correct code, every fault: exits 1 on any violation
make chaos-bugs                # inject each bug: exits 1 if one is NOT caught
make chaos-docker              # the same against the compose cluster (needs Docker)
```

Last full run: `make chaos SCENARIOS=1000`, **in-memory backend**.

Configuration: seeds 1-1000, 3 s per scenario, 8 clients, 4 keys, 3 or 5
nodes and PreVote on or off (chosen by the seed), all 13 faults; 12 hardware
threads, Go 1.27.5, Ubuntu on WSL2.

```
backend                     in-memory
injected bug                none
scenarios                   1000
operations                  6443424 (3482 with unknown outcome)
faults injected             4737
  kill                      381
  kill-leader               315
  restart                   373
  partition                 401
  bridge                    423
  isolate-leader            356
  latency                   388
  loss                      391
  pause                     395
  clock-skew                410
  crash-storm               406
  vote-crash                318
  figure-8                  180
linearizability violations  0
wall time                   4m20s
```

An earlier README reported about 11 million operations for this command.
The cause of the difference is unknown: scenario count and settings were the
same.

**Docker backend:** implemented; full validation run pending.

### How a scenario works

- **Workload.** Eight clients run random operations on four keys (few
  keys means many conflicts): 50% Get, 25% Put and 25% CompareAndSwap
  against the last value the client saw. Every written value is unique,
  so a read names the write it observed. Writes go through the
  exactly-once client. Reads go to a random node and follow `NOT_LEADER`
  hints.
- **History.** Each operation's call and return times are recorded
  (`chaos.History`). A write whose client gave up (timeout, crashed server)
  is *pending*: it may take effect at any later point, or never, and the
  checker tries both. The client then continues as a new logical process,
  as in Jepsen. A read with no answer is dropped, because it constrains
  nothing.
- **Model.** `chaos.Model` is a sequential key-value map, partitioned by
  key, so Porcupine checks each key's sub-history on its own.
- **Seeds.** Scenario *i* uses seed *seed+i*. Seeds fix the planned random
  choices; faults that depend on runtime state (e.g. who is leader) and
  goroutine/network timing are not deterministic, so reruns may differ.
- **Clean state.** Every key name carries a random run ID, and the Docker
  backend refuses to start a scenario if one of its keys already exists.

### Faults

The nemesis injects one fault at a time: it waits, applies the fault,
holds it, then reverts it.

| Fault | What it does |
|---|---|
| `kill`, `kill-leader` | SIGKILL a minority, or the current leader, then restart them. In-memory, a restarted node recovers only what its storage made durable. |
| `restart` | Kill a node and bring it back at once, mid-election. |
| `partition` | Split the cluster into a majority and a minority. |
| `bridge` | Two halves that can each reach one middle node but not each other. |
| `isolate-leader` | Cut the leader off from everyone. |
| `latency`, `loss` | Add delay with jitter, or drop a fraction of messages. Docker uses `tc netem`. |
| `pause` | SIGSTOP a node (in-memory: freeze its inbound and outbound traffic), then SIGCONT. |
| `clock-skew` | Run one node's clock 0.5× to 2× as fast, so its timers fire early or late (`skewclock`; in Docker, `POST /debug/clock`). |
| `crash-storm` | For the whole hold, kill and restart nodes (often the leader) and re-partition the cluster every 5–60 ms, under latency. |
| `vote-crash` | Targeted. Kill the leader. As soon as a new leader is elected, crash and restart every node that voted for it before its first AppendEntries reaches them. Bring the old leader back, then reconnect both. |
| `figure-8` | Targeted, the scenario of the paper's Figure 8. Isolate leader L1 while it accepts writes it cannot commit. Let L2 win the next term, then isolate it at once. Re-elect L1 and kill it the moment its commit index moves before its own no-op has committed. Then reconnect L2. |

The two targeted faults use cluster state (roles, terms, votes), as Jepsen
nemeses do. Correct code survives them like any other fault: the
1000-scenario run above includes 318 `vote-crash` and 180 `figure-8`
injections, with 0 violations.

### Injected bugs

Each bug is one line, behind the `raftbugs` build tag (`raft/bugs_on.go`).
In normal builds the hooks are the constant `false`, and `InjectBug`
returns `ErrBugsDisabled`. In a `raftbugs` build, a failed safety
assertion stops only the node, and the harness restarts it, so the
history can still be checked.

| Bug (`-bug`) | The one line | Run (`make chaos-bugs`) | Caught |
|---|---|---|---|
| `follower-reads` | `Get` served from the local state machine on any node (`server.ReadsFollowerUnsafe`) | every fault | **200 of 200** scenarios |
| `forget-vote` | `persistState` saves `votedFor = None`, so a restarted node can vote twice in one term | `-faults vote-crash -nodes 3 -prevote off` | **53 of 200** |
| `commit-old-term` | `advanceCommitIndex` skips the "only entries of the current term" rule (§5.4.2) | `-faults figure-8` | **15 of 200** |

Each bug ran 200 scenarios (seeds 1-200) on the **in-memory backend**, 3 s,
8 clients, 4 keys. `follower-reads` used every fault, with 3 or 5 nodes and
PreVote chosen by the seed; `forget-vote` used 3 nodes, PreVote off;
`commit-old-term` chose nodes and PreVote by the seed.

Every count is a Porcupine violation: a history that no sequential order
explains. In some of those scenarios a node also failed a safety assertion
(`raft: log matching violated` and similar). Those assertions are reported
separately and never counted as catches.

What it takes to catch each bug is part of the result:

- **Follower reads** are stale whenever a follower lags. Almost any
  fault exposes them.
- **A forgotten vote** is harmless unless the voter crashes after voting
  and before it hears from the new leader. That window is a few
  milliseconds wide, so `vote-crash` opens it on purpose. With PreVote on,
  the stale candidate
  has to pre-vote first, and that moves it into a later term, past the
  forgotten vote. The bug is only exploitable with PreVote off, so the demo
  turns it off. That is itself a finding: PreVote masks this bug.
- **Committing an old-term entry** needs three leaders in three terms
  with divergent logs, plus a crash between two specific messages: the
  Figure 8 sequence, which `figure-8` drives. In `-bug commit-old-term`
  runs, followers also take one entry per AppendEntries, so old entries
  reach a majority before the no-op does.

### When a scenario fails

A violation leaves `chaos-out/<bug>-seed-<n>/` behind:

| File | Contents |
|---|---|
| `README.txt` | Seed, cluster, and the command that reruns this seed. |
| `scenario.json` | The full scenario: seed, configuration, every fault with its time and detail, crashed nodes. |
| `history.json` | Every operation: process, kind, key, values, call and return time. |
| `linearizability.html` | Porcupine's visualization: the longest prefix of each key's history that linearizes, and the operations no order can explain. |

Seeds fix the planned random choices; faults that depend on runtime state
(e.g. who is leader) and goroutine/network timing are not deterministic, so
reruns may differ.

### Backends

- **In-memory (`-backend inmem`, the default).** Real `raft.Node`s and KV
  servers in one process, on `transport/inmem`, with memory storage that
  loses whatever was not durable on a crash. Clients reach the servers
  over gRPC (bufconn). Scenarios run in parallel: 1000 scenarios took
  4m20s on 12 hardware threads.
- **Docker (`-backend docker`).** Drives the compose cluster:
  `docker kill` and `docker start`, `docker kill --signal SIGSTOP` and
  `SIGCONT`, and iptables `DROP` rules and `tc netem` run from a
  `nicolaka/netshoot` sidecar in each node's network namespace. Clock
  skew uses the `--debug-clock` endpoint. Faults are held about 10× longer
  than in-memory, and scenarios run one at a time. Injected bugs are
  in-memory only.


## Performance

`bench/` holds closed-loop and open-loop load generators with HDR latency
histograms. Median of 3 runs, all nodes on one Windows laptop, 64 clients,
128-byte values; "before" is every optimization off:

| ops/s, before → all on (pipelining off) | 3 nodes | 5 nodes |
|---|---|---|
| 100% writes | 401 → 4,628 | 260 → 3,240 |
| 50% reads | 694 → 2,743 | 390 → 3,424 |
| 100% reads | 1,556 → 5,098 | 1,636 → 6,196 |

The baselines are unstable on this machine, so read the ratios as rough.
[bench/README.md](bench/README.md) has the per-optimization results, the
caveats and the pprof hotspots.

## Limitations

- Membership changes under chaos run on the in-memory backend only; the
  compose cluster has a fixed set of containers.
- No leadership transfer: removing the leader leaves the cluster without one
  for about an election timeout.
- A removed server is not told it was removed. It keeps campaigning until it
  is stopped; the others ignore it while they have a leader.
- Docker scenarios share one long-running cluster (unique key prefixes per
  scenario), so state accumulates and a failure may depend on earlier
  scenarios. The harness does not wipe the cluster, and `make chaos-docker`
  keeps the volumes of earlier runs: run `make down` first for a clean one.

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

The **Admin** service ([`proto/adminpb/admin.proto`](proto/adminpb/admin.proto),
same port) has two RPCs. `ChangeMembership` makes one change and returns once
it is committed (leader only; see [Changing membership](#changing-membership)).
`Status` gives the node's ID, role, term, leader (ID
and address), last/commit/applied/snapshot index, log size, members,
election counters, and on the leader each follower's `matchIndex`. It is
answered from local state, not through Raft, so during an election nodes
may disagree. `raftctl status` and `raftctl leader` are built on it.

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
| 7 | gRPC Raft transport (pools, lanes, backpressure, deadlines), `raftkv` binary, Docker Compose, `raftctl`, Prometheus metrics, pprof | — | ✅ done |
| 8 | Chaos harness: concurrent clients, nemesis (crashes, partitions, latency, loss, pauses, clock skew, targeted faults), Porcupine checks; in-memory and Docker backends; three injected bugs caught | Fig. 8, §5.4 | ✅ done |
| 9 | Dynamic membership: single-server changes, learners, leader removal, `raftctl member`, membership churn under chaos | thesis §4 | ✅ done |
| 10 | Performance: load generators, pipelining, group fsync, ReadIndex batching, pprof | thesis §10.2 | ✅ done |
| — | *(optional)* CheckQuorum, leadership transfer | §6 | not started |

Every phase is gated on `make race` (`-race -count=50`) passing in CI.

## References

- Diego Ongaro and John Ousterhout,
  [*In Search of an Understandable Consensus Algorithm (Extended Version)*](https://raft.github.io/raft.pdf), 2014 — the ground truth for this repo.
- Diego Ongaro, [*Consensus: Bridging Theory and Practice*](https://github.com/ongardie/dissertation), PhD thesis, 2014 — client sessions, ReadIndex, membership changes.
- [raft.github.io](https://raft.github.io/) — visualizations and other implementations.
- Anish Athalye, [Porcupine](https://github.com/anishathalye/porcupine) — the linearizability checker.
