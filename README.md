# RaftForge

[![ci](https://github.com/themaheshrm/RaftForge/actions/workflows/ci.yml/badge.svg)](https://github.com/themaheshrm/RaftForge/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/go-1.26%2B-00ADD8?logo=go)
[![license: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

**raftkv** is a replicated, **linearizable** key-value store in Go, on a Raft
implementation written from scratch (no `hashicorp/raft`, no `etcd/raft`). The
rules of the [Raft paper](https://raft.github.io/raft.pdf)'s Figure 2 are cited
in the code that implements them, and the guarantee is checked from outside: a
fault-injection harness records what clients saw and asks
[Porcupine](https://github.com/anishathalye/porcupine) whether any correct
store could have produced it.

> 🎥 **Explainer video / demo GIF:** _link to be added_

**Status: Phases 1–10 complete.** Election, replication, durability, KV with
exactly-once writes, linearizable reads, snapshots, gRPC and operations, chaos
testing, dynamic membership and performance work.

## Contents

[Quickstart](#quickstart) · [Architecture](#architecture) ·
[Guarantees](#guarantees-and-fault-model) · [Features](#features) ·
[Testing](#testing) · [Performance](#performance) ·
[Bugs I found](#bugs-i-found-and-how) ·
[Limitations](#limitations-and-future-work) · [References](#references)

More detail: [design and Figure 2 map](docs/DESIGN.md) ·
[operating, API and test reference](docs/REFERENCE.md)

## Quickstart

On Linux or WSL2, with Go 1.26+, `git` and `make`:

```sh
git clone https://github.com/themaheshrm/RaftForge.git
cd RaftForge
make build                                   # bin/raftkv and bin/raftctl

P=n1=localhost:7001,n2=localhost:7002,n3=localhost:7003
bin/raftkv --id n1 --peers $P --listen :7001 --http :9001 --data-dir data/n1 2>n1.log &
bin/raftkv --id n2 --peers $P --listen :7002 --http :9002 --data-dir data/n2 2>n2.log &
bin/raftkv --id n3 --peers $P --listen :7003 --http :9003 --data-dir data/n3 2>n3.log &

export RAFTCTL_ENDPOINTS=localhost:7001,localhost:7002,localhost:7003
bin/raftctl put greeting hello
bin/raftctl get greeting                     # hello
bin/raftctl status                           # role, term and log positions of each node
```

Kill one node and `put`/`get` keep working. `kill %1 %2 %3` stops the cluster.
Docker Compose files for 3 and 5 nodes are in [`deploy/`](deploy/); see the
[reference](docs/REFERENCE.md#running-a-cluster).

## Architecture

```mermaid
flowchart LR
    C[client<br/>leader redirect + retry] -- gRPC KV API --> S

    subgraph Node["raftkv node"]
        S[server<br/>gRPC wiring] --> KV[kv<br/>state machine +<br/>session dedup]
        KV -- Propose / ReadIndex --> R[raft<br/>event loop]
        R -- ApplyMsg --> KV
        R --> ST[(storage<br/>WAL + snapshots)]
        R <--> T[transport<br/>gRPC / in-memory]
    end

    T <-- Raft RPCs --> P1[peer]
    T <-- Raft RPCs --> P2[peer]
```

A write goes: client → leader's KV server → `raft.Propose` → fsynced locally and
replicated to a majority → committed → applied to the state machine → reply.

| Path | What is in it |
|---|---|
| `raft/` | Consensus core (a pure state machine) and the `Node` event loop that drives it |
| `storage/` | Checksummed write-ahead log and snapshot file |
| `kv/` | Key-value state machine and client sessions |
| `transport/` | `grpc/` (production) and `inmem/` (simulated network for tests) |
| `server/`, `client/` | gRPC KV and Admin API; Go client with leader redirect |
| `daemon/`, `cmd/raftkv`, `cmd/raftctl` | The node binary and the operator CLI |
| `metrics/` | Prometheus exporter |
| `chaos/`, `cmd/chaos`, `skewclock/` | Fault-injection harness with linearizability checks |
| `bench/`, `cmd/bench` | Load generator and benchmark suite |
| `proto/` | Protobuf definitions and generated code |
| `results/`, `bench/results/` | Saved outputs behind every number on this page |

## Guarantees and fault model

**Guarantees**

- `Put`, `Get`, `Delete` and `CompareAndSwap` are **linearizable**.
- An acknowledged write is fsynced on a majority before the client hears of it,
  so it survives crashes and restarts while the disks are intact.
- A retried write is applied **once**, as long as the client's session has not
  been evicted (10,000 sessions are kept; an evicted client gets
  `SESSION_EXPIRED`).
- The cluster stays available while a majority of voters can talk to each other.

**Assumptions:** nodes are not malicious; `fsync` really persists; a node keeps
its data directory across restarts. Only the optional lease reads assume bounded
clock drift.

| Tolerated | Not tolerated |
|---|---|
| Crash and restart of any node, including mid-write (torn tail is discarded) | Byzantine (lying or malicious) nodes |
| Loss of a minority of voters | Loss of a majority: the cluster stops serving, by design |
| Partitions, including partial ones where two halves share one node | A wiped or rolled-back disk reused under the same node ID |
| Lost, delayed and reordered messages | Corruption in the middle of the log: detected, and the node refuses to start |
| Paused processes; a clock running fast or slow (default ReadIndex reads) | Lease reads when clock drift exceeds the configured bound |
| | Untrusted networks: there is no TLS or authentication |

## Features

- **Leader election with PreVote** (§5.2, thesis §9.6): a node cut off from the
  majority cannot inflate its term and disrupt the cluster when it returns.
- **Log replication with fast backtracking** (§5.3): a follower reports its
  conflicting term, so the leader skips a term per round trip. Entries from
  earlier terms commit only behind a current-term entry (Figure 8).
- **Write-ahead log with group fsync:** CRC-32C-framed records; one fsync covers
  everything queued, and no reply leaves before it.
- **Snapshots and chunked `InstallSnapshot`** (§7, Figure 13), client sessions
  included, so deduplication survives compaction.
- **ReadIndex reads** (thesis §6.4): reads confirm leadership with a heartbeat
  round instead of writing to the log. Lease reads are optional and off.
- **Client sessions** (thesis §6.3) for exactly-once writes.
- **Single-server membership changes with learners** (thesis §4), including
  removal of the leader, with the
  [2015 safety fix](docs/REFERENCE.md#the-bug-found-after-the-thesis).
- **Operations:** `raftctl`, Prometheus metrics, health endpoints, pprof.

## Testing

Two levels below the chaos harness: a deterministic simulator that checks the
Figure 3 safety properties after every event, and integration tests with real
goroutines, disks and gRPC ([what each test shows](docs/REFERENCE.md#testing)).

The [chaos harness](docs/REFERENCE.md#chaos-testing) runs concurrent clients
while a nemesis kills, partitions, delays, pauses and skews nodes, then checks
every history with Porcupine. In-memory backend, commit `c021c4b`:

| Run | Scenarios | Operations | Linearizability violations |
|---|---|---|---|
| [All faults](results/chaos.txt) | 1000 | 11,070,227 | **0** |
| [All faults + membership changes](results/chaos-membership.txt) | 1000 | 9,186,759 | **0** |

A checker that never fails proves nothing, so three one-line bugs can be built
in (`-tags raftbugs`) and the harness has to catch them:

| Injected bug | Caught in |
|---|---|
| [Reads served by followers](results/bug-follower-reads.txt) | 200 of 200 scenarios |
| [A restarted node forgets its vote](results/bug-forget-vote.txt) | 80 of 200 (targeted crash fault, PreVote off) |
| [Committing an old-term entry by counting replicas](results/bug-commit-old-term.txt) | 20 of 200 (targeted Figure 8 fault) |

No check timed out (0 unverified). `go test -race -count=1 ./...` passed
[three times](results/race-wsl.txt) with no race reported.

```sh
make test                      # unit and integration tests
make race                      # go test -race -count=50 ./...
make chaos SCENARIOS=1000      # exits 1 on any violation
make chaos-bugs                # exits 1 if a bug is NOT caught
```

**Caveats**

- A seed fixes the planned random choices, **not** timing: goroutine and network
  scheduling differ between runs, so a failing seed may not fail again.
- The harness needs about **1 GB of memory per worker**, and by default starts
  one per CPU. On a small machine pass `CHAOS_FLAGS="-parallel 4"`.
- A clean run is evidence, not proof. The Docker backend has not had a full
  validation run.

## Performance

**Setup:** one laptop (i5-13420H, 12 threads, NVMe), Linux in WSL2, ext4, fsync
always on; all nodes and the load generator share it, over loopback. 64 clients,
128-byte values, 1000 keys, 2 s warmup, 6 s measured, 5 runs, commit `c021c4b`
([environment](bench/results/environment.md),
[all cells](bench/results/tables.md), [report](bench/results/results.md)).

**Closed-loop throughput, ops/s, median (min–max).** *Baseline* has every
optimization off; *default* is raftkv as shipped.

| Nodes | Workload | Baseline | Default |
|---|---|---|---|
| 3 | 100% writes | 342 (244–382) | **7,931** (6,206–11,295) |
| 3 | 50/50 | 1,096 (666–1,122) | **9,144** (9,105–9,168) |
| 3 | 100% reads | 10,120 (9,686–10,493) | **40,774** (40,236–40,826) |
| 5 | 100% writes | 408 (221–409) | **9,848** (6,037–10,173) |
| 5 | 50/50 | 959 (592–978) | **9,946** (6,129–10,056) |
| 5 | 100% reads | 8,678 (8,624–8,916) | **37,254** (36,998–37,522) |

**Read latency under load.** At 70% of closed-loop throughput (Poisson
arrivals), read p99 was **about 4 ms**: 3.7 ms (3.6–4.0) on 3 nodes at 28.5k
ops/s and 4.1 ms (4.0–4.4) on 5 nodes at 26k ops/s.

**Write and mixed p99 are not reported.** On this machine commits pause for
2–6 s at a time while disk flushes slow down, so a p99 says whether a pause fell
inside the measurement window, not how the store behaves under load. Evidence,
from [follow-up runs](bench/results/followup/):

- A flush took 0.5 ms in a normal second (median) and mostly 15–60 ms during a
  pause, on all nodes at once, with the CPU nearly idle.
- Goroutine dumps taken during pauses show nodes waiting inside `File.Sync`.
- No elections or request errors; in the load sweep, GC stop-the-world pauses
  stayed under 7 ms.

The disk is WSL2's virtual disk. **Which layer stalls** (virtual disk, Windows,
the SSD or the `discard` mount option) **is not established**; a
[test without raftkv](bench/results/followup/fsyncloop/) is written but has not
been run. The pauses probably also explain the low ends of the ranges above.

**What each optimization did** (throughput with it ÷ without it, everything else
on; 3 and 5 nodes):

| Optimization | Writes | Mixed | Reads |
|---|---|---|---|
| Group fsync | 4.3–6.8× | 5.9–8.6× | no effect (no writes) |
| AppendEntries batching | 5.8–10× | 4.3–7.4× | no effect (no writes) |
| ReadIndex batching | (see below) | 1.6–2.2× | 4.0–4.3× |
| Pipelining | 0.37–0.65× | 0.78–0.81× | 1.0× |

Read batching cannot affect a pure-write load, yet that cell measured 0.63×:
this is how much run-to-run noise there is, so do not read much into small
ratios.

**Pipelining is off by default** because it showed no consistent gain and lower
medians under writes. My explanation, not separately measured: on loopback the
round trip is tiny next to an fsync, and waiting for a reply lets a batch build
up. It may pay off on a real network; that was not tested.

## Bugs I found and how

1. **Violations that never happened (stale keys).** On 29 December 2026 the
   checker reported violations on the Docker backend, with seeds 1 and 2. Rerun
   on a fresh cluster with seed 2 twice, the second run read `s2/k1 = p7.392` at
   t=0.53 ms, before its own first put at t=29.75 ms: the value had been left by
   the first run. The checker's model starts with every key absent, so a
   leftover value looks like an impossible read. Fix: a unique key prefix per
   scenario, and a check that refuses to start on existing keys
   ([`chaos/clean.go`](chaos/clean.go)). The raw history was not preserved.
2. **Timestamp ties on Windows.** The clock ticks so coarsely that dozens of
   operations got the same time and looked concurrent, so the checker accepted
   more than it should and could take exponential time. Fix: history timestamps
   are strictly increasing; the order of the calls is itself a real-time order
   ([`chaos/history.go`](chaos/history.go)).
3. **Duplicate replication streams from heartbeats.** A heartbeat sent while
   entries were outstanding could leave two copies in flight, and each reply
   reopened the window, so streams piled up. With one entry per message a 3-node
   cluster did 38 writes/s before the fix and about 630 after (an earlier
   Windows setup). Fix: retransmit exactly the outstanding range
   ([`raft/core.go`](raft/core.go), `forceAppend`).
4. **A test sized for the wrong build.** The memory-bound test needs ten heap
   samples, but 20,000 operations could finish before it had them, so CI failed
   with no memory problem. Fix: more operations in race mode; assertions
   unchanged.
5. **Saturation that was really fsync stalls.** Some open-loop runs had p50
   near 1 s. I blamed offered load above capacity and ruled out a stall,
   assuming stalls last about 1 s. Follow-up runs that saved disk counters every
   second showed 2–6 s pauses, long enough to cover most of a 6 s window. The
   first runs saved no disk data, so this remains an inference for them
   ([notes](docs/PHASE11_NOTES.md)).

## Limitations and future work

- **Write latency on native Linux:** rerun the latency measurements off WSL2.
- **Find the fsync stall's root cause**, starting with the fsync-only loop.
- **Docker validation:** the Docker chaos backend needs a full run. Membership
  changes under chaos run in memory only.
- **Deterministic simulation** of the whole system (disk, network and clock), so
  that a failing seed replays exactly; today only the Raft core's simulator does.
- No CheckQuorum (a cut-off leader keeps believing it leads, though it cannot
  commit or serve ReadIndex reads) and no leadership transfer.
- A removed server is not told; it campaigns until it is stopped.

## References

- Ongaro and Ousterhout,
  [*In Search of an Understandable Consensus Algorithm (Extended Version)*](https://raft.github.io/raft.pdf), 2014.
- Ongaro, [*Consensus: Bridging Theory and Practice*](https://github.com/ongardie/dissertation), PhD thesis, 2014.
- [raft.github.io](https://raft.github.io/)
- Anish Athalye, [Porcupine](https://github.com/anishathalye/porcupine).
- Kingsbury, [Jepsen](https://jepsen.io/): the method behind the chaos harness.

## License

[MIT](LICENSE)
