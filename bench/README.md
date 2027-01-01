# Performance

- [`results/results.md`](results/results.md): every number, with before/after tables and charts (generated).
- This file: what the numbers mean, what changed, and where the CPU goes.

## Running it

```sh
make bench           # the whole suite, about 35-40 minutes; needs python3 + matplotlib
make bench-profile   # leader CPU profiles under write and read load

# against a cluster you already have
go run ./cmd/bench load -servers n1=:7001,n2=:7002,n3=:7003 -read-ratio 0.9 -value-size 1024 -clients 128
go run ./cmd/bench load -servers ... -rate 5000      # open loop
```

## The optimizations

| optimization | raftkv flag | "off" | default |
|---|---|---|---|
| AppendEntries batching | `--max-append-entries` | 1 | 64 |
| Pipelining | `--max-inflight-appends` | 1 | **1 (off)** |
| Group fsync | `--max-proposal-batch`, `--group-sync` | 1, false | 256, true |
| ReadIndex batching | `--max-read-batch` | 1 | 256 |

- **Pipelining** (`raft/pipeline.go`): after one successful probe the leader
  advances `nextIndex` as it sends. A follower holds an AppendEntries that
  overtook its predecessor for up to 10 ms instead of rejecting it
  (`raft/node.go`).
- **Group fsync**: the event loop handles every input already queued, fsyncs
  once, and only then releases replies and messages (`raft.BatchStorage`; the
  WAL writes the batch as one frame).
- **ReadIndex batching**: reads arriving while a round is in flight share the
  next one.

## Results

The current numbers, their ranges and what they do not show are in the
[README](../README.md#performance). In short: group fsync and AppendEntries
batching give most of the write gain, ReadIndex batching most of the read gain,
and pipelining is off because it showed no consistent gain on loopback.

## How far to trust them

- Everything runs on one laptop: nodes and load generator share its CPU and one
  disk, and the network is loopback.
- Commits pause for seconds while disk flushes slow down
  ([follow-up runs](results/followup/)), so ratios below about 2x can be noise
  and write or mixed p99 is not reported.

## Profiles

`results/cpu-write.pprof` and `results/cpu-read.pprof` are 20 s leader profiles
from the WSL2 run (`go tool pprof -http=: <file>`). Garbage collection was about
3% of samples under writes and under 7% under reads.

The `results/cpu-*-sharded.pprof` files are from an earlier Windows run that
tried spreading waiting requests over 32 stop channels
(`raft.Node.stopSignal`). It reduced lock time but did not raise throughput.
