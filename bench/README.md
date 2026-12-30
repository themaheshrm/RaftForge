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
  (`raft/node.go`): without that, about 1,000 rejections in a few seconds on a
  loss-free network kept sending the leader back to one-at-a-time.
- **Group fsync**: proposals were already appended in batches. New: the event
  loop handles every input already queued, fsyncs once, and only then releases
  replies and messages (`raft.BatchStorage`; the WAL writes the batch as one
  frame, so torn-write recovery is unchanged).
- **ReadIndex batching**: reads arriving while a round is in flight share the
  next one, instead of one round per few reads. Before, rounds filled the
  transport's control queue.

One bug was found and fixed on the way. A heartbeat sent while entries were
outstanding could leave two copies in flight, and each reply released the
window again, so duplicate streams accumulated. With one entry per message a
3-node cluster did 38 writes/s before the fix and about 630 after. Every
"before" number here includes the fix.

## What helped

Ratios are throughput with the optimization on ÷ off, everything else on
(3 and 5 nodes):

| optimization | writes | mixed | reads |
|---|---|---|---|
| Group fsync | 4.9–5.1× | 2.8–3.4× | no writes to batch |
| AppendEntries batching | 3.7–5.9× | 2.4–3.1× | no writes to batch |
| ReadIndex batching | 1.0–1.4× | 1.2–1.5× | 2.2–3.5× |
| Pipelining | 0.92–0.96× | 0.84–1.43× | within noise |

Pipelining shows no consistent gain here, so it is off by default. On loopback
the round trip is tiny next to an fsync, and waiting for a reply is what lets a
batch build up. It may well pay off on a real network with milliseconds of
latency; that was not measured.

Open loop, 50% reads, 2,000 ops/s offered: with everything on (pipelining
included) both cluster sizes keep up with p99 20–30 ms; the baseline manages
446 ops/s (3 nodes) and 1,547 ops/s (5 nodes) with p99 in seconds. At 8,000
ops/s neither keeps up.

## How far to trust the numbers

Everything ran on one Windows laptop (12 logical CPUs): all nodes and the load
generator share its CPU and one disk, and the network is loopback.

- **Small ratios are noise.** In read-only cells, write-path settings cannot
  matter, yet they differ by up to 1.5×.
- **Configurations without group fsync are unstable.** They pay one or two
  fsyncs per message, and fsync latency here drifts (0.65 ms to 3 ms observed).
  Identical 3-node baseline write runs measured between 8 and 1,000 ops/s.
  Slower runs coincided with slower fsync, but the worst (8 ops/s, p99 5.7 s,
  no election, no dropped RPCs) is **not explained**.
- This spoils two cells of the suite run. 3-node write "+append batching" shows
  132 ops/s, a 0.33× "regression". In 18 later runs of the same flags it did
  520–1,770 ops/s. The table keeps what the suite measured.
- **Read p99 of 30–40 ms is unexplained** too. About 4% of heartbeat RPCs took
  over 25 ms although followers handled them in under 0.1 ms; a lazier GC
  (`GOGC=800`) did not change it.

## Where the CPU goes

20 s CPU profiles of the leader, default configuration, 3 nodes, 64 clients
(`results/cpu-write.pprof`, `results/cpu-read.pprof`; open with
`go tool pprof -http=: <file>`). About 40 s of samples per profile, two cores.
On Windows, time blocked inside a system call is sampled too.

| hotspot | writes | reads |
|---|---|---|
| 1. fsync (`syscall.FlushFileBuffers`) | 30% | none |
| 2. Go scheduler and locks (`lock2`, incl. `osyield`, `semasleep`) | 22% | 31% |
| 3. socket writes (`syscall.WSASend`) | 11% | 14% |

1. **fsync.** Called from `storage.(*Store).writeFrame` on the event loop. It is
   the price of durability: nothing may be acknowledged before it. Group fsync
   divides it across a batch, but the loop still stops while the disk works.
   Next step: let the leader write its own disk in parallel with replication
   (thesis §10.2.1).
2. **Scheduler and lock contention.** Each request parks and wakes several
   goroutines. Part of this came from this code: `Node.Propose` and
   `Node.ReadIndex` selected on the node-wide `done` channel, so all waiting
   requests contended on its one lock. Fixed since the table above was
   measured (see below). Most of what remains under reads is the runtime
   looking for work (`osyield`).
3. **Socket writes.** gRPC flushes to the socket for small messages: a
   response per client request plus replication and heartbeats. Fewer, larger
   messages help (which is what batching does); a streaming AppendEntries and
   client-side request multiplexing would go further.

Garbage collection and protobuf encoding are each a few percent or less.

### After spreading waiters over 32 stop channels

Waiting requests now watch one of 32 channels that all close when the node
stops (`raft.Node.stopSignal`). One profile each
(`results/cpu-*-sharded.pprof`):

| share of samples | writes | reads |
|---|---|---|
| `selectgo` | 14.2% → 2.6% | 11.8% → 7.4% |
| `lock2` | 21.6% → 13.3% | 31.4% → 29.5% |
| total samples in 20 s | 40.4 s → 35.3 s | 39.8 s → 39.0 s |

**It did not make anything faster.** In 6 alternating runs each, median
throughput went from 5,907 to 5,847 writes/s and from 9,744 to 9,694 reads/s,
with p99 about 1 ms higher in both: all within noise. It saves some leader CPU
under writes, which was not the limit here. The benchmark suite's numbers were
measured without it.
