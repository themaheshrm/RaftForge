# Notes for Phase 11 (README and polish)

## Chaos harness memory

The in-memory harness needs about 1 GB per worker (`-parallel`, default: the
number of CPUs), with or without `-membership`. Twelve workers do not fit in a
7.6 GB WSL2 VM: Linux killed a `-membership` run at 7.3 GB resident, and WSL
crashed on a retry. A run of 1000 scenarios without `-membership` did finish
with 12 workers.

To do: derive `-parallel`'s default from available memory, or document the
limit. Until then pass `-parallel 4` (about 4 GB).

The figure comes from peak-memory measurements on Windows (one scenario:
180-440 MB; 4 workers: 3.3-4.0 GB; 12 workers: over 5 GB within seconds).
Those measurements were not saved as result files.

## Stale once the benchmark is rerun

`bench/README.md` and the README's Performance section describe the Windows
numbers committed in 3f57cff, including the CPU profiles.

The 2027-01-01 WSL2 run in `bench/results/` replaces those numbers (tables:
`results.md` and `tables.md`). `cpu-*-sharded.pprof` are still the old Windows
profiles.

## Open-loop tails (2027-01-01 run, saved logs only)

n=5 100% writes run 4 (p99 1286 ms) and n=5 50/50 runs 1, 3 and 5
(p99 0.9-1.1 s) are **saturation**: in those runs the cluster served less than
the offered rate.

- Achieved 5.7k-6.1k ops/s against 6.9k-7.0k offered. The good runs of the same
  cells achieved the offered rate.
- The backlog was still there when each 6 s window closed: the drain took
  0.9-1.3 s, equal to the run's maximum latency.
- p50 was 0.65-0.92 s, so most requests waited. One stall of about 1 s in a 6 s
  window would leave p50 near normal.
- The closed-loop runs of these cells also went as low as 6.0k-6.1k ops/s with a
  median of 9.8k-9.9k. "70% of the median" was above what a slow run can do.

50/50 run 2 (p99 328 ms) is a shorter overload that drained before the end.

No elections, no request errors, and Windows free memory never fell below
2513 MB. **Why some runs are slow is not known.** The node logs were deleted
with each run and no fsync or GC figures were saved, so persistently slow fsync,
GC CPU cost and CPU scheduling (performance and efficiency cores) are all still
possible. The n=3 runs with p99 near 120 ms (p50 normal) were short stalls,
also unexplained.

GC is unlikely to be a large CPU cost. In the same session's 20 s leader
profiles, GC mark, assist and sweep were about 3% of CPU samples under writes
(11.4k ops/s) and under 7% under reads. The profiles are not of the slow runs,
cover only the leader and do not measure pauses.

## Follow-up runs: disk flush stalls

Data and scripts: `bench/results/followup/` (`analyze.py` lists every pause).

**The 1 op/s run did not repeat.** 10 runs of 60 s of "all -append batching",
n=3, 50/50: 671-1,304 ops/s, no request errors, no leader change within any run
(term stayed 1). This is not proof that there is no liveness bug.

**Commits pause for 2-6 s while disk flushes are slow.** 9 of the 10 liveness
runs had such a pause, and all 15 sweep runs (in two of them only during the
preload, before the load began). A flush takes
0.5 ms in a normal second (median) and mostly 15-60 ms during a pause, on a
device shared by all nodes; CPU pressure is near zero. In the sweep, the longest
GC stop-the-world pause was 6 ms. Goroutine dumps taken in two pauses show nodes
inside `File.Sync`. **What makes the flushes slow is not known** (WSL2 virtual
disk, Windows, the SSD, or the `discard` mount option are all untested).

This probably also explains the 1 op/s run and the slow 6 s open-loop runs
above, which were put down to saturation: a pause that covers most of a 6 s
window raises p50 as well. Those runs saved no disk figures, so this is an
inference.

**Latency sweep** (n=5 50/50, 5 runs of 30 s per rate):

| offered ops/s | p50 ms, median (min-max) | p99 ms, median (min-max) |
|---|---|---|
| 2,452 | 13 (11-16) | 5,431 (48-5,677) |
| 3,371 | 17 (12-22) | 5,702 (5,566-5,775) |
| 4,290 | 165 (12-2,013) | 5,767 (40-6,160) |

**No p99 from this sweep is worth quoting.** It measures whether a pause fell
inside the measured window, not the load. In the three runs where the pause came
before the window, p99 was 48 and 40 ms (the third run had a second pause).

Next: time fsync in a loop without raftkv on the same disk. If it stalls the
same way, the pauses belong to the machine, and latency needs another one.
