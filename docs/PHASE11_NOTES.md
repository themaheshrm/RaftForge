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

## Proposed, not run: latency against load, n=5 50/50

- Default configuration at 3,000, 5,000 and 7,000 ops/s (30/50/70% of 9.9k).
- 5 runs each, 2 s warmup and 30 s measured, rates interleaved so that drift
  does not land on one rate. About 10 minutes.
- Record per second: `/proc/diskstats` (flush count and time),
  `/proc/pressure/{cpu,io}`. Keep node logs, with `GODEBUG=gctrace=1`.
- Report p99 at the highest rate where all 5 runs reach the offered rate and
  max p99 is within 2x of the median. 70% is expected to fail; 50% is below the
  slowest capacity seen.
