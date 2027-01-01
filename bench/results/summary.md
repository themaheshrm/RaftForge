# Summary

Closed loop: 64 clients, 128-byte values, 1000 keys, 2 s warmup, 6 s measured, median (min–max) of 5 runs, fresh cluster each run. *Default* is raftkv's defaults (pipelining off); *baseline* has every optimization off. See `environment.md`.

## Closed loop, ops/s

| nodes | workload | baseline | default | default p50 / p99 ms | flag (baseline; default) |
|---|---|---|---|---|---|
| 3 | 100% writes | 342 (244–382) | 7,931 (6,206–11,295) | 6.595 / 22.287 | –; – |
| 3 | 50/50 | 1,096 (666–1,122) | 9,144 (9,105–9,168) | 7.511 / 12.743 | –; – |
| 3 | 100% reads | 10,120 (9,686–10,493) | 40,774 (40,236–40,826) | 1.409 / 3.825 | –; – |
| 5 | 100% writes | 408 (221–409) | 9,848 (6,037–10,173) | 6.207 / 12.759 | –; – |
| 5 | 50/50 | 959 (592–978) | 9,946 (6,129–10,056) | 6.919 / 10.087 | –; – |
| 5 | 100% reads | 8,678 (8,624–8,916) | 37,254 (36,998–37,522) | 1.524 / 4.163 | –; – |

## Open loop at 70% of the default's closed-loop median

Poisson arrivals; latency counts from when each request was due. Median of 5 runs.

| nodes | workload | offered ops/s | achieved ops/s | p50 ms | p95 ms | p99 ms | p99 min–max ms | unfinished (max) | elections |
|---|---|---|---|---|---|---|---|---|---|
| 3 | 100% writes | 5,552 | 5,531 | 15.911 | 25.807 | 32.127 | 22.255–119.551 | 0 | 0 |
| 3 | 50/50 | 6,400 | 6,389 | 8.663 | 13.623 | 31.087 | 16.479–119.231 | 0 | 0 |
| 3 | 100% reads | 28,542 | 28,487 | 1.307 | 2.981 | 3.719 | 3.613–3.951 | 0 | 0 |
| 5 | 100% writes | 6,894 | 6,884 | 9.135 | 12.263 | 15.847 | 13.711–1286.143 | 0 | 0 |
| 5 | 50/50 | 6,962 | 6,051 | 648.191 | 879.103 | 901.119 | 48.799–1108.991 | 0 | 0 |
| 5 | 100% reads | 26,078 | 26,073 | 1.414 | 3.221 | 4.061 | 4.015–4.391 | 0 | 0 |

## Flagged closed-loop cells (all configurations)

- +group fsync, 3 nodes, write: median 8,181, range 3,512–9,084 (max > 2× min)
- all -append batching, 3 nodes, write: median 518, range 414–1,004 (max > 2× min)
- all -append batching, 3 nodes, mixed: median 1,649, range 1–1,720 (max > 2× min)
- all -append batching, 5 nodes, write: median 631, range 336–752 (max > 2× min)
- all -group fsync, 5 nodes, write: median 857, range 376–878 (max > 2× min)
- all -append batching, 5 nodes, mixed: median 1,088, range 1,025–2,120 (max > 2× min)
