// Every number shown on the page. site-tests/data.test.js rebuilds `results`
// from the files named here and fails if anything differs.
globalThis.RAFT_DATA = {
  videoUrl: null, // set to the explainer's URL to show its button

  results: {
    chaos: {
      // source: results/chaos.txt
      all: { scenarios: 1000, violations: 0 },
      // source: results/chaos-membership.txt
      membership: { scenarios: 1000, violations: 0 },
      // source: results/chaos.txt (the "faults injected" list)
      faults: ['kill', 'kill-leader', 'restart', 'partition', 'bridge', 'isolate-leader', 'latency',
        'loss', 'pause', 'clock-skew', 'crash-storm', 'vote-crash', 'figure-8'],
    },
    bugs: [
      { id: 'follower-reads', caught: 200, of: 200 }, // source: results/bug-follower-reads.txt
      { id: 'forget-vote', caught: 80, of: 200 }, // source: results/bug-forget-vote.txt
      { id: 'commit-old-term', caught: 20, of: 200 }, // source: results/bug-commit-old-term.txt
    ],
    race: { runs: 3, count: 1 }, // source: results/race-wsl.txt
    // source: bench/results/tables.md ("Closed loop"): [median, min, max] ops/s
    throughput: [
      { nodes: 3, workload: '100% writes', baseline: [342, 244, 382], default: [7931, 6206, 11295] },
      { nodes: 3, workload: '50/50', baseline: [1096, 666, 1122], default: [9144, 9105, 9168] },
      { nodes: 3, workload: '100% reads', baseline: [10120, 9686, 10493], default: [40774, 40236, 40826] },
      { nodes: 5, workload: '100% writes', baseline: [408, 221, 409], default: [9848, 6037, 10173] },
      { nodes: 5, workload: '50/50', baseline: [959, 592, 978], default: [9946, 6129, 10056] },
      { nodes: 5, workload: '100% reads', baseline: [8678, 8624, 8916], default: [37254, 36998, 37522] },
    ],
    // source: bench/results/tables.md ("Open loop at 70%"), read rows
    readLatency: {
      loadPercent: 70,
      rows: [
        { nodes: 3, offered: 28542, p99: 3.7, min: 3.6, max: 4.0 },
        { nodes: 5, offered: 26078, p99: 4.1, min: 4.0, max: 4.4 },
      ],
    },
    // source: bench/results/environment.md (cpu); bench/results/results.md (the rest)
    setup: { cpu: 'i5-13420H', clients: 64, valueBytes: 128, keys: 1000, warmupSec: 2, measuredSec: 6, runs: 5 },
    // source: bench/results/followup/pauses.txt
    pauses: { minSec: 2, maxSec: 6 },
  },
};
