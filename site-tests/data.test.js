// Rebuilds site/data.js's numbers from the committed result files.
'use strict';
const test = require('node:test');
const assert = require('node:assert');
const fs = require('node:fs');
const path = require('node:path');
require('../site/data.js');

const read = (p) => fs.readFileSync(path.join(__dirname, '..', p), 'utf8').replace(/\r/g, '');
const num = (s) => Number(s.replace(/,/g, ''));
function match(text, re, what) {
  const m = text.match(re);
  assert.ok(m, `not found: ${what}`);
  return m;
}

function chaosRun(file) {
  const t = read(file);
  return {
    scenarios: num(match(t, /^scenarios\s+(\d+)/m, `${file} scenarios`)[1]),
    violations: num(match(t, /^linearizability violations\s+(\d+)/m, `${file} violations`)[1]),
  };
}

function fromSources() {
  const chaos = read('results/chaos.txt');
  const faults = match(chaos, /faults injected\s+\d+\n((?:  \S+\s+\d+\n)+)/, 'fault list')[1]
    .trim().split('\n').map((l) => l.trim().split(/\s+/)[0]);

  const bugs = ['follower-reads', 'forget-vote', 'commit-old-term'].map((id) => {
    const t = read(`results/bug-${id}.txt`);
    const m = match(t, new RegExp(`bug ${id} caught in (\\d+) of (\\d+) scenarios`), id);
    match(t, /# unverified \(checker timed out\): 0/, `${id}: 0 unverified`);
    return { id, caught: num(m[1]), of: num(m[2]) };
  });

  const race = read('results/race-wsl.txt');
  assert.ok(!/DATA RACE/.test(race), 'race-wsl.txt reports a race');
  const runs = (race.match(/^== run \d+:.*go test -race -count=1 /gm) || []).length;
  assert.strictEqual((race.match(/^exit 0$/gm) || []).length, runs, 'every race run passed');

  const tables = read('bench/results/tables.md');
  const cell = '([\\d,]+) \\(([\\d,]+)–([\\d,]+)\\)';
  const closed = (nodes, workload, config) => {
    const name = config === 'default' ? 'default \\(all -pipelining\\)' : config;
    const re = new RegExp(`^\\| ${nodes} \\| ${workload} \\| ${name} \\| ${cell} \\|`, 'm');
    return match(tables, re, `${nodes} ${workload} ${config}`).slice(1, 4).map(num);
  };
  const throughput = [];
  for (const nodes of [3, 5]) {
    for (const workload of ['100% writes', '50/50', '100% reads']) {
      throughput.push({ nodes, workload, baseline: closed(nodes, workload, 'baseline'), default: closed(nodes, workload, 'default') });
    }
  }

  const loadPercent = num(match(tables, /^## Open loop at (\d+)%/m, 'open-loop heading')[1]);
  const open = tables.slice(tables.indexOf('## Open loop'));
  const rows = [3, 5].map((nodes) => {
    const range = '[\\d.]+ \\([\\d.]+–[\\d.]+\\)';
    const re = new RegExp(`^\\| ${nodes} \\| 100% reads \\| ([\\d,]+) \\| [^|]+\\| ${range} \\| ${range} \\| ([\\d.]+) \\(([\\d.]+)–([\\d.]+)\\)`, 'm');
    const m = match(open, re, `read p99, ${nodes} nodes`);
    return { nodes, offered: num(m[1]), p99: num(m[2]), min: num(m[3]), max: num(m[4]) };
  });

  const results = read('bench/results/results.md');
  const load = match(results, /(\d+) clients, (\d+)-byte values, (\d+) keys, (\d+) s warmup, (\d+) s measured\. Each cell is the median of (\d+) runs/, 'load settings');
  const cpu = match(read('bench/results/environment.md'), /CPU: .*(i\d-\w+)/, 'cpu')[1];

  const pauses = read('bench/results/followup/pauses.txt').split('\n')
    .map((l) => l.match(/^\s+(?:liveness|sweep)\/\S+\/ [\d.]+ (\d+) /))
    .filter(Boolean).map((m) => num(m[1]));
  assert.ok(pauses.length > 0, 'no pauses listed');

  return {
    chaos: { all: chaosRun('results/chaos.txt'), membership: chaosRun('results/chaos-membership.txt'), faults },
    bugs,
    race: { runs, count: 1 },
    throughput,
    readLatency: { loadPercent, rows },
    setup: {
      cpu, clients: num(load[1]), valueBytes: num(load[2]), keys: num(load[3]),
      warmupSec: num(load[4]), measuredSec: num(load[5]), runs: num(load[6]),
    },
    pauses: { minSec: Math.min(...pauses), maxSec: Math.max(...pauses) },
  };
}

test('every number in data.js matches its source file', () => {
  assert.deepStrictEqual(globalThis.RAFT_DATA.results, fromSources());
});

test('the page does not hard-code result numbers', () => {
  const html = read('site/index.html');
  const known = ['2,000', '1,000', '200/200', '80/200', '20/200', '7,931', '9,848', '40,774', '3.7 ms', '4.1 ms'];
  for (const n of known) assert.ok(!html.includes(n), `index.html hard-codes ${n}; put it in data.js`);
});
