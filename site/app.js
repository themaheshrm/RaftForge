// Fills the page from data.js, and handles the chart, count-up, copy buttons
// and pausing of animations. Runs before first paint, so nothing shifts.
(function () {
  'use strict';
  const data = globalThis.RAFT_DATA;
  const r = data.results;
  const $ = (id) => document.getElementById(id);
  const fmt = (n) => n.toLocaleString('en-US');
  const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const el = (tag, attrs = {}, ...kids) => {
    const svg = ['g', 'rect', 'line', 'text', 'svg', 'path'].includes(tag);
    const node = svg ? document.createElementNS('http://www.w3.org/2000/svg', tag) : document.createElement(tag);
    for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
    node.append(...kids);
    return node;
  };

  if (data.videoUrl) {
    $('video-link').href = data.videoUrl;
    $('video-link').hidden = false;
  }

  // ---- testing ----
  const ICONS = {
    crash: 'M9 1 3 9h4l-1 6 7-9H9z',
    restart: 'M13 8a5 5 0 1 1-2-4M11 1v3.5H7.5',
    split: 'M6 2v12M10 2v12M1 8h3M12 8h3',
    time: 'M8 2a6 6 0 1 0 0 12A6 6 0 0 0 8 2zm0 3v3l2 2',
    loss: 'M1 8h3m2.5 0h3m2.5 0h3',
    loop: 'M8 8C5 3 1 5 2 8s4 5 6 0 5-3 6 0-3 5-6 0',
  };
  const iconFor = {
    kill: 'crash', 'kill-leader': 'crash', 'crash-storm': 'crash', 'vote-crash': 'crash', restart: 'restart',
    partition: 'split', bridge: 'split', 'isolate-leader': 'split', latency: 'time', pause: 'time',
    'clock-skew': 'time', loss: 'loss', 'figure-8': 'loop',
  };
  for (const f of r.chaos.faults) {
    const icon = el('svg', { viewBox: '0 0 16 16', 'aria-hidden': 'true', focusable: 'false' },
      el('path', { d: ICONS[iconFor[f] || 'crash'] }));
    $('faults').append(el('li', {}, icon, f));
  }

  const total = r.chaos.all.scenarios + r.chaos.membership.scenarios;
  const violations = r.chaos.all.violations + r.chaos.membership.violations;
  const tiles = [
    [total, 'fault-injection scenarios'],
    [r.chaos.membership.scenarios, 'of them with membership changes'],
    [violations, 'linearizability violations'],
    [null, `race detector clean: no race reported in ${r.race.runs} runs`],
  ];
  for (const [value, label] of tiles) {
    const dd = el('dd', {}, value === null ? '✓' : fmt(value));
    if (value) dd.dataset.count = value;
    $('tiles').append(el('div', { class: value === violations || value === null ? 'tile pass' : 'tile' }, el('dt', {}, label), dd));
  }

  // ---- the strip under the hero ----
  const writes = r.throughput.find((t) => t.nodes === 5 && t.workload === '100% writes').default[0];
  const caughtBugs = r.bugs.filter((b) => b.caught > 0).length;
  const proof = [
    ['fault', fmt(total), 'fault scenarios', 'fault injection', total],
    ['pass', fmt(violations), 'linearizability violations', 'checked by Porcupine'],
    ['pass', `${caughtBugs}/${r.bugs.length}`, 'injected bugs caught', 'test of the tests'],
    ['pass', `~${(writes / 1000).toFixed(1)}K`, 'writes/s', '5 nodes, median'],
  ];
  for (const [cls, value, label, tag, count] of proof) {
    const num = el('strong', {}, value);
    if (count) num.dataset.count = count;
    $('proof').append(el('li', { class: `stat ${cls}` }, el('span', { class: 'tag' }, tag), num, el('span', { class: 'what' }, label)));
  }
  $('tiles-note').textContent = `In-memory backend. Race runs: go test -race -count=${r.race.count} ./...`;

  const bugText = {
    'follower-reads': ['Followers answer reads', 'A node serves reads from its own copy, which may be behind.'],
    'forget-vote': ['A vote is forgotten', 'A restarted node can vote twice in one term.'],
    'commit-old-term': ['Old entries counted', 'A leader commits an earlier term’s entry by counting copies.'],
  };
  for (const b of r.bugs) {
    const [title, text] = bugText[b.id];
    $('bugs').append(el('li', { class: 'card bug' },
      el('p', { class: 'badge' },
        el('span', { class: 'was', 'aria-hidden': 'true' }, 'INJECTED'),
        el('span', { class: 'now' }, `CAUGHT ${b.caught}/${b.of}`)),
      el('h4', {}, title), el('p', {}, text),
      el('p', { class: 'rate' }, el('strong', {}, `${b.caught}/${b.of}`), ' scenarios caught it')));
  }

  // ---- performance ----
  const body = document.querySelector('#table tbody');
  const cell = ([mid, lo, hi]) => el('td', {}, el('strong', {}, fmt(mid)), el('span', {}, `${fmt(lo)}–${fmt(hi)}`));
  for (const t of r.throughput) {
    body.append(el('tr', {}, el('th', { scope: 'row' }, `${t.nodes}, ${t.workload}`), cell(t.baseline), cell(t.default)));
  }

  // A wider drawing on wide screens, so that the text keeps its size.
  const W = matchMedia('(min-width: 40rem)').matches ? 560 : 340;
  const BAR = W - 56; // widest bar, leaving room for its label
  const max = Math.max(...r.throughput.map((t) => t.default[2]));
  const x = (v) => (v / max) * BAR;
  const chart = $('chart');
  chart.setAttribute('viewBox', `0 0 ${W} ${r.throughput.length * 62}`);
  r.throughput.forEach((t, i) => {
    const y = i * 62;
    chart.append(el('text', { x: 0, y: y + 14, class: 'group' }, `${t.nodes} nodes, ${t.workload}`));
    [['base', t.baseline, 21], ['def', t.default, 39]].forEach(([cls, [mid, lo, hi], dy]) => {
      const mark = y + dy + 7;
      chart.append(
        el('rect', { x: 0, y: y + dy, width: Math.max(2, x(mid)), height: 14, rx: 3, class: cls, style: `--i:${i}` }),
        el('path', { d: `M${x(lo)} ${mark}H${x(hi)}M${x(lo)} ${mark - 4}v8M${x(hi)} ${mark - 4}v8`, class: 'whisker' }),
        el('text', { x: Math.max(x(hi), x(mid)) + 8, y: y + dy + 11, class: 'value' }, fmt(mid)),
      );
    });
  });

  for (const row of r.readLatency.rows) {
    $('latency').append(el('div', { class: 'tile' },
      el('dt', {}, `${row.nodes} nodes at ${fmt(row.offered)} reads/s (${r.readLatency.loadPercent}% load); runs ranged ${row.min.toFixed(1)}–${row.max.toFixed(1)} ms`),
      el('dd', {}, `${row.p99.toFixed(1)} ms`)));
  }
  const p = r.pauses;
  $('not-reported').textContent = `Write and mixed p99 are not reported. On the benchmark disk, fsync stalls paused commits for ${p.minSec}–${p.maxSec} s at a time, so a p99 would mostly say whether a stall fell inside the measurement. The cause of the stalls is not established.`;
  $('stall-story').textContent = `Later runs that recorded disk counters showed fsync stalls of ${p.minSec}–${p.maxSec} s, the likelier cause.`;
  const s = r.setup;
  $('setup').textContent = `One laptop (${s.cpu}), WSL2, ext4, fsync on; all nodes and the load generator on it, over loopback. ${s.clients} clients, ${s.valueBytes}-byte values, ${fmt(s.keys)} keys, ${s.warmupSec} s warmup, ${s.measuredSec} s measured, ${s.runs} runs per cell.`;

  // ---- copy buttons ----
  for (const button of document.querySelectorAll('.copy')) {
    button.addEventListener('click', async () => {
      const code = button.parentElement.querySelector('code');
      let done = true;
      try {
        await navigator.clipboard.writeText(code.textContent);
      } catch {
        done = false;
        getSelection().selectAllChildren(code);
      }
      button.textContent = done ? 'Copied' : 'Selected';
      $('copy-status').textContent = done ? 'Copied to the clipboard.' : 'Copying failed. The text is selected.';
      setTimeout(() => { button.textContent = 'Copy'; }, 2000);
    });
  }

  // ---- motion: only while visible ----
  const watch = new IntersectionObserver((entries) => {
    for (const e of entries) e.target.classList.toggle('paused', !e.isIntersecting);
  });
  for (const node of document.querySelectorAll('[data-anim]')) watch.observe(node);
  const tab = () => document.documentElement.classList.toggle('tab-hidden', document.hidden);
  document.addEventListener('visibilitychange', tab);
  tab();

  // ---- scroll reveals, count-up, chart and bug badges, each once ----
  // Without this (reduced motion, or no observer) everything shows finished.
  if (reduced) return;

  function countUp(node) {
    const end = Number(node.dataset.count);
    const start = performance.now();
    const tick = (now) => {
      const k = Math.max(0, Math.min(1, (now - start) / 1200));
      node.textContent = fmt(Math.floor(end * (1 - (1 - k) ** 3)));
      if (k < 1) requestAnimationFrame(tick);
    };
    requestAnimationFrame(tick);
  }

  const once = new IntersectionObserver((entries) => {
    for (const e of entries) {
      if (!e.isIntersecting) continue;
      const t = e.target;
      once.unobserve(t);
      // One element can be both: a bug card fades in and then flips its badge.
      if (t.dataset.count) countUp(t);
      if (t.classList.contains('wait')) t.classList.replace('wait', 'go');
      if (t.classList.contains('reveal')) t.classList.add('in');
    }
  }, { threshold: 0.2 });

  const groups = 'main > section > .wrap, .proof, .bento, .split, #bugs, .incidents';
  for (const group of document.querySelectorAll(groups)) {
    const kids = [...group.children].filter((k) => !k.matches('.bento, .split, #bugs, .incidents, .sr'));
    kids.forEach((kid, i) => {
      // What is already on screen stays put.
      if (kid.getBoundingClientRect().top < innerHeight) return;
      kid.style.setProperty('--i', i);
      kid.classList.add('reveal');
      once.observe(kid);
    });
  }
  for (const node of [chart, ...document.querySelectorAll('.bug')]) {
    node.classList.add('wait');
    once.observe(node);
  }
  for (const node of document.querySelectorAll('[data-count]')) once.observe(node);
})();
