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
    const svg = ['g', 'rect', 'line', 'text'].includes(tag);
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
  for (const f of r.chaos.faults) $('faults').append(el('li', {}, f));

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
    $('tiles').append(el('div', { class: 'tile' }, el('dt', {}, label), dd));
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
      el('h4', {}, title), el('p', {}, text),
      el('p', { class: 'rate' }, el('strong', {}, `${b.caught}/${b.of}`), ' scenarios caught it'),
      el('span', { class: 'stamp' }, 'CAUGHT')));
  }

  // ---- performance ----
  const body = document.querySelector('#table tbody');
  const cell = ([mid, lo, hi]) => el('td', {}, el('strong', {}, fmt(mid)), el('span', {}, `${fmt(lo)}–${fmt(hi)}`));
  for (const t of r.throughput) {
    body.append(el('tr', {}, el('th', { scope: 'row' }, `${t.nodes}, ${t.workload}`), cell(t.baseline), cell(t.default)));
  }

  const W = 360;
  const BAR = 250; // widest bar, leaving room for its label
  const max = Math.max(...r.throughput.map((t) => t.default[2]));
  const x = (v) => (v / max) * BAR;
  const chart = $('chart');
  chart.setAttribute('viewBox', `0 0 ${W} ${r.throughput.length * 62}`);
  r.throughput.forEach((t, i) => {
    const y = i * 62;
    chart.append(el('text', { x: 0, y: y + 14, class: 'group' }, `${t.nodes} nodes, ${t.workload}`));
    [['base', t.baseline, 20], ['def', t.default, 38]].forEach(([cls, [mid, lo, hi], dy]) => {
      chart.append(
        el('rect', { x: 0, y: y + dy, width: Math.max(2, x(mid)), height: 14, rx: 3, class: cls }),
        el('line', { x1: x(lo), x2: x(hi), y1: y + dy + 7, y2: y + dy + 7, class: 'whisker' }),
        el('text', { x: Math.max(x(hi), x(mid)) + 6, y: y + dy + 11, class: 'value' }, fmt(mid)),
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
  $('stall-story').textContent = `I blamed slow runs on too much load. Later runs that recorded disk counters showed fsync stalls of ${p.minSec}–${p.maxSec} s, the likelier cause.`;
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

  // ---- count-up and stamps, once, on scroll ----
  if (!reduced) {
    const once = new IntersectionObserver((entries) => {
      for (const e of entries) {
        if (!e.isIntersecting) continue;
        once.unobserve(e.target);
        if (e.target.classList.contains('stamp')) {
          e.target.classList.add('go');
          continue;
        }
        const end = Number(e.target.dataset.count);
        const start = performance.now();
        const tick = (now) => {
          const k = Math.min(1, (now - start) / 1200);
          e.target.textContent = fmt(Math.floor(end * (1 - (1 - k) ** 3)));
          if (k < 1) requestAnimationFrame(tick);
        };
        requestAnimationFrame(tick);
      }
    }, { threshold: 0.6 });
    for (const node of document.querySelectorAll('[data-count], .stamp')) once.observe(node);
  }
})();
