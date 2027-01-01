'use strict';

const $ = (id) => document.getElementById(id);
const SVG = 'http://www.w3.org/2000/svg';
const R = 66;

let state = { nodes: [], minority: [] };
let selected = '';
let lastCommit = 0;
const shown = new Map(); // node id -> {g, x, y}

function el(tag, attrs = {}, parent) {
  const e = document.createElementNS(SVG, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (parent) parent.appendChild(e);
  return e;
}

const label = (id) => id.toUpperCase();
const roleClass = (n) => (n.up ? n.role : 'down');
const roleText = (n) => {
  if (!n.up) return 'DOWN';
  if (n.learner) return 'LEARNER';
  if (!n.member) return 'JOINING';
  return n.role.toUpperCase();
};

// Each role has its own shape, so roles never rely on color alone.
function icon(n, g) {
  g.replaceChildren();
  if (!n.up) {
    el('path', { d: 'M-13 -13 L13 13 M13 -13 L-13 13', class: 'icon', 'stroke-width': 7, 'stroke-linecap': 'round' }, g);
  } else if (n.role === 'leader') {
    el('path', { d: 'M-22 12 L-26 -14 L-11 -2 L0 -20 L11 -2 L26 -14 L22 12 Z', class: 'icon' }, g);
  } else if (n.role !== 'follower') {
    el('text', { class: 'icon', y: 11 }, g).textContent = '?';
  } else if (n.learner || !n.member) {
    el('circle', { r: 12, fill: 'none', 'stroke-width': 4, 'stroke-dasharray': '6 5', stroke: 'currentColor' }, g);
  } else {
    el('circle', { r: 11, class: 'icon' }, g);
  }
}

function place(i, count) {
  const a = -Math.PI / 2 + (2 * Math.PI * i) / count;
  return [400 + 270 * Math.cos(a), 300 + 215 * Math.sin(a)];
}

function makeNode(id) {
  const g = el('g', { class: 'node' }, $('nodes'));
  el('circle', { class: 'halo', r: R + 9, 'stroke-width': 2 }, g);
  el('circle', { class: 'body', r: R }, g);
  el('g', { class: 'glyph', transform: 'translate(0,-34)' }, g);
  el('text', { class: 'id', y: 8 }, g);
  el('text', { class: 'role', y: 28 }, g);
  el('text', { class: 'info', y: 46 }, g);
  g.addEventListener('click', () => { selected = selected === id ? '' : id; render(); });
  return { g };
}

function drawRing() {
  const ids = new Set(state.nodes.map((n) => n.id));
  for (const [id, v] of shown) {
    if (!ids.has(id)) { v.g.remove(); shown.delete(id); }
  }
  if (!ids.has(selected)) selected = '';
  state.nodes.forEach((n, i) => {
    if (!shown.has(n.id)) shown.set(n.id, makeNode(n.id));
    const v = shown.get(n.id);
    [v.x, v.y] = place(i, state.nodes.length);
    v.g.setAttribute('transform', `translate(${v.x},${v.y})`);
    v.g.setAttribute('class', `node ${roleClass(n)}${n.learner ? ' learner' : ''}${n.id === selected ? ' selected' : ''}`);
    v.g.dataset.id = n.id;
    icon(n, v.g.querySelector('.glyph'));
    v.g.querySelector('.id').textContent = label(n.id);
    v.g.querySelector('.role').textContent = roleText(n);
    v.g.querySelector('.info').textContent = `term ${n.term} · #${n.commit}`;
  });

  const links = $('links');
  links.replaceChildren();
  const cut = new Set(state.minority || []);
  for (let i = 0; i < state.nodes.length; i++) {
    for (let j = i + 1; j < state.nodes.length; j++) {
      const a = shown.get(state.nodes[i].id), b = shown.get(state.nodes[j].id);
      const broken = cut.has(state.nodes[i].id) !== cut.has(state.nodes[j].id);
      el('line', { x1: a.x, y1: a.y, x2: b.x, y2: b.y, class: broken ? 'link cut' : 'link' }, links);
    }
  }
}

// Pulses are inferred: when the leader's commit index advances, draw one to
// each node it can reach.
function pulse() {
  const leader = state.nodes.find((n) => n.id === state.leader);
  if (!leader) return;
  const advanced = leader.commit > lastCommit;
  lastCommit = leader.commit;
  if (advanced) pulseFrom(leader, 5);
}

function pulseFrom(leader, r) {
  const cut = new Set(state.minority || []);
  const from = shown.get(leader.id);
  for (const n of state.nodes) {
    if (n.id === leader.id || !n.up || cut.has(n.id) !== cut.has(leader.id)) continue;
    const to = shown.get(n.id);
    const dot = el('circle', { r, class: 'pulse' }, $('pulses'));
    const anim = dot.animate(
      [{ transform: `translate(${from.x}px,${from.y}px)` }, { transform: `translate(${to.x}px,${to.y}px)` }],
      { duration: 450, easing: 'ease-in-out' });
    anim.onfinish = () => dot.remove();
  }
}

// Heartbeats: a smaller pulse each second from whoever leads.
setInterval(() => {
  const leader = state.nodes.find((n) => n.id === state.leader && n.up);
  if (leader && !document.hidden) pulseFrom(leader, 3);
}, 1000);

function bar(kind, value, max) {
  const pct = max ? Math.round((100 * value) / max) : 0;
  return `<div class="bar ${kind}" title="${kind} ${value}"><i style="width:${pct}%"></i><span>${value}</span></div>`;
}

// Only numbers and server-generated node IDs go into this markup.
function drawPanel() {
  const max = Math.max(0, ...state.nodes.map((n) => n.lastIndex));
  $('rows').innerHTML = state.nodes.map((n) => `
    <tr>
      <td><b>${label(n.id)}</b></td>
      <td>${roleText(n).toLowerCase()}</td>
      <td class="bars">${bar('commit', n.commit, max)}${bar('applied', n.applied, max)}</td>
      <td title="${n.logEntries} entries in memory">${n.lastIndex}</td>
      <td>${n.hbAgeMs < 0 ? '–' : n.hbAgeMs < 1000 ? `${n.hbAgeMs} ms` : `${(n.hbAgeMs / 1000).toFixed(1)} s`}</td>
    </tr>`).join('');
  const voters = state.nodes.filter((n) => n.member && !n.learner).map((n) => label(n.id));
  const learners = state.nodes.filter((n) => n.learner).map((n) => label(n.id));
  $('members').textContent = `members: ${voters.join(' ') || '–'}   ·   learners: ${learners.join(' ') || 'none'}`;
}

function render() {
  $('term').textContent = state.term || '–';
  $('leader').textContent = state.leader ? label(state.leader) : 'none';
  const cut = state.minority || [];
  $('partition').hidden = cut.length === 0;
  $('partition').textContent = `partitioned: ${cut.map(label).join(' ')} cut off`;
  $('controls').hidden = !state.demo;
  document.querySelectorAll('.resize').forEach((b) => { b.hidden = !state.resize; });
  $('load').textContent = `Load: ${state.load ? 'on' : 'off'}`;
  $('load').setAttribute('aria-pressed', String(!!state.load));
  $('restart').textContent = selected ? `Restart ${label(selected)}` : 'Restart';
  $('remove').textContent = selected ? `Remove ${label(selected)}` : 'Remove node';
  drawRing();
  drawPanel();
}

async function control(action, extra = {}) {
  const res = await fetch('api/control', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ action, node: selected, ...extra }),
  });
  return res.ok ? '' : (await res.text()).trim();
}

document.querySelectorAll('button[data-action]').forEach((b) => {
  b.addEventListener('click', () => { b.blur(); control(b.dataset.action); });
});

$('kv').addEventListener('submit', async (e) => {
  e.preventDefault();
  const action = e.submitter ? e.submitter.value : 'put';
  $('result').textContent = '…';
  const err = await control(action, { key: $('key').value, value: $('value').value });
  $('result').textContent = err || 'done, see timeline';
});

document.addEventListener('keydown', (e) => {
  if (!state.demo || e.repeat || e.ctrlKey || e.metaKey || e.altKey || e.target.tagName === 'INPUT') return;
  const action = { k: 'kill-leader', h: 'heal', r: 'reset' }[e.key.toLowerCase()];
  if (action) control(action);
});

const source = new EventSource('events');
let seen = 0;
source.addEventListener('open', () => { $('link').textContent = 'live'; });
source.addEventListener('error', () => { $('link').textContent = 'disconnected'; });
source.addEventListener('state', (e) => {
  const next = JSON.parse(e.data);
  state = { ...next, nodes: next.nodes || [] };
  if (!state.nodes.length) lastCommit = 0;
  render();
  pulse();
});
source.addEventListener('log', (e) => {
  const ev = JSON.parse(e.data);
  if (ev.seq <= seen) return; // replayed after a reconnect
  seen = ev.seq;
  const li = document.createElement('li');
  li.className = ev.kind;
  const time = document.createElement('time');
  time.textContent = ev.time;
  li.append(time, ev.text);
  const list = $('events');
  list.prepend(li); // newest first
  while (list.children.length > 200) list.lastChild.remove();
});
// A restarted server numbers events from 1 again.
source.addEventListener('open', () => { seen = 0; $('events').replaceChildren(); });
