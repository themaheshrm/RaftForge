// Draws the simulation in sim.js and connects the buttons to it.
(function () {
  'use strict';
  const { Cluster, N } = globalThis.RaftSim;
  const $ = (id) => document.getElementById(id);
  const svg = $('cluster');
  const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const sim = new Cluster(7);

  const R = 32;
  const MID = { x: 220, y: 218 };
  const pos = Array.from({ length: N }, (_, i) => {
    const a = ((-90 + i * 72) * Math.PI) / 180;
    return { x: MID.x + 160 * Math.cos(a), y: MID.y + 160 * Math.sin(a) };
  });
  const NAME = { leader: 'Leader', follower: 'Follower', candidate: 'Candidate', precandidate: 'Pre-vote', down: 'Down' };
  const MARK = { leader: '★ ', follower: '', candidate: '◆ ', precandidate: '◇ ', down: '✕ ' };
  const CIRC = 2 * Math.PI * (R + 6);
  const CELLS = 6;

  function el(tag, attrs = {}, parent, text) {
    const node = document.createElementNS('http://www.w3.org/2000/svg', tag);
    for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
    if (text !== undefined) node.textContent = text;
    if (parent) parent.append(node);
    return node;
  }
  // Writes to the DOM only on a change: this runs every frame.
  const text = (node, value) => { if (node.textContent !== value) node.textContent = value; };
  const attr = (node, name, value) => { if (node.getAttribute(name) !== String(value)) node.setAttribute(name, value); };

  const glow = el('radialGradient', { id: 'glow' }, el('defs', {}, svg));
  el('stop', { offset: '45%', 'stop-color': '#FBBF24', 'stop-opacity': '.55' }, glow);
  el('stop', { offset: '100%', 'stop-color': '#FBBF24', 'stop-opacity': '0' }, glow);

  /** The curve between nodes a and b (a < b), as a quadratic Bezier. */
  function curve(a, b) {
    const p = pos[a];
    const q = pos[b];
    const m = { x: (p.x + q.x) / 2, y: (p.y + q.y) / 2 };
    const near = (b - a) === 1 || (b - a) === N - 1;
    const dx = near ? MID.x - m.x : p.y - q.y;
    const dy = near ? MID.y - m.y : q.x - p.x;
    const len = Math.hypot(dx, dy) || 1;
    return { p, q, c: { x: m.x + (dx / len) * 24, y: m.y + (dy / len) * 24 } };
  }
  function at({ p, q, c }, t) {
    const u = 1 - t;
    return { x: u * u * p.x + 2 * u * t * c.x + t * t * q.x, y: u * u * p.y + 2 * u * t * c.y + t * t * q.y };
  }

  const links = [];
  const curves = {};
  const linkLayer = el('g', {}, svg);
  for (let a = 0; a < N; a++) {
    for (let b = a + 1; b < N; b++) {
      const k = curve(a, b);
      curves[`${a}-${b}`] = k;
      links.push({ a, b, path: el('path', { d: `M${k.p.x} ${k.p.y}Q${k.c.x} ${k.c.y} ${k.q.x} ${k.q.y}`, class: 'link' }, linkLayer) });
    }
  }
  const msgLayer = el('g', {}, svg);
  const views = pos.map((p, i) => {
    const g = el('g', { transform: `translate(${p.x} ${p.y})` }, svg);
    el('circle', { r: 56, class: 'halo', fill: 'url(#glow)' }, g);
    el('circle', { r: R, class: 'under' }, g);
    el('circle', { r: R, class: 'body' }, g);
    const ring = el('circle', { r: R + 6, class: 'timer', transform: 'rotate(-90)', 'stroke-dasharray': CIRC }, g);
    el('path', { d: 'M-15 -15 15 15M15 -15 -15 15', class: 'cross' }, g);
    el('text', { y: 6, class: 'name' }, g, `N${i + 1}`);
    const role = el('text', { y: R + 19, class: 'role' }, g);
    const log = el('g', { transform: `translate(${-(CELLS * 20 - 2) / 2} ${R + 26})` }, g);
    const cells = Array.from({ length: CELLS }, (_, k) => {
      const cg = el('g', { transform: `translate(${k * 20} 0)` }, log);
      el('rect', { width: 18, height: 14, rx: 7 }, cg);
      return { g: cg, text: el('text', { x: 9, y: 10.5 }, cg) };
    });
    return { g, ring, role, cells };
  });
  const comets = [];

  // The log shows a short form of each message; screen readers get the whole.
  const SHORT = [
    [/^(N\d) won a majority and leads (term \d+)\.$/, '$1 elected leader · $2'],
    [/^(N\d) is asking for votes in (term \d+)\.$/, '$1 requests votes · $2'],
    [/^Write (w\d+) reached leader (N\d).*$/, 'write $1 → $2 · pending'],
    [/^Committed: (.*)\. A majority has stored it\.$/, 'committed $1 · majority'],
    [/^Leader (N\d) crashed.*$/, '$1 crashed · leader down'],
    [/^(N\d) restarted\.$/, '$1 restarted'],
    [/^Network split: (N\d) and (N\d).*$/, 'partition · $1 $2 cut off'],
    [/^Network healed\.$/, 'network healed'],
    [/^No leader right now.*$/, 'write refused · no leader'],
    [/^There is no leader to kill.*$/, 'no leader to kill'],
    [/^Cluster reset\.$/, 'cluster reset'],
  ];

  // ---- event log: newest on top, with the simulated time of each line ----
  let clock = 0;
  const say = sim.say.bind(sim);
  sim.say = (message) => {
    say(message);
    const line = message.replace(/\bn([1-5])\b/g, 'N$1');
    const item = document.createElement('li');
    const time = document.createElement('span');
    time.textContent = `[t+${(clock / 1000).toFixed(1)}s]`;
    const short = SHORT.find(([re]) => re.test(line));
    item.append(time, ` ${short ? line.replace(...short) : line}`);
    $('log').prepend(item);
    while ($('log').children.length > 5) $('log').lastChild.remove();
    $('caption').textContent = line;
  };
  const step = sim.step.bind(sim);
  sim.step = (dt) => {
    clock += dt;
    step(dt);
  };

  function render() {
    for (const l of links) {
      l.path.classList.toggle('cut', sim.group[l.a] !== sim.group[l.b]);
    }
    sim.nodes.forEach((n, i) => {
      const v = views[i];
      const state = n.alive ? n.role : 'down';
      attr(v.g, 'class', `node ${state}`);
      text(v.role, `${MARK[state]}${NAME[state]} · T${n.term}`);
      const left = n.alive && n.role !== 'leader' ? Math.max(0, n.timer / n.timeout) : 0;
      attr(v.ring, 'stroke-dashoffset', (CIRC * (1 - left)).toFixed(1));
      attr(v.ring, 'visibility', left ? 'visible' : 'hidden');
      const from = Math.max(0, n.log.length - v.cells.length);
      v.cells.forEach((c, k) => {
        const e = n.log[from + k];
        const done = e && from + k < n.commit;
        attr(c.g, 'class', e ? (done ? 'entry committed' : 'entry pending') : 'entry empty');
        // Writes show their number, the term-start no-op a dot or a tick.
        text(c.text, !e ? '' : e.label === '∅' ? (done ? '✓' : '·') : e.label.slice(1));
      });
    });
    text($('term'), String(Math.max(...sim.nodes.map((n) => n.term))));
    const flying = sim.msgs.filter((m) => sim.linked(m.from, m.to));
    flying.forEach((m, i) => {
      let c = comets[i];
      if (!c) {
        const g = el('g', {}, msgLayer);
        c = comets[i] = { g, tail: el('path', { class: 'tail' }, g), halo: el('circle', { r: 8, class: 'aura' }, g), head: el('circle', { r: 3.5 }, g) };
      }
      const forward = m.from < m.to;
      const path = curves[forward ? `${m.from}-${m.to}` : `${m.to}-${m.from}`];
      const k = 1 - Math.max(0, m.left) / m.total;
      const spot = (t) => at(path, forward ? t : 1 - t);
      const head = spot(k);
      const mid = spot(Math.max(0, k - 0.09));
      const end = spot(Math.max(0, k - 0.18));
      c.tail.setAttribute('d', `M${end.x} ${end.y}L${mid.x} ${mid.y}L${head.x} ${head.y}`);
      for (const dot of [c.halo, c.head]) {
        dot.setAttribute('cx', head.x);
        dot.setAttribute('cy', head.y);
      }
      const kind = /ote/.test(m.type) ? 'vote' : m.type === 'appendReply' ? 'reply' : 'append';
      attr(c.g, 'class', `msg ${kind}`);
    });
    comets.forEach((c, i) => { if (i >= flying.length) attr(c.g, 'class', 'msg off'); });
    text($('partition').querySelector('.lbl'), sim.partitioned() ? 'Heal' : 'Partition');
  }

  // ---- autoplay, until the first click ----
  let autoplay = !reduced;
  let sinceWrite = 0;
  let sinceKill = 0;
  const status = () => {
    $('autoplay').textContent = reduced ? 'motion reduced' : autoplay ? 'autoplay' : 'you are in control';
  };
  function script(dt) {
    sinceWrite += dt;
    sinceKill += dt;
    if (sinceKill > 16000 && sim.nodes.every((n) => n.alive)) {
      sinceKill = 0;
      sim.killLeader();
    } else if (sinceWrite > 3200 && sim.leader()) {
      sinceWrite = 0;
      sim.write();
    }
  }

  /** Without motion: run ahead until a majority has a leader, then show it. */
  function settle() {
    const led = () => sim.nodes.some((n) => n.alive && n.role === 'leader' &&
      sim.nodes.filter((p) => sim.linked(n.id, p.id)).length >= 3);
    sim.run(1500);
    for (let t = 0; t < 60000 && !led(); t += 200) sim.run(200);
    sim.run(1500);
    // Crashed nodes stay down until the next action.
    for (const n of sim.nodes) if (!n.alive) n.restartIn = Infinity;
    render();
  }

  function act(action) {
    autoplay = false;
    status();
    if (reduced) {
      for (const n of sim.nodes) if (!n.alive) sim.restart(n.id);
      sim.run(1500);
    }
    action();
    if (reduced) settle();
    else render();
  }

  $('kill').addEventListener('click', () => act(() => sim.killLeader()));
  $('write').addEventListener('click', () => act(() => sim.write()));
  $('partition').addEventListener('click', () => act(() => (sim.partitioned() ? sim.heal() : sim.partition())));
  $('reset').addEventListener('click', () => act(() => {
    sim.reset();
    clock = 0;
    $('log').replaceChildren();
    sim.say('Cluster reset.');
  }));

  // Single-key shortcuts, only while focus is inside the panel (WCAG 2.1.4).
  const KEYS = { k: 'kill', w: 'write', p: 'partition', r: 'reset' };
  $('sim').addEventListener('keydown', (e) => {
    if (e.ctrlKey || e.metaKey || e.altKey || e.repeat) return;
    const id = KEYS[e.key.toLowerCase()];
    if (!id) return;
    e.preventDefault();
    $(id).click();
  });

  status();
  if (reduced) {
    settle();
    sim.write();
    settle();
    return;
  }

  // ---- animation, only while the simulation is on screen ----
  let frame = 0;
  let last = 0;
  let visible = false;
  function tick(now) {
    const dt = last ? Math.min(50, now - last) : 16;
    last = now;
    if (autoplay) script(dt);
    sim.step(dt);
    render();
    frame = requestAnimationFrame(tick);
  }
  function play() {
    const should = visible && !document.hidden;
    if (should && !frame) {
      last = 0;
      frame = requestAnimationFrame(tick);
    } else if (!should && frame) {
      cancelAnimationFrame(frame);
      frame = 0;
    }
  }
  new IntersectionObserver(([e]) => {
    visible = e.isIntersecting;
    play();
  }).observe($('sim'));
  document.addEventListener('visibilitychange', play);
  render();
})();
