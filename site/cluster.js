// Draws the simulation in sim.js and connects the buttons to it.
(function () {
  'use strict';
  const { Cluster, N } = globalThis.RaftSim;
  const $ = (id) => document.getElementById(id);
  const svg = $('cluster');
  const reduced = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const sim = new Cluster(7);

  const R = 46;
  const pos = Array.from({ length: N }, (_, i) => {
    const a = ((-90 + i * 72) * Math.PI) / 180;
    return { x: 320 + 220 * Math.cos(a), y: 308 + 220 * Math.sin(a) };
  });
  const ICON = { leader: '★', follower: '●', candidate: '◆', precandidate: '◇', down: '✕' };
  const NAME = { leader: 'Leader', follower: 'Follower', candidate: 'Candidate', precandidate: 'Pre-vote', down: 'Down' };
  const CIRC = 2 * Math.PI * (R + 8);

  function el(tag, attrs = {}, parent, text) {
    const node = document.createElementNS('http://www.w3.org/2000/svg', tag);
    for (const [k, v] of Object.entries(attrs)) node.setAttribute(k, v);
    if (text !== undefined) node.textContent = text;
    if (parent) parent.append(node);
    return node;
  }

  const links = [];
  const linkLayer = el('g', {}, svg);
  for (let a = 0; a < N; a++) {
    for (let b = a + 1; b < N; b++) {
      links.push({ a, b, line: el('line', { x1: pos[a].x, y1: pos[a].y, x2: pos[b].x, y2: pos[b].y, class: 'link' }, linkLayer) });
    }
  }
  const msgLayer = el('g', {}, svg);
  const views = pos.map((p, i) => {
    const g = el('g', { transform: `translate(${p.x} ${p.y})` }, svg);
    el('circle', { r: R, class: 'body' }, g);
    const ring = el('circle', { r: R + 8, class: 'timer', transform: 'rotate(-90)', 'stroke-dasharray': CIRC }, g);
    const icon = el('text', { y: 2, class: 'icon' }, g);
    const term = el('text', { y: 30, class: 'term' }, g);
    const role = el('text', { y: R + 31, class: 'role' }, g);
    const log = el('g', { transform: `translate(0 ${R + 40})` }, g);
    const cells = Array.from({ length: 6 }, (_, k) => {
      const cg = el('g', { transform: `translate(${-77 + k * 26} 0)` }, log);
      return { g: cg, box: el('rect', { width: 24, height: 24, rx: 4 }, cg), text: el('text', { x: 12, y: 17 }, cg) };
    });
    return { g, ring, icon, term, role, cells };
  });
  const dots = [];
  let shown = '';

  function render() {
    for (const l of links) {
      l.line.classList.toggle('cut', sim.group[l.a] !== sim.group[l.b]);
    }
    sim.nodes.forEach((n, i) => {
      const v = views[i];
      const state = n.alive ? n.role : 'down';
      v.g.setAttribute('class', `node ${state}`);
      v.icon.textContent = ICON[state];
      v.term.textContent = `T${n.term}`;
      v.role.textContent = `n${i + 1} ${NAME[state]}`;
      const left = n.alive && n.role !== 'leader' ? Math.max(0, n.timer / n.timeout) : 0;
      v.ring.setAttribute('stroke-dashoffset', CIRC * (1 - left));
      const from = Math.max(0, n.log.length - v.cells.length);
      v.cells.forEach((c, k) => {
        const e = n.log[from + k];
        const done = e && from + k < n.commit;
        c.g.setAttribute('class', e ? (done ? 'entry committed' : 'entry pending') : 'entry empty');
        // Writes show their number, the term-start no-op a dot.
        c.text.textContent = !e ? '' : e.label === '∅' ? (done ? '✓' : '·') : (done ? '✓' : '') + e.label.slice(1);
      });
    });
    const flying = sim.msgs.filter((m) => sim.linked(m.from, m.to));
    flying.forEach((m, i) => {
      const dot = dots[i] || (dots[i] = el('circle', { r: 7 }, msgLayer));
      const k = 1 - m.left / m.total;
      const a = pos[m.from];
      const b = pos[m.to];
      dot.setAttribute('cx', a.x + (b.x - a.x) * k);
      dot.setAttribute('cy', a.y + (b.y - a.y) * k);
      const kind = /ote/.test(m.type) ? 'vote' : m.type === 'appendReply' ? 'reply' : 'append';
      dot.setAttribute('class', `msg ${kind}`);
    });
    dots.forEach((d, i) => { if (i >= flying.length) d.setAttribute('class', 'msg off'); });
    const last = sim.events[sim.events.length - 1] || '';
    if (last !== shown) {
      shown = last;
      $('caption').textContent = last;
    }
    const label = sim.partitioned() ? 'Heal' : 'Partition';
    if ($('partition').textContent !== label) $('partition').textContent = label;
  }

  // ---- autoplay, until the first click ----
  let autoplay = !reduced;
  let sinceWrite = 0;
  let sinceKill = 0;
  const status = () => {
    $('autoplay').textContent = reduced ? 'Motion reduced: each button shows the result' : autoplay ? 'Autoplay' : 'You are in control';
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
    sim.say('Cluster reset.');
  }));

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
