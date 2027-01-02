// node --test site-tests/*.test.js
'use strict';
const test = require('node:test');
const assert = require('node:assert');
require('../site/sim.js');
const { Cluster } = globalThis.RaftSim;

const seeds = Array.from({ length: 50 }, (_, i) => i + 1);

function settled(seed) {
  const c = new Cluster(seed);
  c.run(8000);
  assert.ok(c.leader(), `seed ${seed}: no leader`);
  return c;
}

test('a minority partition cannot elect a leader', () => {
  for (const seed of seeds) {
    const c = settled(seed);
    // Cut off two followers, not the leader.
    const a = (c.leader().id + 1) % 5;
    const minority = [a, (a + 1) % 5];
    c.group = c.group.map((_, i) => (minority.includes(i) ? 1 : 0));
    const term = c.leader().term;
    for (let t = 0; t < 30000; t += 20) {
      c.step(20);
      for (const i of minority) assert.notStrictEqual(c.nodes[i].role, 'leader', `seed ${seed}`);
    }
    // PreVote: they never even raise their term.
    for (const i of minority) assert.strictEqual(c.nodes[i].term, term, `seed ${seed}`);
  }
});

test('a leader in a minority partition cannot commit', () => {
  for (const seed of seeds) {
    const c = settled(seed);
    const old = c.leader();
    c.partition();
    const before = old.commit;
    c.run(20000);
    const fresh = c.leader();
    assert.notStrictEqual(fresh, old, `seed ${seed}: the majority elects its own leader`);
    assert.strictEqual(c.write(), 2, `seed ${seed}: both sides accept the write`);
    const majorityBefore = fresh.commit;
    c.run(20000);
    assert.strictEqual(old.commit, before, `seed ${seed}: the minority committed`);
    assert.ok(fresh.commit > majorityBefore, `seed ${seed}: the majority did not commit`);
  }
});

test('a node with a stale log cannot win an election', () => {
  for (const seed of seeds) {
    const c = settled(seed);
    const stale = c.nodes[(c.leader().id + 1) % 5];
    c.group[stale.id] = 1;
    c.write();
    c.write();
    c.run(3000);
    c.heal();
    c.msgs = [];
    assert.ok(stale.log.length < c.leader().log.length, `seed ${seed}: setup`);
    // Skip PreVote, so that the vote rule alone has to stop it.
    c.campaign(stale);
    for (let t = 0; t < 700; t += 20) {
      c.step(20);
      assert.notStrictEqual(stale.role, 'leader', `seed ${seed}`);
    }
  }
});

test('old-term entries are not committed by counting replicas', () => {
  const c = new Cluster(1);
  const n = c.nodes[0];
  Object.assign(n, { role: 'leader', term: 4, commit: 0, log: [{ index: 1, term: 2, label: 'old' }] });
  n.match = [0, 1, 1, 1, 0]; // the old entry is on four of five nodes
  n.next = [2, 2, 2, 2, 1];
  c.advanceCommit(n);
  assert.strictEqual(n.commit, 0);
  // An entry of the leader's own term on a majority commits both.
  n.log.push({ index: 2, term: 4, label: '∅' });
  n.match = [0, 2, 2, 0, 0];
  c.advanceCommit(n);
  assert.strictEqual(n.commit, 2);
});

test('safety holds under random crashes, partitions and writes', () => {
  for (let seed = 1; seed <= 300; seed++) {
    const c = new Cluster(seed);
    const leaders = new Map(); // term -> node
    const committed = []; // index -> term:label
    let pick = seed;
    for (let t = 0; t < 60000; t += 20) {
      if (t % 700 === 0) {
        pick = (pick * 48271) % 2147483647;
        const action = pick % 6;
        if (action === 0) c.killLeader();
        else if (action === 1) c.partition();
        else if (action === 2) c.heal();
        else c.write();
      }
      c.step(20);
      for (const n of c.nodes) {
        if (n.role === 'leader') {
          if (!leaders.has(n.term)) leaders.set(n.term, n.id);
          assert.strictEqual(leaders.get(n.term), n.id, `seed ${seed}: two leaders in term ${n.term}`);
        }
        n.log.forEach((e, i) => assert.strictEqual(e.index, i + 1, `seed ${seed}: entry without its index`));
        assert.ok(c.term() >= n.term, `seed ${seed}: the header term is behind a node`);
        for (let i = 0; i < n.commit; i++) {
          const e = n.log[i].term + ':' + n.log[i].label;
          if (committed[i] === undefined) committed[i] = e;
          assert.strictEqual(e, committed[i], `seed ${seed}: committed entry ${i + 1} changed`);
        }
      }
    }
  }
});

test('a replaced entry is marked as overwritten, for a while', () => {
  const c = settled(1);
  const old = c.leader();
  c.partition();
  c.run(20000);
  c.write(); // both leaders take it: the old one can never commit its copy
  c.run(3000);
  const index = old.log.length;
  c.heal();
  for (let t = 0; t < 5000 && !old.overwritten; t += 20) c.step(20);
  assert.ok(old.overwritten, 'nothing was marked');
  assert.ok(old.overwritten.from <= index && old.overwritten.to === index);
  c.run(4000);
  assert.strictEqual(old.overwritten, null);
});
