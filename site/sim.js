// A simplified model of Raft for the page's simulation. It is NOT the Go code
// in raft/: no snapshots, no membership changes, no disk, and times are slowed
// down so that messages can be watched.
(function (global) {
  'use strict';
  const N = 5;
  const MAJORITY = 3;
  const ELECTION_MIN = 2000;
  const ELECTION_SPREAD = 3000; // much larger than a round trip
  const HEARTBEAT = 600;
  const LATENCY = 140;
  const RESTART_AFTER = 9000;
  const OVERWRITTEN_FOR = 3000; // how long a replaced entry stays marked
  const NOOP = '∅'; // label of the empty entry a new leader appends

  class Cluster {
    constructor(seed = 1) {
      this.seed = seed >>> 0;
      this.reset();
    }

    reset() {
      this.rand = mulberry32(this.seed);
      this.msgs = [];
      this.events = [];
      this.group = new Array(N).fill(0);
      this.writes = 0;
      this.nodes = Array.from({ length: N }, (_, id) => {
        const n = { id, alive: true, role: 'follower', term: 0, votedFor: null, log: [], commit: 0, overwritten: null };
        this.resetTimer(n);
        n.sinceLeader = Infinity;
        return n;
      });
      // The first election starts quickly.
      this.nodes[0].timer = 300;
    }

    // ---- time ---------------------------------------------------------------

    step(dt) {
      for (const n of this.nodes) {
        if (n.overwritten && (n.overwritten.left -= dt) <= 0) n.overwritten = null;
        if (!n.alive) {
          n.restartIn -= dt;
          if (n.restartIn <= 0) this.restart(n.id);
          continue;
        }
        n.sinceLeader += dt;
        n.timer -= dt;
        if (n.timer > 0) continue;
        if (n.role === 'leader') this.broadcast(n);
        else this.startPreVote(n);
      }
      const due = [];
      this.msgs = this.msgs.filter((m) => {
        m.left -= dt;
        if (m.left > 0) return true;
        due.push(m);
        return false;
      });
      for (const m of due) {
        if (this.linked(m.from, m.to)) this.deliver(m);
      }
    }

    run(ms, dt = 20) {
      for (let t = 0; t < ms; t += dt) this.step(dt);
    }

    /** The newest term any node has seen. The page's header shows this. */
    term() {
      return Math.max(...this.nodes.map((n) => n.term));
    }

    // ---- actions ------------------------------------------------------------

    /** The alive leader with the newest term, or null. */
    leader() {
      let best = null;
      for (const n of this.nodes) {
        if (n.alive && n.role === 'leader' && (!best || n.term > best.term)) best = n;
      }
      return best;
    }

    /** Sends one write to every node that believes it is leader: a client on
     * each side of a partition. Returns how many accepted it. */
    write() {
      const leaders = this.nodes.filter((n) => n.alive && n.role === 'leader');
      if (!leaders.length) {
        this.say('No leader right now, so the write is refused.');
        return 0;
      }
      this.writes++;
      const label = 'w' + this.writes;
      for (const n of leaders) {
        this.push(n, label);
        this.broadcast(n);
        this.say(`Write ${label} reached leader n${n.id + 1}. It is pending until a majority stores it.`);
      }
      return leaders.length;
    }

    killLeader() {
      const n = this.leader();
      if (!n) {
        this.say('There is no leader to kill right now.');
        return false;
      }
      n.alive = false;
      n.role = 'follower';
      n.restartIn = RESTART_AFTER;
      this.say(`Leader n${n.id + 1} crashed. It will restart with its term, vote and log.`);
      return true;
    }

    restart(id) {
      const n = this.nodes[id];
      n.alive = true;
      n.role = 'follower';
      n.commit = 0; // volatile: learned again from the leader
      n.sinceLeader = Infinity;
      this.resetTimer(n);
      this.say(`n${id + 1} restarted.`);
    }

    partitioned() {
      return this.group.some((g) => g !== 0);
    }

    /** Cuts the leader and one follower off from the other three. */
    partition() {
      const lead = this.leader();
      const a = lead ? lead.id : 0;
      this.group = this.group.map((_, i) => (i === a || i === (a + 1) % N ? 1 : 0));
      this.say(`Network split: n${a + 1} and n${((a + 1) % N) + 1} are cut off from the other three.`);
    }

    heal() {
      this.group = new Array(N).fill(0);
      this.say('Network healed.');
    }

    linked(a, b) {
      return this.nodes[a].alive && this.nodes[b].alive && this.group[a] === this.group[b];
    }

    // ---- protocol -----------------------------------------------------------

    resetTimer(n) {
      n.timeout = ELECTION_MIN + this.rand() * ELECTION_SPREAD;
      n.timer = n.timeout;
    }

    lastTerm(n) {
      return n.log.length ? n.log[n.log.length - 1].term : 0;
    }

    upToDate(n, lastIndex, lastTerm) {
      const mine = this.lastTerm(n);
      return lastTerm > mine || (lastTerm === mine && lastIndex >= n.log.length);
    }

    send(from, to, msg) {
      const total = LATENCY * (0.85 + this.rand() * 0.3);
      this.msgs.push(Object.assign(msg, { from, to, total, left: total }));
    }

    peers(n) {
      return this.nodes.filter((p) => p !== n);
    }

    stepDown(n, term) {
      if (term <= n.term) return;
      n.term = term;
      n.votedFor = null;
      if (n.role === 'leader') this.resetTimer(n);
      n.role = 'follower';
    }

    startPreVote(n) {
      n.role = 'precandidate';
      n.votes = new Set([n.id]);
      this.resetTimer(n);
      for (const p of this.peers(n)) {
        this.send(n.id, p.id, { type: 'preVote', term: n.term + 1, lastIndex: n.log.length, lastTerm: this.lastTerm(n) });
      }
    }

    campaign(n) {
      n.role = 'candidate';
      n.term++;
      n.votedFor = n.id;
      n.votes = new Set([n.id]);
      this.resetTimer(n);
      this.say(`n${n.id + 1} is asking for votes in term ${n.term}.`);
      for (const p of this.peers(n)) {
        this.send(n.id, p.id, { type: 'vote', term: n.term, lastIndex: n.log.length, lastTerm: this.lastTerm(n) });
      }
    }

    lead(n) {
      n.role = 'leader';
      n.next = this.nodes.map(() => n.log.length + 1);
      n.match = this.nodes.map(() => 0);
      this.push(n, NOOP); // the term-start no-op
      this.say(`n${n.id + 1} won a majority and leads term ${n.term}.`);
      this.broadcast(n);
    }

    /** Appends to n's own log. Log indexes start at 1. */
    push(n, label) {
      n.log.push({ index: n.log.length + 1, term: n.term, label });
    }

    broadcast(n) {
      n.timer = HEARTBEAT;
      for (const p of this.peers(n)) this.append(n, p.id);
    }

    append(n, to) {
      const prev = n.next[to] - 1;
      this.send(n.id, to, {
        type: 'append',
        term: n.term,
        prev,
        prevTerm: prev ? n.log[prev - 1].term : 0,
        entries: n.log.slice(prev).map((e) => ({ ...e })),
        commit: n.commit,
      });
    }

    deliver(m) {
      const n = this.nodes[m.to];
      switch (m.type) {
        case 'preVote': {
          // Changes no state: "would you vote for me?"
          const granted = m.term > n.term && this.upToDate(n, m.lastIndex, m.lastTerm) &&
            n.role !== 'leader' && n.sinceLeader >= ELECTION_MIN;
          this.send(n.id, m.from, { type: 'preVoteReply', term: n.term, asked: m.term, granted });
          break;
        }
        case 'preVoteReply':
          if (m.term > n.term) return this.stepDown(n, m.term);
          if (n.role !== 'precandidate' || m.asked !== n.term + 1 || !m.granted) return;
          n.votes.add(m.from);
          if (n.votes.size >= MAJORITY) this.campaign(n);
          break;
        case 'vote': {
          this.stepDown(n, m.term);
          const granted = m.term === n.term && (n.votedFor === null || n.votedFor === m.from) &&
            this.upToDate(n, m.lastIndex, m.lastTerm);
          if (granted) {
            n.votedFor = m.from;
            this.resetTimer(n);
          }
          this.send(n.id, m.from, { type: 'voteReply', term: n.term, granted });
          break;
        }
        case 'voteReply':
          this.stepDown(n, m.term);
          if (n.role !== 'candidate' || m.term !== n.term || !m.granted) return;
          n.votes.add(m.from);
          if (n.votes.size >= MAJORITY) this.lead(n);
          break;
        case 'append':
          this.onAppend(n, m);
          break;
        case 'appendReply':
          this.stepDown(n, m.term);
          if (n.role !== 'leader' || m.term !== n.term) return;
          if (m.ok) {
            n.match[m.from] = Math.max(n.match[m.from], m.match);
            n.next[m.from] = n.match[m.from] + 1;
            this.advanceCommit(n);
          } else {
            n.next[m.from] = Math.max(1, Math.min(n.next[m.from] - 1, m.hint));
            this.append(n, m.from);
          }
          break;
      }
    }

    onAppend(n, m) {
      this.stepDown(n, m.term);
      if (m.term < n.term) {
        this.send(n.id, m.from, { type: 'appendReply', term: n.term, ok: false, hint: 1 });
        return;
      }
      n.role = 'follower';
      n.sinceLeader = 0;
      this.resetTimer(n);
      if (m.prev > n.log.length || (m.prev && n.log[m.prev - 1].term !== m.prevTerm)) {
        const hint = Math.min(n.log.length + 1, m.prev);
        this.send(n.id, m.from, { type: 'appendReply', term: n.term, ok: false, hint });
        return;
      }
      m.entries.forEach((e, i) => {
        const at = m.prev + i;
        if (n.log[at] && n.log[at].term !== e.term) {
          n.overwritten = { from: at + 1, to: n.log.length, left: OVERWRITTEN_FOR };
          n.log.length = at;
        }
        if (!n.log[at]) n.log.push({ ...e });
      });
      const match = m.prev + m.entries.length;
      n.commit = Math.max(n.commit, Math.min(m.commit, match));
      this.send(n.id, m.from, { type: 'appendReply', term: n.term, ok: true, match });
    }

    /** Raft's commit rule: a leader counts replicas only for an entry of its
     * own term; earlier entries are committed along with it. */
    advanceCommit(n) {
      for (let i = n.log.length; i > n.commit; i--) {
        if (n.log[i - 1].term !== n.term) return;
        const stored = 1 + this.peers(n).filter((p) => n.match[p.id] >= i).length;
        if (stored < MAJORITY) continue;
        const done = n.log.slice(n.commit, i).map((e) => e.label).filter((l) => l !== NOOP);
        n.commit = i;
        if (done.length) this.say(`Committed: ${done.join(', ')}. A majority has stored it.`);
        return;
      }
    }

    say(text) {
      this.events.push(text);
      if (this.events.length > 20) this.events.shift();
    }
  }

  function mulberry32(a) {
    return function () {
      a = (a + 0x6d2b79f5) | 0;
      let t = Math.imul(a ^ (a >>> 15), 1 | a);
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
  }

  global.RaftSim = { Cluster, N, MAJORITY, NOOP };
})(globalThis);
