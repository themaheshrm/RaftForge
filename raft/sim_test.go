package raft

import (
	"container/heap"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

// sim is a deterministic discrete-event simulator for cores. There are no
// goroutines and no wall-clock time: virtual time jumps from event to
// event, and every random choice comes from one seeded RNG, so a seed
// reproduces a run exactly. Safety invariants are checked after every event.
type sim struct {
	t   testing.TB
	rng *rand.Rand
	now time.Time

	ids    []NodeID
	cfgs   map[NodeID]*Config
	cores  map[NodeID]*core // nil while crashed
	stores map[NodeID]*MemoryStorage

	// Faults.
	groups   map[NodeID]int // nil = fully connected
	dropRate float64
	minDelay time.Duration
	maxDelay time.Duration

	queue simQueue
	seq   uint64

	// Observations.
	leaderOf  map[uint64]NodeID // term -> the leader elected in it (Election Safety)
	lastTerm  map[NodeID]uint64 // highest term seen per node (monotonicity)
	elections []election
}

type election struct {
	at   time.Time
	id   NodeID
	term uint64
}

type simOpts struct {
	n        int
	seed     uint64
	preVote  bool
	emin     time.Duration
	emax     time.Duration
	hb       time.Duration
	minDelay time.Duration
	maxDelay time.Duration
}

func defaultSimOpts(n int, seed uint64) simOpts {
	emin, emax, hb := DefaultTimeouts() // the paper's 150–300ms, 50ms heartbeat
	return simOpts{n: n, seed: seed, emin: emin, emax: emax, hb: hb,
		minDelay: time.Millisecond, maxDelay: 5 * time.Millisecond}
}

var simEpoch = time.Unix(1_700_000_000, 0)

func newSim(t testing.TB, o simOpts) *sim {
	t.Helper()
	s := &sim{
		t: t, rng: rand.New(rand.NewPCG(o.seed, 0xa5a5)), now: simEpoch,
		cfgs: map[NodeID]*Config{}, cores: map[NodeID]*core{}, stores: map[NodeID]*MemoryStorage{},
		minDelay: o.minDelay, maxDelay: o.maxDelay,
		leaderOf: map[uint64]NodeID{}, lastTerm: map[NodeID]uint64{},
	}
	for i := range o.n {
		s.ids = append(s.ids, NodeID(fmt.Sprintf("n%d", i+1)))
	}
	for i, id := range s.ids {
		cfg := &Config{
			ID: id, Peers: s.ids,
			ElectionTimeoutMin: o.emin, ElectionTimeoutMax: o.emax, HeartbeatInterval: o.hb,
			PreVote: o.preVote,
			Clock:   NewFakeClock(simEpoch), // unused by core; satisfies Validate
			Rand:    rand.New(rand.NewPCG(o.seed, uint64(i)+1)),
			Storage: NewMemoryStorage(), Transport: stubTransport{},
		}
		if err := cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		s.cfgs[id] = cfg
		s.stores[id] = cfg.Storage.(*MemoryStorage)
		s.start(id)
	}
	return s
}

func (s *sim) start(id NodeID) {
	st, err := s.stores[id].Load()
	if err != nil {
		s.t.Fatal(err)
	}
	s.cores[id] = newCore(s.cfgs[id], st, s.now)
}

// crash stops id; its persistent state survives in its MemoryStorage.
func (s *sim) crash(id NodeID) { s.cores[id] = nil }

// restart brings a crashed node back from its persistent state only.
func (s *sim) restart(id NodeID) { s.start(id) }

func (s *sim) partition(groups ...[]NodeID) {
	s.groups = map[NodeID]int{}
	for i, g := range groups {
		for _, id := range g {
			s.groups[id] = i
		}
	}
}

func (s *sim) heal() { s.groups = nil }

func (s *sim) connected(a, b NodeID) bool {
	if s.groups == nil {
		return true
	}
	ga, oka := s.groups[a]
	gb, okb := s.groups[b]
	return oka && okb && ga == gb
}

// ---- event queue ----

type simEvent struct {
	at   time.Time
	seq  uint64
	from NodeID
	to   NodeID
	req  message // request leg (to = req.to)
	// reply leg: exactly one set
	rvReply *RequestVoteReply
	aeReply *AppendEntriesReply
}

type simQueue []*simEvent

func (q simQueue) Len() int { return len(q) }
func (q simQueue) Less(i, j int) bool {
	if !q[i].at.Equal(q[j].at) {
		return q[i].at.Before(q[j].at)
	}
	return q[i].seq < q[j].seq
}
func (q simQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *simQueue) Push(x any)   { *q = append(*q, x.(*simEvent)) }
func (q *simQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

func (s *sim) delay() time.Duration {
	d := s.minDelay
	if s.maxDelay > s.minDelay {
		d += time.Duration(s.rng.Int64N(int64(s.maxDelay - s.minDelay)))
	}
	return d
}

// enqueue schedules a message leg unless it is dropped at send time.
func (s *sim) enqueue(e *simEvent) {
	if !s.connected(e.from, e.to) || (s.dropRate > 0 && s.rng.Float64() < s.dropRate) {
		return
	}
	s.seq++
	e.seq = s.seq
	e.at = s.now.Add(s.delay())
	heap.Push(&s.queue, e)
}

func (s *sim) flush(id NodeID) {
	for _, m := range s.cores[id].takeOutbox() {
		s.enqueue(&simEvent{from: id, to: m.to, req: m})
	}
}

// ---- running ----

// step processes the next event at or before `until`. It returns false
// (and moves time to until) when there is nothing to do before then.
func (s *sim) step(until time.Time) bool {
	// Earliest timer among live nodes, ties broken by node order.
	var timerID NodeID
	var timerAt time.Time
	for _, id := range s.ids {
		if c := s.cores[id]; c != nil {
			if d := c.nextDeadline(); timerID == None || d.Before(timerAt) {
				timerID, timerAt = id, d
			}
		}
	}
	useQueue := s.queue.Len() > 0 && (timerID == None || !s.queue[0].at.After(timerAt))
	switch {
	case useQueue && !s.queue[0].at.After(until):
		e := heap.Pop(&s.queue).(*simEvent)
		s.now = maxTime(s.now, e.at)
		s.deliver(e)
	case !useQueue && timerID != None && !timerAt.After(until):
		s.now = maxTime(s.now, timerAt)
		c := s.cores[timerID]
		c.now = s.now
		s.observe(timerID, func() { c.tick() })
	default:
		s.now = maxTime(s.now, until)
		return false
	}
	return true
}

func (s *sim) deliver(e *simEvent) {
	c := s.cores[e.to]
	// Lost if the receiver is down or a partition formed mid-flight.
	if c == nil || !s.connected(e.from, e.to) {
		return
	}
	c.now = s.now
	switch {
	// Reply legs first: they also carry the original request in e.req.
	case e.rvReply != nil:
		s.observe(e.to, func() { c.handleRequestVoteReply(e.from, e.req.rv, e.rvReply) })
	case e.aeReply != nil:
		s.observe(e.to, func() { c.handleAppendEntriesReply(e.from, e.req.ae, e.aeReply) })
	case e.req.rv != nil:
		s.observe(e.to, func() {
			r := c.handleRequestVote(e.req.rv.Clone())
			s.enqueue(&simEvent{from: e.to, to: e.from, req: e.req, rvReply: r})
		})
	case e.req.ae != nil:
		s.observe(e.to, func() {
			r := c.handleAppendEntries(e.req.ae.Clone())
			s.enqueue(&simEvent{from: e.to, to: e.from, req: e.req, aeReply: r})
		})
	}
}

// observe runs f on node id's core, then sends its outbox and checks
// invariants.
func (s *sim) observe(id NodeID, f func()) {
	c := s.cores[id]
	before := c.role
	f()
	if c.role == Leader && before != Leader {
		s.elections = append(s.elections, election{at: s.now, id: id, term: c.currentTerm})
	}
	s.flush(id)
	s.checkInvariants(id)
}

func (s *sim) checkInvariants(id NodeID) {
	c := s.cores[id]
	// Election Safety (§5.2, Figure 3): at most one leader per term.
	if c.role == Leader {
		if prev, ok := s.leaderOf[c.currentTerm]; ok && prev != id {
			s.t.Fatalf("t=%v: Election Safety violated: %s and %s both leader in term %d",
				s.now.Sub(simEpoch), prev, id, c.currentTerm)
		}
		s.leaderOf[c.currentTerm] = id
	}
	// currentTerm never decreases, across crashes too.
	if c.currentTerm < s.lastTerm[id] {
		s.t.Fatalf("t=%v: %s term went backwards: %d -> %d", s.now.Sub(simEpoch), id, s.lastTerm[id], c.currentTerm)
	}
	s.lastTerm[id] = c.currentTerm
	// Persist-before-respond: after every event, durable state equals memory.
	if hs := s.stores[id].HardState(); hs.CurrentTerm != c.currentTerm || hs.VotedFor != c.votedFor {
		s.t.Fatalf("t=%v: %s memory (term %d, vote %q) != storage (term %d, vote %q)",
			s.now.Sub(simEpoch), id, c.currentTerm, c.votedFor, hs.CurrentTerm, hs.VotedFor)
	}
	// A (pre)candidate's votes are only counted for its own campaign.
	if (c.role == Candidate || c.role == PreCandidate) && !c.votes[id] {
		s.t.Fatalf("%s is %v without its own vote", id, c.role)
	}
}

// runFor advances virtual time by d.
func (s *sim) runFor(d time.Duration) {
	until := s.now.Add(d)
	for s.step(until) {
	}
}

// runUntil advances until cond holds (checked after every event) or
// `within` elapses; it returns the elapsed virtual time and whether cond held.
func (s *sim) runUntil(within time.Duration, cond func() bool) (time.Duration, bool) {
	start, until := s.now, s.now.Add(within)
	for {
		if cond() {
			return s.now.Sub(start), true
		}
		if !s.step(until) {
			return s.now.Sub(start), cond()
		}
	}
}

// stableLeader reports the leader if, among `among`, exactly one live node
// is Leader and every other live node there is a Follower of it in the same term.
func (s *sim) stableLeader(among []NodeID) (NodeID, uint64, bool) {
	var leader NodeID
	var term uint64
	for _, id := range among {
		if c := s.cores[id]; c != nil && c.role == Leader {
			if leader != None {
				return None, 0, false
			}
			leader, term = id, c.currentTerm
		}
	}
	if leader == None {
		return None, 0, false
	}
	for _, id := range among {
		c := s.cores[id]
		if c == nil || id == leader {
			continue
		}
		if c.role != Follower || c.currentTerm != term || c.leader != leader {
			return None, 0, false
		}
	}
	return leader, term, true
}

func (s *sim) live() []NodeID {
	var out []NodeID
	for _, id := range s.ids {
		if s.cores[id] != nil {
			out = append(out, id)
		}
	}
	return out
}

func (s *sim) maxTerm(ids []NodeID) uint64 {
	var m uint64
	for _, id := range ids {
		if c := s.cores[id]; c != nil {
			m = max(m, c.currentTerm)
		}
	}
	return m
}

func (s *sim) electionsAfter(t time.Time) []election {
	var out []election
	for _, e := range s.elections {
		if !e.at.Before(t) {
			out = append(out, e)
		}
	}
	return out
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func without(ids []NodeID, drop ...NodeID) []NodeID {
	return slices.DeleteFunc(slices.Clone(ids), func(id NodeID) bool { return slices.Contains(drop, id) })
}
