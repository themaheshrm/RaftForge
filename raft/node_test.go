package raft_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/themaheshrm/RaftForge/raft"
	"github.com/themaheshrm/RaftForge/transport/inmem"
)

// Integration tests: real Node goroutines, the real clock, and the
// in-memory network. Timeouts are scaled down (100–200ms election, 20ms
// heartbeat) so 50 race-enabled runs stay fast; the paper's 150–300ms
// timings are covered deterministically by the simulator tests.
//
// Flake budget: assertions only depend on events that need >=100ms of
// scheduler stall to go wrong, and every wait has a generous deadline.

const (
	electMin  = 100 * time.Millisecond
	electMax  = 200 * time.Millisecond
	heartbeat = 20 * time.Millisecond
)

type cluster struct {
	t       *testing.T
	net     *inmem.Network
	ids     []raft.NodeID
	stores  map[raft.NodeID]*raft.MemoryStorage
	preVote bool

	mu        sync.Mutex
	nodes     map[raft.NodeID]*raft.Node      // nil = stopped
	applied   map[raft.NodeID][]raft.ApplyMsg // per incarnation
	gen       map[raft.NodeID]int             // incarnation counter
	committed map[uint64]string               // index -> command, across all nodes
	appliers  sync.WaitGroup
}

func newCluster(t *testing.T, n int, preVote bool, seed uint64) *cluster {
	t.Helper()
	c := &cluster{
		t: t, net: inmem.New(inmem.Options{Seed: seed}),
		stores: map[raft.NodeID]*raft.MemoryStorage{}, nodes: map[raft.NodeID]*raft.Node{},
		applied: map[raft.NodeID][]raft.ApplyMsg{}, committed: map[uint64]string{}, gen: map[raft.NodeID]int{},
		preVote: preVote,
	}
	for i := range n {
		id := raft.NodeID(fmt.Sprintf("n%d", i+1))
		c.ids = append(c.ids, id)
		c.stores[id] = raft.NewMemoryStorage()
	}
	for i, id := range c.ids {
		c.start(id, seed*100+uint64(i))
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
		c.net.Close()
		c.appliers.Wait()
	})
	return c
}

// consume drains one node incarnation's ApplyCh and checks the contract:
// strictly increasing indexes, and the same command at an index on every
// node (State Machine Safety, observed from outside).
func (c *cluster) consume(id raft.NodeID, gen int, ch <-chan raft.ApplyMsg) {
	defer c.appliers.Done()
	for m := range ch {
		c.mu.Lock()
		if c.gen[id] != gen { // a newer incarnation exists; drain and ignore
			c.mu.Unlock()
			continue
		}
		prev := c.applied[id]
		if n := len(prev); n > 0 && m.Index <= prev[n-1].Index {
			c.t.Errorf("%s applied index %d after %d", id, m.Index, prev[n-1].Index)
		}
		if got, ok := c.committed[m.Index]; ok && got != string(m.Command) {
			c.t.Errorf("index %d applied as %q on %s but %q elsewhere", m.Index, m.Command, id, got)
		}
		c.committed[m.Index] = string(m.Command)
		c.applied[id] = append(prev, m)
		c.mu.Unlock()
	}
}

func (c *cluster) appliedCmds(id raft.NodeID) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]string, 0, len(c.applied[id]))
	for _, m := range c.applied[id] {
		out = append(out, string(m.Command))
	}
	return out
}

func (c *cluster) node(id raft.NodeID) *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// one submits cmd and waits until `expected` nodes have applied it at the
// index it was given, retrying across leader changes (cf. 6.5840's one()).
// It returns the index.
func (c *cluster) one(cmd string, expected int, within time.Duration) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		for _, id := range c.ids {
			n := c.node(id)
			if n == nil {
				continue
			}
			idx, _, err := n.Propose(c.t.Context(), []byte(cmd))
			if err != nil {
				continue
			}
			wait := time.Now().Add(time.Second)
			for time.Now().Before(wait) {
				if c.countApplied(idx, cmd) >= expected {
					return idx
				}
				time.Sleep(5 * time.Millisecond)
			}
			break // lost leadership or too slow: find the leader again
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("command %q not applied on %d nodes within %v", cmd, expected, within)
	return 0
}

func (c *cluster) countApplied(idx uint64, cmd string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, id := range c.ids {
		if c.nodes[id] == nil {
			continue
		}
		for _, m := range c.applied[id] {
			if m.Index == idx && string(m.Command) == cmd {
				n++
				break
			}
		}
	}
	return n
}

// waitConverged waits until every running node has applied the same commands.
func (c *cluster) waitConverged(within time.Duration) []string {
	c.t.Helper()
	deadline := time.Now().Add(within)
	for {
		var want []string
		ok, first := true, true
		for _, id := range c.ids {
			if c.node(id) == nil {
				continue
			}
			got := c.appliedCmds(id)
			if first {
				want, first = got, false
			} else if !slices.Equal(got, want) {
				ok = false
			}
		}
		if ok {
			return want
		}
		if time.Now().After(deadline) {
			for _, id := range c.ids {
				c.t.Logf("%s applied %v", id, c.appliedCmds(id))
			}
			c.t.Fatalf("logs did not converge within %v", within)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (c *cluster) start(id raft.NodeID, seed uint64) {
	c.t.Helper()
	node, err := raft.NewNode(raft.Config{
		ID: id, Peers: c.ids,
		ElectionTimeoutMin: electMin, ElectionTimeoutMax: electMax, HeartbeatInterval: heartbeat,
		PreVote:   c.preVote,
		Clock:     raft.RealClock(),
		Rand:      rand.New(rand.NewPCG(seed, 7)),
		Transport: c.net.Endpoint(id),
		Storage:   c.stores[id],
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	c.nodes[id] = node
	c.applied[id] = nil // a new incarnation replays from the start
	c.gen[id]++
	gen := c.gen[id]
	c.mu.Unlock()
	c.appliers.Add(1)
	go c.consume(id, gen, node.ApplyCh())
	c.net.Register(id, node)
}

// stop kills a node: it stops processing and becomes unreachable.
func (c *cluster) stop(id raft.NodeID) {
	c.mu.Lock()
	node := c.nodes[id]
	c.nodes[id] = nil
	c.mu.Unlock()
	if node == nil {
		return
	}
	c.net.Unregister(id)
	if err := node.Stop(); err != nil {
		c.t.Errorf("node %s stopped with error: %v", id, err)
	}
}

func (c *cluster) status(id raft.NodeID) (raft.Status, bool) {
	c.mu.Lock()
	node := c.nodes[id]
	c.mu.Unlock()
	if node == nil {
		return raft.Status{}, false
	}
	s, err := node.Status()
	return s, err == nil
}

// stableLeader: exactly one Leader among ids, and every other running node
// in ids follows it in the same term.
func (c *cluster) stableLeader(ids []raft.NodeID) (raft.NodeID, uint64, bool) {
	var leader raft.NodeID
	var term uint64
	sts := map[raft.NodeID]raft.Status{}
	for _, id := range ids {
		s, ok := c.status(id)
		if !ok {
			continue
		}
		sts[id] = s
		if s.Role == raft.Leader {
			if leader != raft.None {
				return raft.None, 0, false
			}
			leader, term = id, s.Term
		}
	}
	if leader == raft.None {
		return raft.None, 0, false
	}
	for id, s := range sts {
		if id != leader && (s.Role != raft.Follower || s.Term != term || s.Leader != leader) {
			return raft.None, 0, false
		}
	}
	return leader, term, true
}

func (c *cluster) waitLeader(ids []raft.NodeID, within time.Duration) (raft.NodeID, uint64) {
	c.t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if l, term, ok := c.stableLeader(ids); ok {
			return l, term
		}
		time.Sleep(5 * time.Millisecond)
	}
	c.t.Fatalf("no stable leader among %v within %v", ids, within)
	return raft.None, 0
}

func others(ids []raft.NodeID, drop ...raft.NodeID) []raft.NodeID {
	return slices.DeleteFunc(slices.Clone(ids), func(id raft.NodeID) bool { return slices.Contains(drop, id) })
}

func forSizes(t *testing.T, preVotes []bool, f func(t *testing.T, n int, preVote bool)) {
	for _, n := range []int{3, 5} {
		for _, pv := range preVotes {
			t.Run(fmt.Sprintf("n=%d/preVote=%v", n, pv), func(t *testing.T) {
				t.Parallel()
				f(t, n, pv)
			})
		}
	}
}

var bothModes = []bool{false, true}

func TestExactlyOneLeaderWithin1s(t *testing.T) {
	t.Parallel()
	forSizes(t, bothModes, func(t *testing.T, n int, pv bool) {
		c := newCluster(t, n, pv, uint64(n))
		start := time.Now()
		l, term := c.waitLeader(c.ids, time.Second)
		t.Logf("leader %s elected in term %d after %v", l, term, time.Since(start).Round(time.Millisecond))

		// Heartbeats keep it the only leader: sample for 500ms (25 heartbeats).
		for end := time.Now().Add(500 * time.Millisecond); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
			for _, id := range c.ids {
				s, _ := c.status(id)
				if id != l && s.Role == raft.Leader {
					t.Fatalf("second leader %s (term %d) alongside %s (term %d)", id, s.Term, l, term)
				}
				if s.Term != term {
					t.Fatalf("%s moved to term %d under a healthy leader (term %d)", id, s.Term, term)
				}
			}
		}
	})
}

func TestLeaderKilledNewLeaderHigherTerm(t *testing.T) {
	t.Parallel()
	forSizes(t, bothModes, func(t *testing.T, n int, pv bool) {
		c := newCluster(t, n, pv, uint64(10+n))
		old, oldTerm := c.waitLeader(c.ids, time.Second)
		c.stop(old)
		l, term := c.waitLeader(others(c.ids, old), time.Second)
		if l == old || term <= oldTerm {
			t.Fatalf("new leader %s@%d after killing %s@%d", l, term, old, oldTerm)
		}
		if n == 5 { // a 5-node cluster survives a second failure
			c.stop(l)
			l3, term3 := c.waitLeader(others(c.ids, old, l), time.Second)
			if term3 <= term {
				t.Fatalf("third leader %s@%d not newer than %d", l3, term3, term)
			}
		}
	})
}

func TestMinorityPartitionNeverElects(t *testing.T) {
	t.Parallel()
	forSizes(t, bothModes, func(t *testing.T, n int, pv bool) {
		c := newCluster(t, n, pv, uint64(20+n))
		l, term := c.waitLeader(c.ids, time.Second)

		// The minority holds the old leader plus (n-1)/2-1 followers, so the
		// majority must elect a new leader while the minority must not.
		minority := append([]raft.NodeID{l}, others(c.ids, l)[:(n-1)/2-1]...)
		majority := others(c.ids, minority...)
		c.net.Partition(minority, majority)

		ml, mterm := c.waitLeader(majority, time.Second)
		if mterm <= term {
			t.Fatalf("majority leader %s@%d not newer than %d", ml, mterm, term)
		}
		// For 1s (5+ election timeouts) no minority node may win an election.
		// The old leader may still CALL itself leader of its old term — that
		// is allowed (it cannot commit anything) — but never of a newer term.
		for end := time.Now().Add(time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			for _, id := range minority {
				if s, _ := c.status(id); s.Role == raft.Leader && s.Term > term {
					t.Fatalf("minority node %s elected leader in term %d", id, s.Term)
				}
			}
		}
		// Heal: the stale leader steps down and everyone converges.
		c.net.Heal()
		l2, term2 := c.waitLeader(c.ids, time.Second)
		if term2 < mterm {
			t.Fatalf("after heal leader %s@%d, older than majority's %d", l2, term2, mterm)
		}
	})
}

// The PreVote experiment, both ways. See TestSimRejoinAfterPartition for
// the deterministic version and the explanation.
func TestRejoinAfterPartition(t *testing.T) {
	t.Parallel()
	forSizes(t, bothModes, func(t *testing.T, n int, pv bool) {
		c := newCluster(t, n, pv, uint64(30+n))
		l, term := c.waitLeader(c.ids, time.Second)
		f := others(c.ids, l)[0]

		c.net.Disconnect(f)
		time.Sleep(1200 * time.Millisecond) // >= 6 election timeouts
		fs, _ := c.status(f)
		c.net.Reconnect(f)

		if pv {
			// No term explosion: the isolated node never incremented its term...
			if fs.Term != term {
				t.Fatalf("isolated node's term %d -> %d despite PreVote", term, fs.Term)
			}
			// ...so rejoining changes nothing: same leader, same term.
			time.Sleep(300 * time.Millisecond)
			l2, term2 := c.waitLeader(c.ids, time.Second)
			if l2 != l || term2 != term {
				t.Fatalf("rejoin disrupted the cluster: %s@%d -> %s@%d", l, term, l2, term2)
			}
			return
		}
		// Without PreVote the isolated node inflates its term, and on
		// rejoin drags the whole cluster up to it, deposing the leader.
		if fs.Term < term+3 {
			t.Fatalf("expected term inflation without PreVote, got %d -> %d", term, fs.Term)
		}
		l2, term2 := c.waitLeader(c.ids, time.Second)
		if term2 < fs.Term {
			t.Fatalf("expected the cluster to adopt term >= %d after rejoin, got %s@%d", fs.Term, l2, term2)
		}
	})
}

func TestRestartedNodeKeepsTermAndVote(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, true, 40)
	l, term := c.waitLeader(c.ids, time.Second)
	f := others(c.ids, l)[0]
	c.stop(f)
	if hs := c.stores[f].HardState(); hs.CurrentTerm != term {
		t.Fatalf("persisted term %d, want %d", hs.CurrentTerm, term)
	}
	c.start(f, 99)
	if l2, term2 := c.waitLeader(c.ids, time.Second); l2 != l || term2 != term {
		t.Fatalf("restart changed leadership: %s@%d -> %s@%d", l, term, l2, term2)
	}
}

func TestStorageFailureStopsNode(t *testing.T) {
	t.Parallel()
	store := raft.NewMemoryStorage()
	diskErr := errors.New("disk on fire")
	store.FailWith(diskErr)
	net := inmem.New(inmem.Options{})
	defer net.Close()
	node, err := raft.NewNode(raft.Config{
		ID: "solo", Peers: []raft.NodeID{"solo"},
		ElectionTimeoutMin: 10 * time.Millisecond, ElectionTimeoutMax: 20 * time.Millisecond,
		HeartbeatInterval: 5 * time.Millisecond,
		Clock:             raft.RealClock(), Rand: rand.New(rand.NewPCG(1, 1)),
		Transport: net.Endpoint("solo"), Storage: store,
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-node.Done(): // the first election tries to persist and dies
	case <-time.After(2 * time.Second):
		t.Fatal("node kept running with a failed disk")
	}
	if err := node.Stop(); !errors.Is(err, diskErr) {
		t.Fatalf("Stop() = %v, want the storage error", err)
	}
	if _, err := node.Status(); !errors.Is(err, raft.ErrStopped) {
		t.Fatalf("Status after fatal error: %v", err)
	}
}

// With a FakeClock nothing happens until the test advances time.
func TestNodeUsesInjectedClock(t *testing.T) {
	t.Parallel()
	clk := raft.NewFakeClock(time.Unix(0, 0))
	net := inmem.New(inmem.Options{})
	defer net.Close()
	node, err := raft.NewNode(raft.Config{
		ID: "solo", Peers: []raft.NodeID{"solo"},
		ElectionTimeoutMin: electMin, ElectionTimeoutMax: electMax, HeartbeatInterval: heartbeat,
		Clock: clk, Rand: rand.New(rand.NewPCG(1, 1)),
		Transport: net.Endpoint("solo"), Storage: raft.NewMemoryStorage(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = node.Stop() }()

	clk.WaitForTimers(1) // the loop has armed its election timer
	time.Sleep(20 * time.Millisecond)
	if s, _ := node.Status(); s.Role != raft.Follower || s.Term != 0 {
		t.Fatalf("election without the clock advancing: %+v", s)
	}
	clk.Advance(electMax)
	deadline := time.Now().Add(2 * time.Second)
	for {
		s, _ := node.Status()
		if s.Role == raft.Leader && s.Term == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not leader after advancing past the election timeout: %+v", s)
		}
		time.Sleep(time.Millisecond)
		// The Advance above can land between the loop answering Status
		// and re-arming its timer, which is then armed relative to the
		// advanced clock: keep time moving. (A single node, once leader,
		// stays leader of term 1.)
		clk.Advance(heartbeat)
	}
}

// Regression: a Handle* call whose ctx expires while the loop is running
// the handler used to read the reply variable the loop was writing.
// Under -race this test reproduces the data race.
func TestHandlerDeadlineExpiryDoesNotRace(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, false, 60)
	c.mu.Lock()
	node := c.nodes[c.ids[0]]
	c.mu.Unlock()
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 300 {
				ctx, cancel := context.WithTimeout(t.Context(), time.Duration(j%5)*time.Microsecond)
				r, err := node.HandleRequestVote(ctx, &raft.RequestVoteArgs{CandidateID: raft.NodeID(fmt.Sprint("x", i))})
				if err == nil && r == nil {
					t.Error("nil reply with nil error")
				}
				if err != nil && r != nil {
					t.Error("reply returned together with an error")
				}
				_, _ = node.HandleAppendEntries(ctx, &raft.AppendEntriesArgs{})
				cancel()
			}
		}()
	}
	wg.Wait()
}

func TestStopIsIdempotentAndRejectsRPCs(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, false, 50)
	c.mu.Lock()
	node := c.nodes[c.ids[0]]
	c.mu.Unlock()
	c.stop(c.ids[0])
	if err := node.Stop(); err != nil {
		t.Fatal(err)
	}
	if _, err := node.HandleRequestVote(t.Context(), &raft.RequestVoteArgs{Term: 1}); !errors.Is(err, raft.ErrStopped) {
		t.Fatalf("RPC after Stop: %v", err)
	}
	if _, ok := <-node.ApplyCh(); ok {
		t.Fatal("ApplyCh not closed after Stop")
	}
}
