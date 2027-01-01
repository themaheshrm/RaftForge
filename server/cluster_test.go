package server_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/themaheshrm/RaftForge/client"
	"github.com/themaheshrm/RaftForge/kv"
	"github.com/themaheshrm/RaftForge/proto/kvpb"
	"github.com/themaheshrm/RaftForge/raft"
	"github.com/themaheshrm/RaftForge/server"
	"github.com/themaheshrm/RaftForge/transport/inmem"
)

// End-to-end: real KV servers and clients speaking gRPC (over in-memory
// bufconn connections), Raft between servers on the in-memory network.

const (
	electMin  = 100 * time.Millisecond
	electMax  = 200 * time.Millisecond
	heartbeat = 20 * time.Millisecond
)

type kvNode struct {
	srv *server.Server
	gs  *grpc.Server
	lis *bufconn.Listener
}

type kvCluster struct {
	t      *testing.T
	net    *inmem.Network
	ids    []raft.NodeID
	stores map[raft.NodeID]*raft.MemoryStorage

	// replyLoss (in 1/1000) drops a reply AFTER the handler ran: the
	// operation took effect, but the client sees an error and retries.
	replyLoss atomic.Int64
	lossMu    sync.Mutex
	lossRand  *rand.Rand

	reads  server.ReadMode // for every server
	leases bool            // raft.Config.LeaseReads
	snap   int64           // server.Config.SnapshotBytes
	chunk  int             // raft.Config.SnapshotChunkSize

	mu     sync.Mutex
	nodes  map[raft.NodeID]*kvNode // nil = down
	starts int
}

func newKVCluster(t *testing.T, n int, seed uint64, opts ...func(*kvCluster)) *kvCluster {
	t.Helper()
	c := &kvCluster{
		t: t, net: inmem.New(inmem.Options{Seed: seed}), stores: map[raft.NodeID]*raft.MemoryStorage{},
		nodes: map[raft.NodeID]*kvNode{}, lossRand: rand.New(rand.NewPCG(seed, 11)),
	}
	for i := range n {
		id := raft.NodeID(fmt.Sprintf("n%d", i+1))
		c.ids = append(c.ids, id)
		c.stores[id] = raft.NewMemoryStorage()
	}
	for _, o := range opts {
		o(c)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
		c.net.Close()
	})
	return c
}

func (c *kvCluster) start(id raft.NodeID) {
	c.t.Helper()
	c.mu.Lock()
	c.starts++
	seed := uint64(c.starts)
	c.mu.Unlock()
	srv, err := server.New(server.Config{
		Raft: raft.Config{
			ID: id, Peers: c.ids,
			ElectionTimeoutMin: electMin, ElectionTimeoutMax: electMax, HeartbeatInterval: heartbeat,
			PreVote: true, LeaseReads: c.leases, SnapshotChunkSize: c.chunk,
			Clock: raft.RealClock(), Rand: rand.New(rand.NewPCG(seed, 3)),
			Transport: c.net.Endpoint(id), Storage: c.stores[id],
		},
		ProposeTimeout: 500 * time.Millisecond,
		Reads:          c.reads,
		SnapshotBytes:  c.snap,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.net.Register(id, srv.Node())
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer(grpc.UnaryInterceptor(c.lossy))
	srv.Register(gs)
	go func() { _ = gs.Serve(lis) }()
	c.mu.Lock()
	c.nodes[id] = &kvNode{srv: srv, gs: gs, lis: lis}
	c.mu.Unlock()
}

// stop crashes a server: unreachable for Raft and for clients at once.
func (c *kvCluster) stop(id raft.NodeID) {
	c.mu.Lock()
	n := c.nodes[id]
	c.nodes[id] = nil
	c.mu.Unlock()
	if n == nil {
		return
	}
	c.net.Unregister(id)
	n.gs.Stop()
	if err := n.srv.Stop(); err != nil {
		c.t.Errorf("stop %s: %v", id, err)
	}
}

func (c *kvCluster) lossy(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	resp, err := h(ctx, req)
	if p := c.replyLoss.Load(); p > 0 {
		c.lossMu.Lock()
		drop := c.lossRand.Int64N(1000) < p
		c.lossMu.Unlock()
		if drop {
			return nil, status.Error(codes.Unavailable, "test: reply lost after the handler ran")
		}
	}
	return resp, err
}

func (c *kvCluster) dial(_ context.Context, addr string) (net.Conn, error) {
	c.mu.Lock()
	n := c.nodes[raft.NodeID(addr)]
	c.mu.Unlock()
	if n == nil {
		return nil, fmt.Errorf("test: %s is down", addr)
	}
	return n.lis.Dial()
}

func (c *kvCluster) clientConfig() client.Config {
	servers := map[string]string{}
	for _, id := range c.ids {
		servers[string(id)] = "passthrough:///" + string(id)
	}
	return client.Config{
		Servers: servers, AttemptTimeout: 300 * time.Millisecond,
		MinBackoff: 5 * time.Millisecond, MaxBackoff: 100 * time.Millisecond,
		DialOptions: []grpc.DialOption{grpc.WithContextDialer(c.dial)},
	}
}

func (c *kvCluster) newClient(ctx context.Context) *client.Client {
	c.t.Helper()
	cl, err := client.New(ctx, c.clientConfig())
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { _ = cl.Close() })
	return cl
}

func (c *kvCluster) node(id raft.NodeID) *kvNode {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

func (c *kvCluster) leader() (raft.NodeID, bool) {
	for _, id := range c.ids {
		if n := c.node(id); n != nil {
			if s, err := n.srv.Node().Status(); err == nil && s.Role == raft.Leader {
				return id, true
			}
		}
	}
	return raft.None, false
}

// churn crashes the current leader every `every`, restarting it shortly
// after, until ctx ends; kills counts the crashes. wait blocks until the
// last restart is done.
func (c *kvCluster) churn(ctx context.Context, seed uint64, every time.Duration, kills *atomic.Int64) (wait func()) {
	r := rand.New(rand.NewPCG(seed, 13))
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(every):
			}
			id, ok := c.leader() //nolint:contextcheck // local status query
			if !ok {
				continue
			}
			c.stop(id)
			kills.Add(1)
			select {
			case <-ctx.Done():
			case <-time.After(time.Duration(50+r.IntN(150)) * time.Millisecond):
			}
			c.start(id) //nolint:contextcheck // a server's lifetime is not tied to the churn loop's ctx
		}
	}()
	return func() { <-done }
}

// minCrashes is how many leader crashes each churn test waits for.
const minCrashes = 3

// waitConverged waits until every replica has applied `writes` distinct
// writes (so each has the whole log) and returns their state machines'
// view of key.
func (c *kvCluster) waitConverged(writes uint64, key string) map[raft.NodeID]string {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		ok := true
		vals := map[raft.NodeID]string{}
		var stats []string
		for _, id := range c.ids {
			n := c.node(id)
			st := n.srv.Replica().Stats()
			stats = append(stats, fmt.Sprintf("%s:%+v", id, st))
			if st.Writes < writes {
				ok = false
			}
			if st.Writes > writes {
				c.t.Fatalf("%s applied %d writes, but clients issued %d distinct ones: a retry was applied twice", id, st.Writes, writes)
			}
			v, _ := n.srv.Replica().Lookup(key)
			vals[id] = string(v)
		}
		if ok {
			return vals
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("replicas did not converge on %d writes: %v", writes, stats)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// increment adds one to the decimal counter at key with Get + CAS,
// retrying on contention. It returns the value it set and how many writes
// (CAS attempts) it issued.
func increment(ctx context.Context, cl *client.Client, key string) (set, writes int, err error) {
	for {
		v, found, err := cl.Get(ctx, key)
		if err != nil {
			return 0, writes, err
		}
		cur := 0
		if found {
			cur, _ = strconv.Atoi(string(v))
		}
		next := []byte(strconv.Itoa(cur + 1))
		var res client.CASResult
		if found {
			res, err = cl.CompareAndSwap(ctx, key, v, next)
		} else {
			res, err = cl.CreateIfAbsent(ctx, key, next)
		}
		writes++
		if err != nil {
			return 0, writes, err
		}
		if res.Succeeded {
			return cur + 1, writes, nil
		}
	}
}

// TestConcurrentClientsExactlyOnce: 8 clients write concurrently while the
// leader keeps crashing and 10% of replies are lost after the write took
// effect. Every lost reply means a retry of an operation that was already
// applied: dedup must answer it from the session cache.
//
// No duplicate applies: every replica applies exactly as many writes as
// clients issued distinct (client, seq) operations; a double apply would
// push the count above. Correct results: the shared counter equals the
// number of increments clients saw succeed. Without dedup, a lost
// "succeeded" reply turns into a retried CAS that FAILS, the client
// increments again, and the counter overshoots.
func TestConcurrentClientsExactlyOnce(t *testing.T) {
	t.Parallel()
	c := newKVCluster(t, 3, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c.replyLoss.Store(100)
	churnCtx, stopChurn := context.WithCancel(ctx)
	var kills atomic.Int64
	waitChurn := c.churn(churnCtx, 1, 150*time.Millisecond, &kills)

	const clients, perClient = 8, 12
	puts := make([]int, clients)
	var writes, increments atomic.Int64
	var wg sync.WaitGroup
	for i := range clients {
		cl := c.newClient(ctx)
		wg.Go(func() {
			for j := 0; j < perClient || kills.Load() < minCrashes; j++ {
				puts[i] = j + 1
				key := fmt.Sprintf("c%d-%d", i, j)
				if err := cl.Put(ctx, key, []byte(key)); err != nil {
					t.Errorf("put %s: %v", key, err)
					return
				}
				writes.Add(1)
				_, w, err := increment(ctx, cl, "counter")
				writes.Add(int64(w))
				if err != nil {
					t.Errorf("client %d increment: %v", i, err)
					return
				}
				increments.Add(1)
			}
		})
	}
	wg.Wait()
	stopChurn()
	waitChurn()
	k := kills.Load()
	c.replyLoss.Store(0)
	if t.Failed() {
		return
	}

	vals := c.waitConverged(uint64(writes.Load()), "counter")
	want := strconv.Itoa(int(increments.Load()))
	var dups uint64
	for id, v := range vals {
		if v != want {
			t.Errorf("%s: counter = %s, want %s (increments clients saw succeed)", id, v, want)
		}
		dups = max(dups, c.node(id).srv.Replica().Stats().Duplicates)
	}
	for _, id := range c.ids {
		for i := range clients {
			for j := range puts[i] {
				key := fmt.Sprintf("c%d-%d", i, j)
				if v, _ := c.node(id).srv.Replica().Lookup(key); string(v) != key {
					t.Errorf("%s: %s = %q", id, key, v)
				}
			}
		}
	}
	t.Logf("%d writes, %d increments, %d leader crashes, %d retries answered from the session cache", writes.Load(), increments.Load(), k, dups)
	if k < minCrashes {
		t.Errorf("only %d leader crashes: the test did not exercise failover", k)
	}
	if dups == 0 {
		t.Error("no duplicate was ever deduplicated: the test did not exercise retries")
	}
}

// TestCASSequenceUnderLeaderChurn: a CAS chain must stay correct while
// leaders crash and replies get lost.
//
//   - A single writer walks key "chain" 0 -> 1 -> ... -> N with
//     CompareAndSwap(i, i+1). Each step must report Succeeded: the client
//     knows the current value exactly. A retried step whose first attempt
//     was applied must get the cached "succeeded", not a fresh (failing)
//     evaluation against i+1.
//   - Meanwhile 4 contending clients increment "race" with Get + CAS.
//     Every value 1..final must have been set by exactly one successful
//     CAS: no lost updates, no double counting.
func TestCASSequenceUnderLeaderChurn(t *testing.T) {
	t.Parallel()
	c := newKVCluster(t, 3, 2)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c.replyLoss.Store(100)
	churnCtx, stopChurn := context.WithCancel(ctx)
	var kills atomic.Int64
	waitChurn := c.churn(churnCtx, 2, 150*time.Millisecond, &kills)

	var writes atomic.Int64
	var wg sync.WaitGroup
	chainLen := 0
	chain := c.newClient(ctx)
	wg.Go(func() {
		if r, err := chain.CreateIfAbsent(ctx, "chain", []byte("0")); err != nil || !r.Succeeded {
			t.Errorf("create chain: %+v %v", r, err)
			return
		}
		writes.Add(1)
		for i := 0; i < 60 || kills.Load() < minCrashes; i++ {
			r, err := chain.CompareAndSwap(ctx, "chain", []byte(strconv.Itoa(i)), []byte(strconv.Itoa(i+1)))
			writes.Add(1)
			if err != nil || !r.Succeeded {
				t.Errorf("chain step %d -> %d: %+v, %v (current %q)", i, i+1, r, err, r.Value)
				return
			}
			chainLen = i + 1
		}
	})

	var setMu sync.Mutex
	var set []int
	for range 4 {
		cl := c.newClient(ctx)
		wg.Go(func() {
			for i := 0; i < 10 || kills.Load() < minCrashes; i++ {
				v, w, err := increment(ctx, cl, "race")
				writes.Add(int64(w))
				if err != nil {
					t.Errorf("increment: %v", err)
					return
				}
				setMu.Lock()
				set = append(set, v)
				setMu.Unlock()
			}
		})
	}
	wg.Wait()
	stopChurn()
	waitChurn()
	k := kills.Load()
	c.replyLoss.Store(0)
	if t.Failed() {
		return
	}

	c.waitConverged(uint64(writes.Load()), "race")
	slices.Sort(set)
	for i, v := range set {
		if v != i+1 {
			t.Fatalf("values set by successful CASes: %v; want exactly 1..%d", set, len(set))
		}
	}
	for _, id := range c.ids {
		r := c.node(id).srv.Replica()
		if v, _ := r.Lookup("chain"); string(v) != strconv.Itoa(chainLen) {
			t.Errorf("%s: chain = %q, want %d", id, v, chainLen)
		}
		if v, _ := r.Lookup("race"); string(v) != strconv.Itoa(len(set)) {
			t.Errorf("%s: race = %q, want %d", id, v, len(set))
		}
	}
	t.Logf("%d leader crashes; chain reached %d; race reached %d", k, chainLen, len(set))
	if k < minCrashes {
		t.Errorf("only %d leader crashes: the test did not exercise failover", k)
	}
}

// A follower refuses with NOT_LEADER and names the leader, and does not
// apply the write.
func TestFollowerAnswersNotLeaderWithHint(t *testing.T) {
	t.Parallel()
	c := newKVCluster(t, 3, 3)
	var leader raft.NodeID
	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if l, ok := c.leader(); ok {
			// Wait until a follower knows the leader too.
			if s, _ := c.node(otherThan(c.ids, l)).srv.Node().Status(); s.Leader == l {
				leader = l
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("no leader")
		}
	}
	follower := otherThan(c.ids, leader)
	cc, err := grpc.NewClient("passthrough:///"+string(follower), c.clientConfig().DialOptions[0],
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cc.Close() }()
	resp, err := kvpb.NewKVClient(cc).Put(t.Context(), &kvpb.PutRequest{Session: &kvpb.Session{ClientId: 1, Seq: 1}, Key: "k"})
	if err != nil {
		t.Fatal(err)
	}
	if h := resp.GetHeader(); h.GetStatus() != kvpb.Status_STATUS_NOT_LEADER || h.GetLeaderHint() != string(leader) {
		t.Fatalf("follower %s answered %v, want NOT_LEADER with hint %s", follower, h, leader)
	}
	if st := c.node(follower).srv.Replica().Stats(); st != (kv.Stats{}) {
		t.Fatalf("follower state machine changed: %+v", st)
	}

	// And a write without a session is rejected outright.
	_, err = kvpb.NewKVClient(cc).Put(t.Context(), &kvpb.PutRequest{Key: "k"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("sessionless write: %v, want InvalidArgument", err)
	}
}

func otherThan(ids []raft.NodeID, not raft.NodeID) raft.NodeID {
	for _, id := range ids {
		if id != not {
			return id
		}
	}
	return raft.None
}
