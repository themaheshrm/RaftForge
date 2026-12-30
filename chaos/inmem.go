package chaos

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/themaheshrm/RaftForge/raft"
	"github.com/themaheshrm/RaftForge/server"
	"github.com/themaheshrm/RaftForge/skewclock"
	"github.com/themaheshrm/RaftForge/transport/inmem"
)

// InMemOptions configures an in-memory cluster.
type InMemOptions struct {
	Nodes int
	// Spares are extra servers, started but not members (membership churn).
	Spares int
	Seed   uint64 // network loss/delay decisions and election jitter

	ElectionMin, ElectionMax, Heartbeat time.Duration
	// SnapshotBytes and ChunkSize are small by default so scenarios also
	// exercise compaction and InstallSnapshot.
	SnapshotBytes int64
	ChunkSize     int
	// MaxEntriesPerAppend 0 means raft's default.
	MaxEntriesPerAppend int
	// MaxInflightAppends 0 means: pipelining (4) for odd seeds, off for even.
	MaxInflightAppends int
	Reads              server.ReadMode
	LeaseReads         bool
	PreVote            bool
}

func (o InMemOptions) withDefaults() InMemOptions {
	if o.Nodes == 0 {
		o.Nodes = 3
	}
	if o.ElectionMin == 0 {
		o.ElectionMin, o.ElectionMax, o.Heartbeat = 60*time.Millisecond, 120*time.Millisecond, 12*time.Millisecond
	}
	if o.MaxInflightAppends == 0 {
		o.MaxInflightAppends = 1 + 3*int(o.Seed&1)
	}
	if o.SnapshotBytes == 0 {
		o.SnapshotBytes = 8 << 10
	}
	if o.ChunkSize == 0 {
		o.ChunkSize = 1 << 10
	}
	return o
}

// InMem is a cluster in this process: real Raft nodes and KV servers,
// Raft on the in-memory network (transport/inmem), clients over in-memory
// gRPC connections. Storage is raft.MemoryStorage: everything a node
// acknowledged survives Kill, exactly as fsync would make it.
//
// How faults map:
//   - Kill / Restart: the node's goroutines stop and a new incarnation
//     starts from its storage. No in-flight state survives.
//   - Pause: every message to or from the node and every client request
//     to it waits (as the kernel would buffer them for a SIGSTOPped
//     process) until Resume or the sender's deadline. Its timers keep
//     running, unlike a real SIGSTOP; on resume it acts on stale beliefs,
//     which is the point.
//   - Block / Degrade: inmem cuts, delays and drops, Raft traffic only.
//   - SkewClock: the node's raft.Clock (skewclock) changes rate; it is the
//     only clock the node's Raft logic sees.
type InMem struct {
	opts InMemOptions
	net  *inmem.Network
	ids  []raft.NodeID

	mu      sync.Mutex
	nodes   map[string]*imNode // current incarnation; nil while down
	stores  map[string]*raft.MemoryStorage
	clocks  map[string]*skewclock.Clock
	gates   map[string]*gate
	crashes []string
	starts  uint64
	closed  bool
	wg      sync.WaitGroup // crash watchers
}

type imNode struct {
	srv      *server.Server
	gs       *grpc.Server
	lis      *bufconn.Listener
	stopping bool // stopped on purpose (Kill/Close), not crashed
}

var _ Reconfigurable = (*InMem)(nil)

// NewInMem starts the cluster.
func NewInMem(o InMemOptions) (*InMem, error) {
	o = o.withDefaults()
	c := &InMem{
		opts: o, net: inmem.New(inmem.Options{Seed: o.Seed}),
		nodes: map[string]*imNode{}, stores: map[string]*raft.MemoryStorage{},
		clocks: map[string]*skewclock.Clock{}, gates: map[string]*gate{},
	}
	for i := range o.Nodes + o.Spares {
		id := fmt.Sprintf("n%d", i+1)
		c.ids = append(c.ids, raft.NodeID(id))
		c.stores[id], c.clocks[id], c.gates[id] = raft.NewMemoryStorage(), skewclock.New(), &gate{}
	}
	for _, id := range c.ids {
		if err := c.start(string(id)); err != nil {
			_ = c.Close()
			return nil, err
		}
	}
	return c, nil
}

func (c *InMem) start(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.nodes[id] != nil {
		return nil
	}
	c.starts++
	g := c.gates[id]
	bootstrap := c.ids[:c.opts.Nodes]
	join := !slices.Contains(bootstrap, raft.NodeID(id))
	if join {
		bootstrap = nil
	}
	srv, err := server.New(server.Config{
		Raft: raft.Config{
			ID: raft.NodeID(id), Peers: bootstrap, Join: join,
			ElectionTimeoutMin: c.opts.ElectionMin, ElectionTimeoutMax: c.opts.ElectionMax, HeartbeatInterval: c.opts.Heartbeat,
			PreVote: c.opts.PreVote, LeaseReads: c.opts.LeaseReads, SnapshotChunkSize: c.opts.ChunkSize,
			MaxEntriesPerAppend: c.opts.MaxEntriesPerAppend,
			MaxInflightAppends:  c.opts.MaxInflightAppends,
			Clock:               c.clocks[id], Rand: rand.New(rand.NewPCG(c.opts.Seed, c.starts)),
			Transport: gatedTransport{t: c.net.Endpoint(raft.NodeID(id)), g: g}, Storage: c.stores[id],
		},
		ProposeTimeout: 500 * time.Millisecond,
		Reads:          c.opts.Reads,
		SnapshotBytes:  c.opts.SnapshotBytes,
	})
	if err != nil {
		return err
	}
	c.net.Register(raft.NodeID(id), gatedHandler{h: srv.Node(), g: g})
	lis := bufconn.Listen(1 << 20)
	gs := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		if err := g.wait(ctx); err != nil {
			return nil, err
		}
		return h(ctx, req)
	}))
	srv.Register(gs)
	go func() { _ = gs.Serve(lis) }()
	n := &imNode{srv: srv, gs: gs, lis: lis}
	c.nodes[id] = n
	c.wg.Go(func() { c.watch(id, n) })
	return nil
}

// watch acts as a process supervisor: a node that stops on its own (a
// failed safety assertion in a raftbugs build) is recorded as a crash and
// restarted shortly after, as systemd or Docker would.
func (c *InMem) watch(id string, n *imNode) {
	<-n.srv.Node().Done()
	c.mu.Lock()
	if n.stopping || c.nodes[id] != n {
		c.mu.Unlock()
		return
	}
	n.stopping = true
	c.nodes[id] = nil
	c.crashes = append(c.crashes, id)
	c.mu.Unlock()
	c.teardown(id, n)
	time.Sleep(100 * time.Millisecond)
	_ = c.start(id)
}

func (c *InMem) teardown(id string, n *imNode) {
	c.net.Unregister(raft.NodeID(id))
	n.gs.Stop()
	_ = n.srv.Stop() // an AssertionError here is what watch recorded
	c.gates[id].resume()
}

// Nodes implements Cluster.
func (c *InMem) Nodes() []string {
	out := make([]string, len(c.ids))
	for i, id := range c.ids {
		out[i] = string(id)
	}
	return out
}

// Leader implements Cluster.
func (c *InMem) Leader(context.Context) (string, bool) {
	c.mu.Lock()
	nodes := make(map[string]*imNode, len(c.nodes))
	for id, n := range c.nodes {
		if n != nil {
			nodes[id] = n
		}
	}
	c.mu.Unlock()
	best, term := "", uint64(0)
	for id, n := range nodes {
		if st, err := n.srv.Node().Status(); err == nil && st.Role == raft.Leader && st.Term >= term { //nolint:contextcheck // local event-loop query
			best, term = id, st.Term
		}
	}
	return best, best != ""
}

// Status implements Cluster.
func (c *InMem) Status(_ context.Context, id string) (NodeStatus, bool) {
	c.mu.Lock()
	n := c.nodes[id]
	c.mu.Unlock()
	if n == nil {
		return NodeStatus{}, false
	}
	st, err := n.srv.Node().Status() //nolint:contextcheck // local event-loop query
	if err != nil {
		return NodeStatus{}, false
	}
	return NodeStatus{
		Role: strings.ToLower(st.Role.String()), Term: st.Term, VotedFor: string(st.VotedFor),
		Leader: string(st.Leader), Commit: st.CommitIndex, Last: st.LastIndex,
	}, true
}

// Configuration implements Reconfigurable.
func (c *InMem) Configuration(id string) ([]raft.Member, bool) {
	s, ok := c.Replica(id)
	if !ok {
		return nil, false
	}
	st, err := s.Node().Status()
	if err != nil {
		return nil, false
	}
	return st.Members, true
}

// ChangeMembership implements Reconfigurable.
func (c *InMem) ChangeMembership(ctx context.Context, id string, ch raft.ConfChange) error {
	s, ok := c.Replica(id)
	if !ok {
		return fmt.Errorf("chaos: %s is down", id)
	}
	_, err := s.Node().ChangeMembership(ctx, ch)
	return err
}

// Endpoints implements Cluster.
func (c *InMem) Endpoints() map[string]string {
	out := map[string]string{}
	for _, id := range c.ids {
		out[string(id)] = "passthrough:///" + string(id)
	}
	return out
}

// DialOptions implements Cluster.
func (c *InMem) DialOptions() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			c.mu.Lock()
			n := c.nodes[addr]
			c.mu.Unlock()
			if n == nil {
				return nil, fmt.Errorf("chaos: %s is down", addr)
			}
			return n.lis.DialContext(ctx)
		}),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 10 * time.Millisecond, Multiplier: 1.6, MaxDelay: 200 * time.Millisecond},
			MinConnectTimeout: 200 * time.Millisecond,
		}),
	}
}

// Kill implements Cluster.
func (c *InMem) Kill(id string) error {
	c.mu.Lock()
	n := c.nodes[id]
	if n != nil {
		n.stopping = true
		c.nodes[id] = nil
	}
	c.mu.Unlock()
	if n != nil {
		c.teardown(id, n)
	}
	return nil
}

// Restart implements Cluster.
func (c *InMem) Restart(id string) error { return c.start(id) }

// Pause implements Cluster.
func (c *InMem) Pause(id string) error { c.gates[id].pause(); return nil }

// Resume implements Cluster.
func (c *InMem) Resume(id string) error { c.gates[id].resume(); return nil }

// Block implements Cluster.
func (c *InMem) Block(links [][2]string) error {
	for _, l := range links {
		c.net.Cut(raft.NodeID(l[0]), raft.NodeID(l[1]))
		c.net.Cut(raft.NodeID(l[1]), raft.NodeID(l[0]))
	}
	return nil
}

// Heal implements Cluster.
func (c *InMem) Heal() error { c.net.Heal(); return nil }

// Degrade implements Cluster.
func (c *InMem) Degrade(delay, jitter time.Duration, loss float64) error {
	c.net.SetDelay(max(0, delay-jitter), delay+jitter)
	c.net.SetDropRate(loss)
	return nil
}

// Restore implements Cluster.
func (c *InMem) Restore() error {
	c.net.SetDelay(0, 0)
	c.net.SetDropRate(0)
	return nil
}

// SkewClock implements Cluster.
func (c *InMem) SkewClock(id string, rate float64) error { c.clocks[id].SetRate(rate); return nil }

// Crashes implements Cluster.
func (c *InMem) Crashes() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := c.crashes
	c.crashes = nil
	return out
}

// Close stops every node and the network.
func (c *InMem) Close() error {
	c.mu.Lock()
	c.closed = true
	nodes := map[string]*imNode{}
	for id, n := range c.nodes {
		if n != nil {
			n.stopping = true
			nodes[id] = n
		}
		c.nodes[id] = nil
	}
	c.mu.Unlock()
	for _, g := range c.gates {
		g.resume()
	}
	for id, n := range nodes {
		c.teardown(id, n)
	}
	c.wg.Wait()
	c.net.Close()
	return nil
}

// Replica returns the state machine of a running node (for tests).
func (c *InMem) Replica(id string) (*server.Server, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.nodes[id]
	if n == nil {
		return nil, false
	}
	return n.srv, true
}

// ---- pause gate ----

// gate holds traffic of a paused node until it resumes.
type gate struct {
	mu sync.Mutex
	ch chan struct{} // nil: open
}

func (g *gate) wait(ctx context.Context) error {
	g.mu.Lock()
	ch := g.ch
	g.mu.Unlock()
	if ch == nil {
		return nil
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (g *gate) pause() {
	g.mu.Lock()
	if g.ch == nil {
		g.ch = make(chan struct{})
	}
	g.mu.Unlock()
}

func (g *gate) resume() {
	g.mu.Lock()
	if g.ch != nil {
		close(g.ch)
		g.ch = nil
	}
	g.mu.Unlock()
}

type gatedTransport struct {
	t raft.Transport
	g *gate
}

func (t gatedTransport) RequestVote(ctx context.Context, to raft.NodeID, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	if err := t.g.wait(ctx); err != nil {
		return nil, err
	}
	return t.t.RequestVote(ctx, to, a)
}

func (t gatedTransport) AppendEntries(ctx context.Context, to raft.NodeID, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	if err := t.g.wait(ctx); err != nil {
		return nil, err
	}
	return t.t.AppendEntries(ctx, to, a)
}

func (t gatedTransport) InstallSnapshot(ctx context.Context, to raft.NodeID, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	if err := t.g.wait(ctx); err != nil {
		return nil, err
	}
	return t.t.InstallSnapshot(ctx, to, a)
}

type gatedHandler struct {
	h raft.Handler
	g *gate
}

func (h gatedHandler) HandleRequestVote(ctx context.Context, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	if err := h.g.wait(ctx); err != nil {
		return nil, err
	}
	return h.h.HandleRequestVote(ctx, a)
}

func (h gatedHandler) HandleAppendEntries(ctx context.Context, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	if err := h.g.wait(ctx); err != nil {
		return nil, err
	}
	return h.h.HandleAppendEntries(ctx, a)
}

func (h gatedHandler) HandleInstallSnapshot(ctx context.Context, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	if err := h.g.wait(ctx); err != nil {
		return nil, err
	}
	return h.h.HandleInstallSnapshot(ctx, a)
}
