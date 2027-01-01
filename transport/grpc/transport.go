package grpctransport

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/themaheshrm/RaftForge/proto/raftpb"
	"github.com/themaheshrm/RaftForge/raft"
)

// Errors returned by Transport. Like every Transport error, each one
// means the outcome is unknown to the caller (raft.Transport contract),
// though ErrBackpressure, ErrUnknownPeer and ErrClosed in fact guarantee
// that nothing was sent.
var (
	// ErrBackpressure: the peer's send queue for this lane is full, so the
	// RPC was refused without being queued. Raft retries on its own
	// schedule (the next heartbeat or election timeout).
	ErrBackpressure = errors.New("grpctransport: send queue full")
	ErrUnknownPeer  = errors.New("grpctransport: unknown peer")
	ErrClosed       = errors.New("grpctransport: transport closed")
)

// Method names, as reported to the Observer and in Stats.
const (
	MethodRequestVote     = "RequestVote"
	MethodPreVote         = "PreVote"
	MethodAppendEntries   = "AppendEntries"
	MethodHeartbeat       = "Heartbeat" // AppendEntries with no entries
	MethodInstallSnapshot = "InstallSnapshot"
)

// Lane is one of a peer's two send queues.
type Lane int

const (
	// LaneControl carries votes and heartbeats: small, latency-critical
	// messages that decide elections and keep leases alive.
	LaneControl Lane = iota
	// LaneData carries AppendEntries with entries and snapshot chunks.
	LaneData
	numLanes
)

func (l Lane) String() string {
	if l == LaneControl {
		return "control"
	}
	return "data"
}

// Observer receives one call per RPC. Implementations must be safe for
// concurrent use and fast: they run on the send and handle paths.
type Observer interface {
	// ObserveSend reports an outbound RPC that was actually sent (not one
	// refused for backpressure or expired in the queue): d is the time
	// from leaving the queue to the reply or error.
	ObserveSend(peer raft.NodeID, method string, d time.Duration, err error)
	// ObserveHandle reports an inbound RPC: d is the time the local
	// raft.Handler took, including its fsync.
	ObserveHandle(method string, d time.Duration, err error)
}

// Config configures a Transport. Zero values mean the defaults.
type Config struct {
	// ID is this node's ID; an entry for it in Peers is ignored.
	ID raft.NodeID
	// Peers maps every other server's node ID to its gRPC address
	// (host:port, or any gRPC target).
	Peers map[raft.NodeID]string

	// ConnsPerPeer is the size of each peer's connection pool (default 2).
	// Connection 0 serves the control lane alone, so a heartbeat never
	// waits behind a snapshot chunk in a shared HTTP/2 flow-control
	// window; the data lane spreads its workers over the rest. With 1,
	// both lanes share one connection.
	ConnsPerPeer int
	// QueueDepth is how many RPCs may wait in each lane's queue for each
	// peer (default 64). A full queue refuses new RPCs (ErrBackpressure).
	QueueDepth int
	// Workers is how many RPCs each lane may have in flight to each peer
	// at once (default 4).
	Workers int
	// DefaultTimeout bounds an RPC whose context has no deadline
	// (default 1s). Raft always passes one; this is a safety net.
	DefaultTimeout time.Duration
	// MaxMsgSize bounds a single message in either direction (default
	// 64 MiB). It must hold MaxEntriesPerAppend entries and one snapshot
	// chunk; use the same value in ServerOptions.
	MaxMsgSize int

	// DialOptions are appended to the defaults (insecure credentials,
	// fast reconnect backoff, keepalives, message size limits), so they
	// can override them, e.g. with TLS credentials.
	DialOptions []grpc.DialOption
	// Observer, if set, is told about every RPC (see metrics.Raft).
	Observer Observer
}

// Defaults for Config.
const (
	DefaultConnsPerPeer = 2
	DefaultQueueDepth   = 64
	DefaultWorkers      = 4
	DefaultTimeout      = time.Second
	DefaultMaxMsgSize   = 64 << 20
)

func (c Config) withDefaults() Config {
	if c.ConnsPerPeer <= 0 {
		c.ConnsPerPeer = DefaultConnsPerPeer
	}
	if c.QueueDepth <= 0 {
		c.QueueDepth = DefaultQueueDepth
	}
	if c.Workers <= 0 {
		c.Workers = DefaultWorkers
	}
	if c.DefaultTimeout <= 0 {
		c.DefaultTimeout = DefaultTimeout
	}
	if c.MaxMsgSize <= 0 {
		c.MaxMsgSize = DefaultMaxMsgSize
	}
	if c.Observer == nil {
		c.Observer = nopObserver{}
	}
	return c
}

// Transport implements raft.Transport over gRPC.
//
// Each peer has a pool of connections and two lanes (control and data),
// each a bounded queue worked by a fixed set of goroutines:
//
//   - Pooling and lanes. Votes and heartbeats never queue behind bulk
//     transfers, neither in the transport nor on the wire (ConnsPerPeer).
//   - Bounded concurrency. At most Workers RPCs per lane are in flight to
//     a peer; the rest wait in the queue.
//   - Backpressure. When a queue is full the RPC fails at once with
//     ErrBackpressure instead of piling up goroutines and memory behind a
//     slow or dead peer. Raft treats it like any lost message.
//   - Deadlines. Every RPC carries the caller's deadline (or
//     DefaultTimeout) to the server; an RPC whose deadline passes while
//     it is queued is dropped without being sent, since its reply could no
//     longer be used.
//
// All methods are safe for concurrent use.
type Transport struct {
	cfg  Config
	opts []grpc.DialOption

	mu      sync.RWMutex // guards peers and retired
	peers   map[raft.NodeID]*peer
	retired bool // Close has begun: no new peers

	ctx    context.Context // cancelled by Close; parent of every RPC
	cancel context.CancelFunc
	closed sync.Once
	wg     sync.WaitGroup // workers and the closers of removed peers
}

var (
	_ raft.Transport   = (*Transport)(nil)
	_ raft.PeerUpdater = (*Transport)(nil)
)

type peer struct {
	id    raft.NodeID
	addr  string
	conns []*grpc.ClientConn
	lanes [numLanes]*lane

	ctx    context.Context // cancelled when the peer is removed or on Close
	cancel context.CancelFunc
	wg     sync.WaitGroup // this peer's workers
}

type lane struct {
	q        chan *job
	inflight atomic.Int64
	ok       atomic.Uint64
	failed   atomic.Uint64
	rejected atomic.Uint64
	expired  atomic.Uint64
}

type job struct {
	ctx    context.Context
	method string
	invoke func(context.Context, raftpb.RaftClient) (any, error)
	res    chan result // buffered: a worker never blocks on it
}

type result struct {
	reply any
	err   error
}

type nopObserver struct{}

func (nopObserver) ObserveSend(raft.NodeID, string, time.Duration, error) {}
func (nopObserver) ObserveHandle(string, time.Duration, error)            {}

// New creates the connection pools and starts the workers. Connections
// are established in the background and re-established with a short
// backoff whenever they fail, so peers may start in any order.
func New(cfg Config) (*Transport, error) {
	cfg = cfg.withDefaults()
	cfg.Peers = maps.Clone(cfg.Peers)
	delete(cfg.Peers, cfg.ID)
	opts := append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		// gRPC's default reconnect backoff grows to 2 minutes. A peer that
		// restarts must be reachable again within an election timeout or
		// so, not minutes later.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: time.Second,
		}),
		// Detect a silently dead peer (host gone, no RST) on idle
		// connections; Raft traffic itself is never idle for long.
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 5 * time.Second, PermitWithoutStream: true}),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(cfg.MaxMsgSize), grpc.MaxCallSendMsgSize(cfg.MaxMsgSize)),
	}, cfg.DialOptions...)

	ctx, cancel := context.WithCancel(context.Background())
	t := &Transport{cfg: cfg, opts: opts, peers: make(map[raft.NodeID]*peer, len(cfg.Peers)), ctx: ctx, cancel: cancel}
	for _, id := range slices.Sorted(maps.Keys(cfg.Peers)) {
		p, err := t.newPeer(id, cfg.Peers[id])
		if err != nil {
			_ = t.Close()
			return nil, err
		}
		t.peers[id] = p
	}
	return t, nil
}

// newPeer opens the connection pool for one peer and starts its workers.
func (t *Transport) newPeer(id raft.NodeID, addr string) (*peer, error) {
	p := &peer{id: id, addr: addr}
	for range t.cfg.ConnsPerPeer {
		cc, err := grpc.NewClient(p.addr, t.opts...)
		if err != nil {
			_ = p.closeConns() // the dial error is the one to report
			return nil, fmt.Errorf("grpctransport: peer %s (%s): %w", id, p.addr, err)
		}
		cc.Connect() // dial now: the first election should not pay for it
		p.conns = append(p.conns, cc)
	}
	p.ctx, p.cancel = context.WithCancel(t.ctx)
	for l := range numLanes {
		p.lanes[l] = &lane{q: make(chan *job, t.cfg.QueueDepth)}
		for w := range t.cfg.Workers {
			t.wg.Add(1)
			p.wg.Add(1)
			go t.work(p, p.lanes[l], raftpb.NewRaftClient(p.conn(l, w)))
		}
	}
	return p, nil
}

func (p *peer) closeConns() error {
	var errs []error
	for _, cc := range p.conns {
		errs = append(errs, cc.Close())
	}
	return errors.Join(errs...)
}

// UpdatePeers implements raft.PeerUpdater: it opens pools for new members,
// reopens those whose address changed and drops the rest. A member without
// an address keeps whatever it had. It does not block: connections are
// dialled and torn down in the background. A peer whose address is not a
// valid gRPC target is left out, so RPCs to it fail with ErrUnknownPeer.
func (t *Transport) UpdatePeers(members []raft.Member) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.retired {
		return
	}
	keep := make(map[raft.NodeID]bool, len(members))
	for _, m := range members {
		if m.ID == t.cfg.ID {
			continue
		}
		keep[m.ID] = true
		old := t.peers[m.ID]
		if m.Addr == "" || old != nil && old.addr == m.Addr {
			continue
		}
		p, err := t.newPeer(m.ID, m.Addr)
		if err != nil {
			continue
		}
		if old != nil {
			t.drop(old)
		}
		t.peers[m.ID] = p
	}
	for id, p := range t.peers {
		if !keep[id] {
			t.drop(p)
			delete(t.peers, id)
		}
	}
}

// drop stops p's workers and closes its connections in the background.
func (t *Transport) drop(p *peer) {
	p.cancel()
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		p.wg.Wait()
		_ = p.closeConns() // nothing to do about it
	}()
}

func (t *Transport) peer(id raft.NodeID) *peer {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.peers[id]
}

// conn picks the connection worker w of lane l uses.
func (p *peer) conn(l Lane, w int) *grpc.ClientConn {
	if len(p.conns) == 1 || l == LaneControl {
		return p.conns[0]
	}
	return p.conns[1+w%(len(p.conns)-1)]
}

// Close stops the workers, cancels in-flight RPCs and closes every
// connection. RPCs issued afterwards fail with ErrClosed. Idempotent.
func (t *Transport) Close() error {
	var errs []error
	t.closed.Do(func() {
		t.mu.Lock()
		t.retired = true
		t.mu.Unlock()
		t.cancel()
		t.wg.Wait()
		t.mu.RLock()
		defer t.mu.RUnlock()
		for _, p := range t.peers {
			errs = append(errs, p.closeConns())
		}
	})
	return errors.Join(errs...)
}

// RequestVote implements raft.Transport.
func (t *Transport) RequestVote(ctx context.Context, to raft.NodeID, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	method := MethodRequestVote
	if args.PreVote {
		method = MethodPreVote
	}
	req := requestVoteToPB(args)
	r, err := call(ctx, t, to, LaneControl, method, func(ctx context.Context, c raftpb.RaftClient) (*raftpb.RequestVoteResponse, error) {
		return c.RequestVote(ctx, req)
	})
	if err != nil {
		return nil, err
	}
	return requestVoteReplyFromPB(r), nil
}

// AppendEntries implements raft.Transport. Heartbeats (no entries) use
// the control lane, everything else the data lane.
func (t *Transport) AppendEntries(ctx context.Context, to raft.NodeID, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	l, method := LaneData, MethodAppendEntries
	if len(args.Entries) == 0 {
		l, method = LaneControl, MethodHeartbeat
	}
	req := appendEntriesToPB(args)
	r, err := call(ctx, t, to, l, method, func(ctx context.Context, c raftpb.RaftClient) (*raftpb.AppendEntriesResponse, error) {
		return c.AppendEntries(ctx, req)
	})
	if err != nil {
		return nil, err
	}
	return appendEntriesReplyFromPB(r), nil
}

// InstallSnapshot implements raft.Transport (one chunk per call).
func (t *Transport) InstallSnapshot(ctx context.Context, to raft.NodeID, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	req := installSnapshotToPB(args)
	r, err := call(ctx, t, to, LaneData, MethodInstallSnapshot, func(ctx context.Context, c raftpb.RaftClient) (*raftpb.InstallSnapshotResponse, error) {
		return c.InstallSnapshot(ctx, req)
	})
	if err != nil {
		return nil, err
	}
	return installSnapshotReplyFromPB(r), nil
}

// call queues one RPC on to's lane l and waits for its reply, ctx, or Close.
func call[R any](ctx context.Context, t *Transport, to raft.NodeID, l Lane, method string,
	invoke func(context.Context, raftpb.RaftClient) (R, error),
) (R, error) {
	var zero R
	p := t.peer(to)
	if p == nil {
		return zero, fmt.Errorf("%w %q", ErrUnknownPeer, to)
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, t.cfg.DefaultTimeout)
		defer cancel()
	}
	if t.ctx.Err() != nil {
		return zero, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	j := &job{
		ctx: ctx, method: method, res: make(chan result, 1),
		invoke: func(ctx context.Context, c raftpb.RaftClient) (any, error) { return invoke(ctx, c) },
	}
	ln := p.lanes[l]
	select {
	case ln.q <- j:
	default:
		ln.rejected.Add(1)
		return zero, fmt.Errorf("%s to %s: %w", method, to, ErrBackpressure)
	}
	select {
	case r := <-j.res:
		if r.err != nil {
			return zero, fmt.Errorf("grpctransport: %s to %s: %w", method, to, r.err)
		}
		return r.reply.(R), nil
	case <-ctx.Done():
		return zero, ctx.Err()
	case <-p.ctx.Done():
		if t.ctx.Err() != nil {
			return zero, ErrClosed
		}
		return zero, fmt.Errorf("%w %q: removed", ErrUnknownPeer, to)
	}
}

// work runs one lane worker: it takes queued RPCs and sends them on rc.
func (t *Transport) work(p *peer, ln *lane, rc raftpb.RaftClient) {
	defer t.wg.Done()
	defer p.wg.Done()
	for {
		var j *job
		select {
		case <-p.ctx.Done():
			return
		case j = <-ln.q:
		}
		if err := j.ctx.Err(); err != nil {
			// The caller has given up; sending now would only add load
			// to a peer that is probably already slow.
			ln.expired.Add(1)
			j.res <- result{err: err}
			continue
		}
		// Bound the RPC by Close as well as by the caller's deadline.
		ctx, cancel := context.WithCancel(j.ctx)
		stop := context.AfterFunc(p.ctx, cancel)
		ln.inflight.Add(1)
		start := time.Now()
		reply, err := j.invoke(ctx, rc)
		d := time.Since(start)
		ln.inflight.Add(-1)
		stop()
		cancel()
		if err != nil {
			ln.failed.Add(1)
		} else {
			ln.ok.Add(1)
		}
		t.cfg.Observer.ObserveSend(p.id, j.method, d, err)
		j.res <- result{reply: reply, err: err}
	}
}

// LaneStats describes one lane of one peer.
type LaneStats struct {
	Peer     raft.NodeID
	Lane     Lane
	Queued   int   // RPCs waiting for a worker
	InFlight int64 // RPCs sent and awaiting a reply
	// Totals since New.
	OK       uint64 // replies received
	Failed   uint64 // sent, but failed (timeout, unreachable, remote error)
	Rejected uint64 // refused because the queue was full
	Expired  uint64 // dropped unsent: the deadline passed in the queue
}

// Stats returns the state of every lane, ordered by peer, then lane.
func (t *Transport) Stats() []LaneStats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make([]LaneStats, 0, len(t.peers)*int(numLanes))
	for _, id := range slices.Sorted(maps.Keys(t.peers)) {
		p := t.peers[id]
		for l, ln := range p.lanes {
			out = append(out, LaneStats{
				Peer: id, Lane: Lane(l), Queued: len(ln.q), InFlight: ln.inflight.Load(),
				OK: ln.ok.Load(), Failed: ln.failed.Load(), Rejected: ln.rejected.Load(), Expired: ln.expired.Load(),
			})
		}
	}
	return out
}
