// Package inmem is an in-process raft.Transport for tests. It can drop,
// delay, reorder, and partition messages, and it deep-copies every request
// and reply so nodes never share memory (as on a real network).
//
// Fault model, applied independently to the request leg and the reply leg:
//   - Reachability is checked at send time AND again at delivery time, so a
//     partition that starts while a message is in flight drops it.
//   - A lost message (dropped, partitioned, or destination down) looks like
//     a timeout: the call blocks until ctx is done (or the network closes).
//     With Options.FailFast it returns immediately instead.
//   - Losing the reply leg means the handler RAN but the caller sees an
//     error — exactly the "outcome unknown" case raft.Transport documents.
package inmem

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/themaheshrm/RaftForge/raft"
)

// Errors returned by calls. A lost call wraps both the reason and, unless
// FailFast is set, the ctx error, so errors.Is works for either.
var (
	ErrDropped     = errors.New("inmem: message dropped")
	ErrUnreachable = errors.New("inmem: destination unreachable")
	ErrClosed      = errors.New("inmem: network closed")
	ErrNilReply    = errors.New("inmem: handler returned nil reply and nil error")
)

// Options configures a Network.
type Options struct {
	// Clock drives message delays. Defaults to raft.RealClock().
	Clock raft.Clock
	// Seed seeds the RNG used for drop decisions and delays.
	Seed uint64
	// FailFast makes lost messages return an error immediately instead of
	// blocking until the caller's ctx is done.
	FailFast bool
}

// RPCKind identifies an RPC type in Stats.
type RPCKind int

// RPC kinds tracked by Stats.
const (
	KindRequestVote RPCKind = iota
	KindAppendEntries
	KindInstallSnapshot
	numKinds
)

func (k RPCKind) String() string {
	switch k {
	case KindRequestVote:
		return "RequestVote"
	case KindAppendEntries:
		return "AppendEntries"
	case KindInstallSnapshot:
		return "InstallSnapshot"
	default:
		return fmt.Sprintf("RPCKind(%d)", int(k))
	}
}

// Counts are per-kind message counters.
type Counts struct {
	Sent      int64 // calls started
	Delivered int64 // handler invoked
	Replied   int64 // reply returned to caller successfully
	Lost      int64 // request or reply leg lost (dropped / unreachable / closed)
}

type link struct{ from, to raft.NodeID }

// Network is a simulated network connecting raft nodes. All methods are
// safe for concurrent use and may be called while RPCs are in flight.
type Network struct {
	clock    raft.Clock
	failFast bool
	closed   chan struct{}
	closeMu  sync.Once

	mu       sync.Mutex
	rng      *rand.Rand
	handlers map[raft.NodeID]raft.Handler
	down     map[raft.NodeID]bool
	cut      map[link]bool       // directed links that are cut
	groups   map[raft.NodeID]int // partition group per node; nil = no partition
	dropRate float64             // per leg
	minDelay time.Duration       // per leg
	maxDelay time.Duration       // per leg
	reorderP float64             // per leg probability of extra delay
	reorderD time.Duration       // the extra delay
	stats    [numKinds]Counts
}

// New creates an empty Network.
func New(opts Options) *Network {
	clk := opts.Clock
	if clk == nil {
		clk = raft.RealClock()
	}
	return &Network{
		clock:    clk,
		failFast: opts.FailFast,
		closed:   make(chan struct{}),
		rng:      rand.New(rand.NewPCG(opts.Seed, opts.Seed^0x9e3779b97f4a7c15)),
		handlers: make(map[raft.NodeID]raft.Handler),
		down:     make(map[raft.NodeID]bool),
		cut:      make(map[link]bool),
	}
}

// Register attaches h as the receiver for id, replacing any previous
// handler. Re-registering is how tests "restart" a node: messages
// delivered after this call reach the new handler.
func (n *Network) Register(id raft.NodeID, h raft.Handler) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.handlers[id] = h
}

// Unregister removes id's handler; messages to id become unreachable.
func (n *Network) Unregister(id raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.handlers, id)
}

// Endpoint returns the raft.Transport that node id uses to send.
func (n *Network) Endpoint(id raft.NodeID) raft.Transport {
	return &endpoint{net: n, from: id}
}

// Disconnect isolates id completely (both directions), like pulling its
// network cable. The node keeps running.
func (n *Network) Disconnect(id raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.down[id] = true
}

// Reconnect undoes Disconnect.
func (n *Network) Reconnect(id raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.down, id)
}

// Partition splits the cluster: nodes may talk only to nodes in the same
// group. Nodes not listed in any group are isolated. It replaces any
// previous partition; Cut links and Disconnect still apply on top.
func (n *Network) Partition(groups ...[]raft.NodeID) {
	g := make(map[raft.NodeID]int)
	for i, grp := range groups {
		for _, id := range grp {
			if _, dup := g[id]; dup {
				panic(fmt.Sprintf("inmem: node %q appears in more than one partition group", id))
			}
			g[id] = i
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.groups = g
}

// Heal removes the partition and all cut links. Disconnected nodes stay
// disconnected (use Reconnect).
func (n *Network) Heal() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.groups = nil
	n.cut = make(map[link]bool)
}

// Cut blocks messages from -> to only (an asymmetric fault). Note an RPC
// from `to` to `from` then has its REPLY lost: the handler runs, the
// caller sees an error.
func (n *Network) Cut(from, to raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.cut[link{from, to}] = true
}

// Restore undoes Cut(from, to).
func (n *Network) Restore(from, to raft.NodeID) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.cut, link{from, to})
}

// SetDropRate sets the probability in [0,1] that each leg (request or
// reply) is lost.
func (n *Network) SetDropRate(p float64) {
	if p < 0 || p > 1 {
		panic(fmt.Sprintf("inmem: drop rate %v out of [0,1]", p))
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.dropRate = p
}

// SetDelay makes each leg take a uniform random time in [min, max].
// Concurrent messages with random delays arrive out of order.
func (n *Network) SetDelay(minDelay, maxDelay time.Duration) {
	if minDelay < 0 || maxDelay < minDelay {
		panic(fmt.Sprintf("inmem: bad delay range [%v, %v]", minDelay, maxDelay))
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.minDelay, n.maxDelay = minDelay, maxDelay
}

// SetReorder adds `extra` delay to each leg with probability p, so that
// message is overtaken by later ones even when SetDelay is zero.
func (n *Network) SetReorder(p float64, extra time.Duration) {
	if p < 0 || p > 1 || extra < 0 {
		panic(fmt.Sprintf("inmem: bad reorder (p=%v, extra=%v)", p, extra))
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	n.reorderP, n.reorderD = p, extra
}

// Stats returns a snapshot of the counters for kind.
func (n *Network) Stats(kind RPCKind) Counts {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.stats[kind]
}

// Close fails every in-flight and future call with ErrClosed.
func (n *Network) Close() {
	n.closeMu.Do(func() { close(n.closed) })
}

// leg decides the fate of one message leg at send time: the delay to apply,
// or the reason it is lost.
func (n *Network) leg(from, to raft.NodeID) (delay time.Duration, lost error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	select {
	case <-n.closed:
		return 0, ErrClosed
	default:
	}
	if !n.reachableLocked(from, to) {
		return 0, ErrUnreachable
	}
	if n.dropRate > 0 && n.rng.Float64() < n.dropRate {
		return 0, ErrDropped
	}
	delay = n.minDelay
	if n.maxDelay > n.minDelay {
		delay += time.Duration(n.rng.Int64N(int64(n.maxDelay-n.minDelay) + 1))
	}
	if n.reorderP > 0 && n.rng.Float64() < n.reorderP {
		delay += n.reorderD
	}
	return delay, nil
}

// arrive re-checks reachability at delivery time and returns the handler
// registered NOW (it may have been replaced by a restart).
func (n *Network) arrive(from, to raft.NodeID) (raft.Handler, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	select {
	case <-n.closed:
		return nil, ErrClosed
	default:
	}
	if !n.reachableLocked(from, to) {
		return nil, ErrUnreachable
	}
	return n.handlers[to], nil
}

func (n *Network) reachableLocked(from, to raft.NodeID) bool {
	if n.down[from] || n.down[to] || n.cut[link{from, to}] {
		return false
	}
	if n.groups != nil {
		gf, okf := n.groups[from]
		gt, okt := n.groups[to]
		if !okf || !okt || gf != gt {
			return false
		}
	}
	return true
}

func (n *Network) count(kind RPCKind, f func(*Counts)) {
	n.mu.Lock()
	defer n.mu.Unlock()
	f(&n.stats[kind])
}

// lose records a lost leg and, unless FailFast, blocks like a timeout.
func (n *Network) lose(ctx context.Context, kind RPCKind, reason error) error {
	n.count(kind, func(c *Counts) { c.Lost++ })
	if n.failFast || errors.Is(reason, ErrClosed) {
		return reason
	}
	select {
	case <-ctx.Done():
		return fmt.Errorf("%w: %w", reason, ctx.Err())
	case <-n.closed:
		return fmt.Errorf("%w: %w", reason, ErrClosed)
	}
}

// wait sleeps for d on the network's clock, or until ctx/close.
func (n *Network) wait(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := n.clock.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.closed:
		return ErrClosed
	}
}

// call runs one RPC through the simulated network: request leg, handler,
// reply leg. Req and Resp are cloned so caller and handler share nothing.
func call[A, B any](
	ctx context.Context, n *Network, kind RPCKind, from, to raft.NodeID, req *A,
	cloneReq func(*A) *A, cloneResp func(*B) *B,
	invoke func(raft.Handler, context.Context, *A) (*B, error),
) (*B, error) {
	n.count(kind, func(c *Counts) { c.Sent++ })

	// Request leg. Clone before any delay: the caller may reuse req as soon
	// as we return, and a real network serializes at send time.
	reqCopy := cloneReq(req)
	if delay, lost := n.leg(from, to); lost != nil {
		return nil, n.lose(ctx, kind, lost)
	} else if err := n.wait(ctx, delay); err != nil {
		return nil, err
	}
	h, lost := n.arrive(from, to)
	if lost == nil && h == nil {
		lost = ErrUnreachable // nobody registered (node crashed)
	}
	if lost != nil {
		return nil, n.lose(ctx, kind, lost)
	}
	n.count(kind, func(c *Counts) { c.Delivered++ })

	// Run the handler on its own goroutine so a cancelled caller returns
	// promptly while the server side keeps going (as with gRPC).
	type result struct {
		resp *B
		err  error
	}
	done := make(chan result, 1)
	go func() {
		r, err := invoke(h, ctx, reqCopy)
		done <- result{r, err}
	}()
	var res result
	select {
	case res = <-done:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.closed:
		return nil, ErrClosed
	}
	if res.err != nil {
		return nil, res.err // application error: delivered as-is
	}
	if res.resp == nil {
		return nil, ErrNilReply
	}
	respCopy := cloneResp(res.resp)

	// Reply leg.
	if delay, lost := n.leg(to, from); lost != nil {
		return nil, n.lose(ctx, kind, lost)
	} else if err := n.wait(ctx, delay); err != nil {
		return nil, err
	}
	if _, lost := n.arrive(to, from); lost != nil {
		return nil, n.lose(ctx, kind, lost)
	}
	n.count(kind, func(c *Counts) { c.Replied++ })
	return respCopy, nil
}

type endpoint struct {
	net  *Network
	from raft.NodeID
}

var _ raft.Transport = (*endpoint)(nil)

func (e *endpoint) RequestVote(ctx context.Context, to raft.NodeID, args *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return call(ctx, e.net, KindRequestVote, e.from, to, args,
		(*raft.RequestVoteArgs).Clone, (*raft.RequestVoteReply).Clone,
		func(h raft.Handler, ctx context.Context, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
			return h.HandleRequestVote(ctx, a)
		})
}

func (e *endpoint) AppendEntries(ctx context.Context, to raft.NodeID, args *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	return call(ctx, e.net, KindAppendEntries, e.from, to, args,
		(*raft.AppendEntriesArgs).Clone, (*raft.AppendEntriesReply).Clone,
		func(h raft.Handler, ctx context.Context, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
			return h.HandleAppendEntries(ctx, a)
		})
}

func (e *endpoint) InstallSnapshot(ctx context.Context, to raft.NodeID, args *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	return call(ctx, e.net, KindInstallSnapshot, e.from, to, args,
		(*raft.InstallSnapshotArgs).Clone, (*raft.InstallSnapshotReply).Clone,
		func(h raft.Handler, ctx context.Context, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
			return h.HandleInstallSnapshot(ctx, a)
		})
}
