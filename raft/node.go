package raft

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Errors returned by Node methods.
var (
	ErrStopped   = errors.New("raft: node stopped")
	ErrNotLeader = errors.New("raft: not the leader")
)

// Node is a running Raft server. It owns exactly one goroutine — the event
// loop — which is the only code that touches Raft state (the core). Every
// input becomes an event on n.events:
//
//   - inbound RPCs (Handle* methods),
//   - replies to outbound RPCs (from per-RPC sender goroutines),
//   - status queries,
//
// plus the loop's single timer, always armed for core.nextDeadline().
// No mutex protects Raft state, and none may be added: if you need state
// from outside the loop, send an event.
type Node struct {
	cfg Config

	events chan func(*core)
	// proposals queues Propose calls separately from other events so the
	// loop can take every queued one at once (see Config.MaxProposalBatch).
	proposals chan *proposal
	batch     []*proposal // reused by the loop
	cmds      [][]byte    // reused by the loop
	// readq queues ReadIndex calls; the loop confirms every queued read
	// with one heartbeat round. inflight is the loop's own table.
	readq    chan *readCall
	inflight map[uint64]*readCall
	readSeq  uint64
	// confWaits are ChangeMembership calls awaiting commitment; loop only.
	confWaits []*confWait
	// release holds the completions of the inputs handled in this loop
	// iteration; they run only after storage is durable. Loop only.
	release []chan struct{}
	// parked are pipelined AppendEntries that arrived ahead of their
	// predecessor. Loop only.
	parked  []*parkedAppend
	stopCh  chan struct{} // closed to ask the loop to exit
	stopped sync.Once
	done    chan struct{} // closed when the loop has exited
	err     error         // fatal error; written by the loop before done closes
	// Waiting requests watch one of stopSignals, all closed after done. A
	// select locks every channel in it, so with many requests waiting on
	// done itself, that one lock is a hotspot.
	stopSignals [stopShards]chan struct{}
	nextSignal  atomic.Uint32

	ctx    context.Context // cancelled on Stop; parent of every outbound RPC
	cancel context.CancelFunc
	sends  sync.WaitGroup // outbound RPC goroutines

	// Apply path: the loop appends to applyQ (never blocks); the applier
	// goroutine moves messages from applyQ to applyCh (may block on the
	// consumer). applyQ is a hand-off buffer, not Raft state.
	applyCh     chan ApplyMsg
	applyMu     sync.Mutex
	applyCond   *sync.Cond
	applyQ      []ApplyMsg
	applyClosed bool
	applierDone chan struct{}
}

var _ Handler = (*Node)(nil)

// NewNode validates cfg, loads persistent state from cfg.Storage, and starts
// the node as a follower (Fig2/Followers).
func NewNode(cfg Config) (*Node, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	cfg = cfg.withDefaults()
	cfg.Peers = append([]NodeID(nil), cfg.Peers...)
	cfg.Addrs = maps.Clone(cfg.Addrs)
	st, err := cfg.Storage.Load()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:         cfg,
		events:      make(chan func(*core)),
		proposals:   make(chan *proposal, cfg.MaxProposalBatch),
		readq:       make(chan *readCall, cfg.MaxReadBatch),
		inflight:    map[uint64]*readCall{},
		stopCh:      make(chan struct{}),
		done:        make(chan struct{}),
		ctx:         ctx,
		cancel:      cancel,
		applyCh:     make(chan ApplyMsg, cfg.ApplyBuffer),
		applierDone: make(chan struct{}),
	}
	n.applyCond = sync.NewCond(&n.applyMu)
	for i := range n.stopSignals {
		n.stopSignals[i] = make(chan struct{})
	}
	c := newCore(&n.cfg, st, cfg.Clock.Now())
	n.applyQ = c.takeApplies() // the stored snapshot, if any, comes first
	n.updatePeers(c)
	go n.applier()
	go n.run(c)
	return n, nil
}

const stopShards = 32

// stopSignal is a channel that closes when the node has stopped, for one
// request to wait on.
func (n *Node) stopSignal() <-chan struct{} {
	return n.stopSignals[n.nextSignal.Add(1)%stopShards]
}

// ID returns the node's ID.
func (n *Node) ID() NodeID { return n.cfg.ID }

// ApplyCh delivers committed entries (see ApplyMsg for the contract).
// It is closed after Stop.
func (n *Node) ApplyCh() <-chan ApplyMsg { return n.applyCh }

// Done is closed when the node has stopped, by Stop or a fatal error.
func (n *Node) Done() <-chan struct{} { return n.done }

// Stop shuts the node down and waits for all of its goroutines. It returns
// the fatal error that stopped the node earlier, if any. Idempotent.
// Committed entries not yet received from ApplyCh are discarded; a
// restarted node replays them.
func (n *Node) Stop() error {
	n.stopped.Do(func() { close(n.stopCh) })
	<-n.done
	n.cancel()
	n.sends.Wait()
	n.applyMu.Lock()
	n.applyClosed = true
	n.applyCond.Broadcast()
	n.applyMu.Unlock()
	<-n.applierDone
	return n.err
}

// Propose appends cmd to the replicated log if this node is the leader and
// returns the index and term it was assigned. Success means only that the
// entry was appended locally: it is committed when (and if) an ApplyMsg
// with the same Index AND Term arrives. A different Term at that Index
// means another leader's entry won and this proposal was lost.
//
// Concurrent proposals are group-committed: the leader appends every
// proposal queued behind the one in progress with a single fsync (see
// Config.MaxProposalBatch). Each still gets its own index.
func (n *Node) Propose(ctx context.Context, cmd []byte) (uint64, uint64, error) {
	// Copied now: if ctx expires while p is queued, the loop may still
	// append it after we return, and the caller may reuse cmd by then.
	p := &proposal{cmd: cloneBytes(cmd), done: make(chan struct{})}
	stopped := n.stopSignal()
	select {
	case n.proposals <- p:
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	case <-stopped:
		return 0, 0, ErrStopped
	}
	// p's result fields may be read only after done is closed (the loop
	// writes them first); on the error paths below they are not read.
	select {
	case <-p.done:
	case <-ctx.Done():
		return 0, 0, ctx.Err()
	case <-stopped:
		return 0, 0, ErrStopped
	}
	if !p.ok {
		return 0, 0, ErrNotLeader
	}
	return p.index, p.term, nil
}

// Snapshot compacts the log: data is the state machine's serialized state
// after applying entry index (an index it received on ApplyCh). Raft makes
// the snapshot durable, then discards the log through index; followers
// that need discarded entries receive the snapshot instead (InstallSnapshot).
// A snapshot at or below the current one is a no-op.
func (n *Node) Snapshot(ctx context.Context, index uint64, data []byte) error {
	var serr error
	if err := n.do(ctx, func(c *core) { serr = c.takeSnapshot(index, data) }); err != nil {
		return err
	}
	return serr
}

// ReadIndex returns an index at which a linearizable read may be served:
// once the state machine has applied it, its state reflects every write
// that completed before ReadIndex was called (thesis §6.4). The index is
// always that of a delivered entry (or 0, or a snapshot's), so waiting for
// an ApplyMsg with Index >= it terminates. Only the
// leader can answer; others return ErrNotLeader. ErrLeadershipLost means
// the leader stepped down first; the read was not served.
//
// It costs one heartbeat round to a majority, shared by every read queued
// behind it, and no log write. With Config.LeaseReads, a leader holding a
// lease answers without the round.
func (n *Node) ReadIndex(ctx context.Context) (uint64, error) {
	r := &readCall{done: make(chan struct{})}
	stopped := n.stopSignal()
	select {
	case n.readq <- r:
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-stopped:
		return 0, ErrStopped
	}
	select {
	case <-r.done:
		return r.index, r.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-stopped:
		return 0, ErrStopped
	}
}

// readCall is one queued ReadIndex call; the loop fills index/err and
// closes done.
type readCall struct {
	done  chan struct{}
	index uint64
	err   error
}

// readQueued registers r and every read queued behind it. Runs on the loop.
func (n *Node) readQueued(c *core, r *readCall) {
	ids := []uint64{n.addRead(r)}
drain:
	for len(ids) < n.cfg.MaxReadBatch {
		select {
		case q := <-n.readq:
			ids = append(ids, n.addRead(q))
		default:
			break drain
		}
	}
	c.requestReads(ids)
}

func (n *Node) addRead(r *readCall) uint64 {
	n.readSeq++
	n.inflight[n.readSeq] = r
	return n.readSeq
}

// proposal is one queued Propose call. The loop sets index, term and ok,
// then closes done.
type proposal struct {
	cmd         []byte
	done        chan struct{}
	index, term uint64
	ok          bool
}

// proposeQueued appends p and every proposal already queued behind it (up
// to MaxProposalBatch) as one batch, then completes them all. Runs on the
// loop.
func (n *Node) proposeQueued(c *core, p *proposal) {
	batch := n.batch[:0]
	batch = append(batch, p)
drain:
	for len(batch) < n.cfg.MaxProposalBatch {
		select {
		case q := <-n.proposals:
			batch = append(batch, q)
		default:
			break drain
		}
	}
	cmds := n.cmds[:0]
	for _, q := range batch {
		cmds = append(cmds, q.cmd)
	}
	first, term, ok := c.proposeBatch(cmds) // durable when it returns
	for i, q := range batch {
		q.index, q.term, q.ok = first+uint64(i), term, ok
		n.release = append(n.release, q.done)
	}
	clear(batch) // drop references so finished proposals can be collected
	clear(cmds)
	n.batch, n.cmds = batch, cmds
}

// ChangeMembership makes one single-server change (membership.go) and waits
// until it is committed. It returns the index of the configuration entry.
//
// ErrLeadershipLost, or ctx ending, means the outcome is unknown; repeating
// the same change is safe.
func (n *Node) ChangeMembership(ctx context.Context, ch ConfChange) (uint64, error) {
	w := &confWait{done: make(chan struct{})}
	var cerr error
	if err := n.do(ctx, func(c *core) {
		w.index, cerr = c.changeMembership(ch)
		w.term = c.currentTerm
		if cerr == nil {
			n.confWaits = append(n.confWaits, w)
		}
	}); err != nil {
		return 0, err
	}
	if cerr != nil {
		return 0, cerr
	}
	select {
	case <-w.done:
		return w.index, w.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-n.done:
		return 0, ErrStopped
	}
}

type confWait struct {
	index, term uint64
	done        chan struct{}
	err         error
}

// resolveConfWaits completes the changes that are now committed, or that
// this node can no longer vouch for. Runs on the loop.
func (n *Node) resolveConfWaits(c *core) {
	keep := n.confWaits[:0]
	for _, w := range n.confWaits {
		leading := c.role == Leader && c.currentTerm == w.term
		committed := c.commitIndex >= w.index &&
			(leading || w.index >= c.snapIndex && w.index <= c.lastIndex() && c.termAt(w.index) == w.term)
		switch {
		case committed:
		case leading:
			keep = append(keep, w)
			continue
		default:
			w.err = ErrLeadershipLost
		}
		close(w.done)
	}
	clear(n.confWaits[len(keep):])
	n.confWaits = keep
}

// updatePeers tells the transport about a new configuration.
func (n *Node) updatePeers(c *core) {
	if !c.confDirty {
		return
	}
	c.confDirty = false
	if u, ok := n.cfg.Transport.(PeerUpdater); ok {
		u.UpdatePeers(slices.Clone(c.conf.Members))
	}
}

// Status returns a snapshot of the node's Raft state.
func (n *Node) Status() (Status, error) {
	var s Status
	if err := n.do(context.Background(), func(c *core) { s = c.status() }); err != nil {
		return Status{}, err
	}
	return s, nil
}

// The Handle* methods below must not touch their result variable when do
// fails: the loop may still be writing it (see do).

// HandleRequestVote implements Handler.
func (n *Node) HandleRequestVote(ctx context.Context, args *RequestVoteArgs) (*RequestVoteReply, error) {
	var r *RequestVoteReply
	if err := n.do(ctx, func(c *core) { r = c.handleRequestVote(args) }); err != nil {
		return nil, err
	}
	return r, nil
}

// HandleAppendEntries implements Handler.
func (n *Node) HandleAppendEntries(ctx context.Context, args *AppendEntriesArgs) (*AppendEntriesReply, error) {
	p := &parkedAppend{args: args, done: make(chan struct{})}
	ev := func(c *core) {
		p.reply = c.handleAppendEntries(args)
		if n.cfg.MaxInflightAppends > 1 && aheadOfLog(c, args, p.reply) {
			p.at = c.now
			n.parked = append(n.parked, p)
			return
		}
		n.release = append(n.release, p.done)
	}
	select {
	case n.events <- ev:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.done:
		return nil, ErrStopped
	}
	// p.reply may be read only after done is closed (see do).
	select {
	case <-p.done:
		return p.reply, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-n.done:
		return nil, ErrStopped
	}
}

// Pipelined AppendEntries travel as independent RPCs, so one can overtake
// the one before it. Rejecting it would make the leader stop pipelining and
// resend, so the follower holds it briefly instead: to the leader that is
// just a slower reply. If the predecessor was lost, the rejection is sent
// after parkLimit (on the next input; heartbeats guarantee one).
type parkedAppend struct {
	args  *AppendEntriesArgs
	reply *AppendEntriesReply
	at    time.Time
	done  chan struct{}
}

const parkLimit = 10 * time.Millisecond

// aheadOfLog reports whether r rejected entries only because they start
// past the end of our log.
func aheadOfLog(c *core, a *AppendEntriesArgs, r *AppendEntriesReply) bool {
	return !r.Success && r.Term == a.Term && len(a.Entries) > 0 && a.PrevLogIndex > c.lastIndex()
}

// retryParked answers the held AppendEntries whose gap has closed, or which
// have waited long enough.
func (n *Node) retryParked(c *core) {
	for progress := true; progress; {
		progress = false
		keep := n.parked[:0]
		for _, p := range n.parked {
			if p.args.Term == c.currentTerm && p.args.PrevLogIndex > c.lastIndex() && c.now.Sub(p.at) < parkLimit {
				keep = append(keep, p)
				continue
			}
			p.reply = c.handleAppendEntries(p.args)
			n.release = append(n.release, p.done)
			progress = true
		}
		clear(n.parked[len(keep):])
		n.parked = keep
	}
}

// HandleInstallSnapshot implements Handler.
func (n *Node) HandleInstallSnapshot(ctx context.Context, args *InstallSnapshotArgs) (*InstallSnapshotReply, error) {
	var r *InstallSnapshotReply
	if err := n.do(ctx, func(c *core) { r = c.handleInstallSnapshot(args) }); err != nil {
		return nil, err
	}
	return r, nil
}

// do runs f on the event loop and waits for it. The variables f writes may
// be read only if do returns nil: that happens after `finished` is closed,
// which orders the loop's write before the caller's read. If do returns an
// error the loop may still run f later, so the caller must not read them.
func (n *Node) do(ctx context.Context, f func(*core)) error {
	finished := make(chan struct{})
	ev := func(c *core) {
		f(c)
		n.release = append(n.release, finished)
	}
	stopped := n.stopSignal()
	select {
	case n.events <- ev:
	case <-ctx.Done():
		return ctx.Err()
	case <-stopped:
		return ErrStopped
	}
	select {
	case <-finished:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-stopped: // fatal error while running f
		return ErrStopped
	}
}

// run is the event loop: the only goroutine that touches c.
func (n *Node) run(c *core) {
	defer func() {
		close(n.done)
		for _, s := range n.stopSignals {
			close(s)
		}
	}()
	defer func() {
		if r := recover(); r != nil {
			f, ok := r.(fatalError)
			if !ok && !recoverAssertions {
				panic(r) // a bug, e.g. a broken safety invariant: crash loudly
			}
			if ok {
				n.err = f
			} else {
				n.err = AssertionError{Msg: fmt.Sprint(r)}
			}
			n.stopped.Do(func() { close(n.stopCh) })
		}
	}()

	clock := n.cfg.Clock
	timer := clock.NewTimer(n.until(c))
	defer timer.Stop()
	var batch BatchStorage
	if n.cfg.GroupSync {
		batch, _ = n.cfg.Storage.(BatchStorage)
	}
	for {
		select {
		case <-n.stopCh:
			return
		case ev := <-n.events:
			c.now = clock.Now()
			ev(c)
		case p := <-n.proposals:
			c.now = clock.Now()
			n.proposeQueued(c, p)
		case r := <-n.readq:
			c.now = clock.Now()
			n.readQueued(c, r)
		case <-timer.C():
			c.now = clock.Now()
			c.tick()
		}
		if batch != nil {
			// Group fsync: take what is already waiting, then sync once.
			// The first input may have fsynced already (the batch starts
			// after it); the rest share the one below.
			batch.BeginBatch()
			n.drain(c)
			n.retryParked(c)
			if err := batch.Sync(); err != nil {
				panic(fatalError{err})
			}
		} else {
			n.retryParked(c)
		}
		for i, done := range n.release {
			close(done)
			n.release[i] = nil
		}
		n.release = n.release[:0]
		// Only now — after the handler returned and everything it changed
		// is durable — do messages leave the node.
		n.updatePeers(c) // first: a message may be for a new member
		n.resolveConfWaits(c)
		for _, m := range c.takeOutbox() {
			n.send(m)
		}
		for _, r := range c.takeReads() {
			if call := n.inflight[r.id]; call != nil {
				delete(n.inflight, r.id)
				call.index, call.err = r.index, r.err
				close(call.done)
			}
		}
		if a := c.takeApplies(); len(a) > 0 {
			n.applyMu.Lock()
			n.applyQ = append(n.applyQ, a...)
			n.applyCond.Signal()
			n.applyMu.Unlock()
		}
		timer.Reset(n.until(c))
	}
}

// drain handles inputs that are already queued, without blocking. Bounded,
// so a flood cannot hold back the fsync or the timer.
func (n *Node) drain(c *core) {
	for range n.cfg.MaxProposalBatch {
		select {
		case ev := <-n.events:
			ev(c)
		case p := <-n.proposals:
			n.proposeQueued(c, p)
		case r := <-n.readq:
			n.readQueued(c, r)
		default:
			return
		}
	}
}

// applier moves committed entries from applyQ to applyCh in order. It is
// the only goroutine that may block on the state machine, so a slow
// consumer delays application but never elections or replication
// (ApplyMsg contract rule 5).
func (n *Node) applier() {
	defer close(n.applierDone)
	defer close(n.applyCh)
	for {
		n.applyMu.Lock()
		for len(n.applyQ) == 0 && !n.applyClosed {
			n.applyCond.Wait()
		}
		if n.applyClosed {
			n.applyMu.Unlock()
			return
		}
		batch := n.applyQ
		n.applyQ = nil
		n.applyMu.Unlock()
		for _, m := range batch {
			select {
			case n.applyCh <- m:
			case <-n.stopCh:
				return
			}
		}
	}
}

func (n *Node) until(c *core) time.Duration {
	return max(c.nextDeadline().Sub(n.cfg.Clock.Now()), 0)
}

// send performs one outbound RPC on its own goroutine and feeds the reply
// back into the loop. A failed RPC is simply dropped: elections retry on
// the next timeout and heartbeats on the next interval.
func (n *Node) send(m message) {
	n.sends.Add(1)
	go func() {
		defer n.sends.Done()
		ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
		defer cancel()
		var ev func(*core)
		switch {
		case m.rv != nil:
			reply, err := n.cfg.Transport.RequestVote(ctx, m.to, m.rv)
			if err != nil {
				return
			}
			ev = func(c *core) { c.handleRequestVoteReply(m.to, m.rv, reply) }
		case m.ae != nil:
			reply, err := n.cfg.Transport.AppendEntries(ctx, m.to, m.ae)
			if err != nil {
				return
			}
			ev = func(c *core) { c.handleAppendEntriesReply(m.to, m.ae, reply) }
		case m.is != nil:
			reply, err := n.cfg.Transport.InstallSnapshot(ctx, m.to, m.is)
			if err != nil {
				return
			}
			ev = func(c *core) { c.handleInstallSnapshotReply(m.to, m.is, reply) }
		default:
			return
		}
		select {
		case n.events <- ev:
		case <-n.done:
		}
	}()
}
