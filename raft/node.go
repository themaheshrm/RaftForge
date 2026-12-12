package raft

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ErrStopped is returned by calls on a node that has stopped.
var ErrStopped = errors.New("raft: node stopped")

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

	events  chan func(*core)
	stopCh  chan struct{} // closed to ask the loop to exit
	stopped sync.Once
	done    chan struct{} // closed when the loop has exited
	err     error         // fatal error; written by the loop before done closes

	ctx    context.Context // cancelled on Stop; parent of every outbound RPC
	cancel context.CancelFunc
	sends  sync.WaitGroup // outbound RPC goroutines

	applyCh    chan ApplyMsg
	closeApply sync.Once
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
	st, err := cfg.Storage.Load()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:     cfg,
		events:  make(chan func(*core)),
		stopCh:  make(chan struct{}),
		done:    make(chan struct{}),
		ctx:     ctx,
		cancel:  cancel,
		applyCh: make(chan ApplyMsg, cfg.ApplyBuffer),
	}
	c := newCore(&n.cfg, st, cfg.Clock.Now())
	go n.run(c)
	return n, nil
}

// ID returns the node's ID.
func (n *Node) ID() NodeID { return n.cfg.ID }

// ApplyCh delivers committed entries (see ApplyMsg for the contract).
// Phase 1 commits nothing; the channel is closed after Stop.
func (n *Node) ApplyCh() <-chan ApplyMsg { return n.applyCh }

// Done is closed when the node has stopped, by Stop or a fatal error.
func (n *Node) Done() <-chan struct{} { return n.done }

// Stop shuts the node down and waits for all of its goroutines. It returns
// the fatal error that stopped the node earlier, if any. Idempotent.
func (n *Node) Stop() error {
	n.stopped.Do(func() { close(n.stopCh) })
	<-n.done
	n.cancel()
	n.sends.Wait()
	n.closeApply.Do(func() { close(n.applyCh) })
	return n.err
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
	var r *AppendEntriesReply
	if err := n.do(ctx, func(c *core) { r = c.handleAppendEntries(args) }); err != nil {
		return nil, err
	}
	return r, nil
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
		close(finished)
	}
	select {
	case n.events <- ev:
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return ErrStopped
	}
	select {
	case <-finished:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done: // fatal error while running f
		return ErrStopped
	}
}

// run is the event loop: the only goroutine that touches c.
func (n *Node) run(c *core) {
	defer close(n.done)
	defer func() {
		if r := recover(); r != nil {
			f, ok := r.(fatalError)
			if !ok {
				panic(r) // a bug, e.g. a broken safety invariant: crash loudly
			}
			n.err = f
			n.stopped.Do(func() { close(n.stopCh) })
		}
	}()

	clock := n.cfg.Clock
	timer := clock.NewTimer(n.until(c))
	defer timer.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case ev := <-n.events:
			c.now = clock.Now()
			ev(c)
		case <-timer.C():
			c.now = clock.Now()
			c.tick()
		}
		// Only now — after the handler returned and everything it changed
		// is durable — do messages leave the node.
		for _, m := range c.takeOutbox() {
			n.send(m)
		}
		timer.Reset(n.until(c))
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
		default:
			return
		}
		select {
		case n.events <- ev:
		case <-n.done:
		}
	}()
}
