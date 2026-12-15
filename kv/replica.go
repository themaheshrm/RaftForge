package kv

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/themaheshrm/RaftForge/raft"
)

// Errors from Replica.Do.
var (
	// ErrRetry: the command was proposed but a different entry was
	// committed at its index (leadership changed). It was not applied
	// through this proposal; retrying with the same (ClientID, Seq) is safe.
	ErrRetry = errors.New("kv: leadership changed; retry")
	// ErrStopped: the replica (or its Raft node) stopped. Outcome unknown.
	ErrStopped = errors.New("kv: replica stopped")
)

// Raft is the part of *raft.Node a Replica uses.
type Raft interface {
	Propose(ctx context.Context, cmd []byte) (index, term uint64, err error)
	ReadIndex(ctx context.Context) (uint64, error)
	ApplyCh() <-chan raft.ApplyMsg
	Snapshot(ctx context.Context, index uint64, data []byte) error
}

// ReplicaConfig configures a Replica.
type ReplicaConfig struct {
	// MaxSessions bounds the client session table (0 = DefaultMaxSessions).
	MaxSessions int
	// SnapshotBytes: once the log entries applied since the last snapshot
	// exceed this many bytes, the replica snapshots its state (map and
	// sessions) and Raft discards the log up to that point. 0 disables.
	SnapshotBytes uint64
}

// logEntryOverhead approximates the fixed cost of one log entry beyond its
// command bytes (raft's entryOverhead), so small commands still add up.
const logEntryOverhead = 40

// Replica runs a StateMachine on one Raft node: it applies every committed
// command in log order and hands each result to the caller that proposed
// it, if that caller is on this replica and still waiting.
type Replica struct {
	node  Raft
	nonce uint64 // random base; proposals use nonce+counter

	mu       sync.Mutex
	sm       *StateMachine
	next     uint64             // proposal counter
	waiting  map[uint64]*waiter // by nonce
	placed   map[*waiter]struct{}
	applied  uint64        // highest index applied
	advanced chan struct{} // closed (and replaced) whenever applied grows
	stopped  bool
	done     chan struct{}

	snapBytes uint64 // ReplicaConfig.SnapshotBytes
	sinceSnap uint64 // log bytes applied since the last snapshot
	snapshots uint64 // snapshots taken (for tests and metrics)
}

type waiter struct {
	ch       chan outcome // buffered: the applier never blocks on it
	nonce    uint64
	index    uint64 // where Propose put it (0 until known)
	finished bool
}

type outcome struct {
	res Result
	err error
}

// NewReplica starts applying node's committed entries to a new state
// machine. It stops when node's apply channel closes.
func NewReplica(node Raft, cfg ReplicaConfig) *Replica {
	var seed [8]byte
	_, _ = rand.Read(seed[:]) // crypto/rand.Read never fails
	r := &Replica{
		node: node, nonce: binary.LittleEndian.Uint64(seed[:]),
		sm: NewStateMachine(cfg.MaxSessions), waiting: map[uint64]*waiter{}, placed: map[*waiter]struct{}{},
		done: make(chan struct{}), advanced: make(chan struct{}), snapBytes: cfg.SnapshotBytes,
	}
	go r.applyLoop()
	return r
}

// Done is closed when the replica has stopped applying.
func (r *Replica) Done() <-chan struct{} { return r.done }

// Do proposes c and waits for its result. Errors:
//   - raft.ErrNotLeader: not proposed (this node is not the leader);
//   - ErrRetry: proposed, but another entry won its index;
//   - ctx's error or ErrStopped: outcome unknown.
//
// For the last two, a write may still be applied later: retry with the
// same (ClientID, Seq), and the session cache makes that safe.
func (r *Replica) Do(ctx context.Context, c Command) (Result, error) {
	r.mu.Lock()
	if r.stopped {
		r.mu.Unlock()
		return Result{}, ErrStopped
	}
	r.next++
	c.Nonce = r.nonce + r.next
	w := &waiter{ch: make(chan outcome, 1), nonce: c.Nonce}
	// Registered before proposing: on a fast path the entry can be applied
	// before Propose even returns.
	r.waiting[c.Nonce] = w
	r.mu.Unlock()

	idx, _, err := r.node.Propose(ctx, c.Encode())

	r.mu.Lock()
	if err != nil {
		delete(r.waiting, c.Nonce)
		r.mu.Unlock()
		return Result{}, err
	}
	if !w.finished {
		w.index = idx
		if r.applied >= idx {
			// Index idx was applied before we got here, and it was not our
			// entry (or the nonce match would have finished w).
			r.finish(w, outcome{err: ErrRetry})
		} else {
			r.placed[w] = struct{}{}
		}
	}
	r.mu.Unlock()

	select {
	case o := <-w.ch:
		return o.res, o.err
	case <-ctx.Done():
		r.mu.Lock()
		r.finish(w, outcome{})
		r.mu.Unlock()
		return Result{}, ctx.Err()
	}
}

// finish completes w once. Caller holds r.mu.
func (r *Replica) finish(w *waiter, o outcome) {
	if w.finished {
		return
	}
	w.finished = true
	delete(r.waiting, w.nonce)
	delete(r.placed, w)
	w.ch <- o
}

func (r *Replica) applyLoop() {
	defer close(r.done)
	for m := range r.node.ApplyCh() {
		switch m.Kind {
		case raft.ApplySnapshot:
			r.mu.Lock()
			if err := r.sm.Restore(m.Snapshot); err != nil {
				r.mu.Unlock()
				panic(fmt.Sprintf("kv: restore snapshot at %d: %v", m.Index, err))
			}
			r.advance(m.Index)
			r.sinceSnap = 0
			r.mu.Unlock()
		case raft.ApplyCommand:
			c, err := DecodeCommand(m.Command)
			if err != nil {
				// A committed entry this binary cannot read: every replica
				// will fail the same way. Continuing would diverge.
				panic(fmt.Sprintf("kv: committed entry %d: %v", m.Index, err))
			}
			r.mu.Lock()
			res := r.sm.Apply(m.Index, c)
			// Each proposal is exactly one entry with a unique nonce, so a
			// nonce match means this IS the caller's entry, at whatever
			// index and term it was finally committed.
			if w := r.waiting[c.Nonce]; w != nil {
				r.finish(w, outcome{res: res})
			}
			r.advance(m.Index)
			r.sinceSnap += logEntryOverhead + uint64(len(m.Command))
			r.mu.Unlock()
			r.maybeSnapshot()
		}
	}
	r.mu.Lock()
	r.stopped = true
	for _, w := range r.waiting {
		r.finish(w, outcome{err: ErrStopped})
	}
	r.mu.Unlock()
}

// maybeSnapshot compacts the log once enough has been applied since the
// last snapshot. Runs on the apply loop, so the state serialized is exactly
// the state at r.applied: nothing else mutates the state machine. Raft
// makes the snapshot durable before discarding any log, so a crash at any
// point leaves either the old snapshot plus the full log, or the new one.
func (r *Replica) maybeSnapshot() {
	if r.snapBytes == 0 || r.sinceSnap < r.snapBytes {
		return
	}
	r.mu.Lock()
	index, data := r.applied, r.sm.Snapshot()
	r.sinceSnap = 0
	r.mu.Unlock()
	// Errors mean the node stopped; the next incarnation snapshots again.
	if err := r.node.Snapshot(context.Background(), index, data); err == nil {
		r.mu.Lock()
		r.snapshots++
		r.mu.Unlock()
	}
}

// Snapshots is the number of snapshots this replica has taken.
func (r *Replica) Snapshots() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.snapshots
}

// advance records that everything up to index is applied, failing every
// placed waiter at or below it that its own entry did not finish: a
// different entry (or a new leader's no-op, which is never delivered)
// took its place. Caller holds r.mu.
func (r *Replica) advance(index uint64) {
	r.applied = index
	close(r.advanced)
	r.advanced = make(chan struct{})
	for w := range r.placed {
		if w.index <= index {
			r.finish(w, outcome{err: ErrRetry})
		}
	}
}

// Read returns key's value linearizably without writing to the log
// (thesis §6.4): ask Raft for a read index (the leader confirms it still
// leads), wait until the state machine has applied that index, then read
// local state. raft.ErrNotLeader, raft.ErrLeadershipLost and
// raft.ErrReadTimeout mean the read was not served.
func (r *Replica) Read(ctx context.Context, key string) (Result, error) {
	idx, err := r.node.ReadIndex(ctx)
	if err != nil {
		return Result{}, err
	}
	if err := r.waitApplied(ctx, idx); err != nil {
		return Result{}, err
	}
	return r.ReadLocal(key), nil
}

// ReadLocal reads local state as it is now. On anything but a leader that
// just confirmed a read index, this can be stale; see Read.
func (r *Replica) ReadLocal(key string) Result {
	r.mu.Lock()
	defer r.mu.Unlock()
	v, ok := r.sm.Lookup(key)
	return Result{Status: StatusOK, Found: ok, Value: v}
}

func (r *Replica) waitApplied(ctx context.Context, idx uint64) error {
	for {
		r.mu.Lock()
		applied, ch, stopped := r.applied, r.advanced, r.stopped
		r.mu.Unlock()
		if applied >= idx {
			return nil
		}
		if stopped {
			return ErrStopped
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		case <-r.done:
		}
	}
}

// Stats returns the state machine's counters.
func (r *Replica) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sm.Stats()
}

// Applied returns the highest index applied.
func (r *Replica) Applied() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.applied
}

// Lookup reads a key from local state without going through the log
// (stale on followers; for tests and debugging).
func (r *Replica) Lookup(key string) ([]byte, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sm.Lookup(key)
}

// Snapshot serializes the state machine (sessions included).
func (r *Replica) Snapshot() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sm.Snapshot()
}
