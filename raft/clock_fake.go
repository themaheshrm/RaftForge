package raft

import (
	"sort"
	"sync"
	"time"
)

// FakeClock is a manually advanced Clock for deterministic tests.
// Time moves only when Advance is called. It is safe for concurrent use.
type FakeClock struct {
	mu      sync.Mutex
	cond    *sync.Cond // signalled whenever the set of pending timers changes
	now     time.Time
	seq     uint64 // tie-breaker so timers with equal deadlines fire in creation order
	pending map[*fakeTimer]struct{}
}

// NewFakeClock returns a FakeClock whose current time is start.
func NewFakeClock(start time.Time) *FakeClock {
	c := &FakeClock{now: start, pending: make(map[*fakeTimer]struct{})}
	c.cond = sync.NewCond(&c.mu)
	return c
}

// Now returns the fake current time.
func (c *FakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// NewTimer returns a timer that fires once the clock has been advanced by d.
// A timer with d <= 0 fires on the next Advance (even Advance(0)).
func (c *FakeClock) NewTimer(d time.Duration) Timer {
	t := &fakeTimer{clock: c, ch: make(chan time.Time, 1)}
	c.mu.Lock()
	c.scheduleLocked(t, d)
	c.mu.Unlock()
	return t
}

// After is shorthand for NewTimer(d).C().
func (c *FakeClock) After(d time.Duration) <-chan time.Time { return c.NewTimer(d).C() }

// Advance moves time forward by d and fires, in deadline order, every timer
// whose deadline is <= the new time. Each timer's channel has a buffer of
// one, so Advance never blocks on a slow receiver.
func (c *FakeClock) Advance(d time.Duration) {
	if d < 0 {
		panic("raft: FakeClock.Advance with negative duration")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)

	var due []*fakeTimer
	for t := range c.pending {
		if !t.deadline.After(c.now) {
			due = append(due, t)
		}
	}
	sort.Slice(due, func(i, j int) bool {
		if !due[i].deadline.Equal(due[j].deadline) {
			return due[i].deadline.Before(due[j].deadline)
		}
		return due[i].seq < due[j].seq
	})
	for _, t := range due {
		delete(c.pending, t)
		select {
		case t.ch <- t.deadline:
		default: // unreachable: Stop/Reset drain the buffer before re-arming
		}
	}
	if len(due) > 0 {
		c.cond.Broadcast()
	}
}

// Pending returns the number of timers that have not yet fired or been stopped.
func (c *FakeClock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending)
}

// WaitForTimers blocks until at least n timers are pending. Tests call it
// before Advance so they don't race a goroutine that is about to create a
// timer (e.g. "wait until the RPC is sitting in its delay, then advance").
func (c *FakeClock) WaitForTimers(n int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for len(c.pending) < n {
		c.cond.Wait()
	}
}

func (c *FakeClock) scheduleLocked(t *fakeTimer, d time.Duration) {
	c.seq++
	t.seq = c.seq
	t.deadline = c.now.Add(d)
	c.pending[t] = struct{}{}
	c.cond.Broadcast()
}

type fakeTimer struct {
	clock    *FakeClock
	ch       chan time.Time
	deadline time.Time
	seq      uint64
}

func (t *fakeTimer) C() <-chan time.Time { return t.ch }

func (t *fakeTimer) Stop() bool {
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	_, active := c.pending[t]
	delete(c.pending, t)
	t.drain()
	if active {
		c.cond.Broadcast()
	}
	return active
}

func (t *fakeTimer) Reset(d time.Duration) bool {
	c := t.clock
	c.mu.Lock()
	defer c.mu.Unlock()
	_, active := c.pending[t]
	t.drain()
	c.scheduleLocked(t, d)
	return active
}

// drain discards an already-fired value so it is never observed after
// Stop/Reset (Go 1.23 timer semantics).
func (t *fakeTimer) drain() {
	select {
	case <-t.ch:
	default:
	}
}
