// Package skewclock is a raft.Clock whose rate can be changed while it
// runs: the chaos harness uses it to make one server's clock run fast or
// slow relative to the others, the failure that leader leases assume away
// (raft.Config.MaxClockDrift). raftkv exposes it with --debug-clock.
package skewclock

import (
	"sync"
	"time"

	"github.com/themaheshrm/RaftForge/raft"
)

// Clock runs at Rate() times real time. Changing the rate does not make
// Now jump: the clock continues from where it was. A timer started (or
// Reset) at rate r fires after d/r of real time; rate changes do not
// retime timers already running.
type Clock struct {
	mu       sync.Mutex
	baseReal time.Time
	baseSkew time.Time
	rate     float64
}

var _ raft.Clock = (*Clock)(nil)

// New returns a clock that starts at the real time and rate 1.
func New() *Clock {
	now := time.Now()
	return &Clock{baseReal: now, baseSkew: now, rate: 1}
}

// SetRate changes the clock's speed (1 = real time). It panics if rate <= 0.
func (c *Clock) SetRate(rate float64) {
	if rate <= 0 {
		panic("skewclock: rate must be > 0")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	c.baseSkew = c.nowLocked(now)
	c.baseReal = now
	c.rate = rate
}

// Rate returns the current rate.
func (c *Clock) Rate() float64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rate
}

// Now implements raft.Clock.
func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nowLocked(time.Now())
}

func (c *Clock) nowLocked(real time.Time) time.Time {
	return c.baseSkew.Add(time.Duration(float64(real.Sub(c.baseReal)) * c.rate))
}

func (c *Clock) real(d time.Duration) time.Duration {
	return time.Duration(float64(d) / c.Rate())
}

// After implements raft.Clock.
func (c *Clock) After(d time.Duration) <-chan time.Time { return time.After(c.real(d)) }

// NewTimer implements raft.Clock.
func (c *Clock) NewTimer(d time.Duration) raft.Timer {
	return &timer{c: c, t: time.NewTimer(c.real(d))}
}

type timer struct {
	c *Clock
	t *time.Timer
}

func (t *timer) C() <-chan time.Time        { return t.t.C }
func (t *timer) Stop() bool                 { return t.t.Stop() }
func (t *timer) Reset(d time.Duration) bool { return t.t.Reset(t.c.real(d)) }
