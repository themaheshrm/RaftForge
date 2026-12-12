package raft

import "time"

// Clock is the only source of time in raft/. Production uses RealClock;
// tests use FakeClock so timeouts fire exactly when the test says.
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
	After(d time.Duration) <-chan time.Time
}

// Timer mirrors *time.Timer with Go 1.23+ semantics: after Stop or Reset
// returns, no stale value from before the call is received from C.
type Timer interface {
	C() <-chan time.Time
	// Stop prevents the timer from firing. It returns true if the call
	// stopped the timer, false if it had already fired or been stopped.
	Stop() bool
	// Reset changes the timer to fire after d. It returns true if the timer
	// had been active.
	Reset(d time.Duration) bool
}

// Rand is the only source of randomness in raft/. *math/rand/v2.Rand
// satisfies it. It is used only from the event loop, so implementations
// need not be safe for concurrent use.
type Rand interface {
	// Int64N returns a uniform value in [0, n). It panics if n <= 0.
	Int64N(n int64) int64
}

// RealClock returns a Clock backed by package time.
// This file is the one place in raft/ where package time's clock functions
// are allowed (enforced by forbidigo in .golangci.yml).
func RealClock() Clock { return realClock{} }

type realClock struct{}

func (realClock) Now() time.Time                         { return time.Now() }
func (realClock) After(d time.Duration) <-chan time.Time { return time.After(d) }
func (realClock) NewTimer(d time.Duration) Timer         { return realTimer{time.NewTimer(d)} }

type realTimer struct{ t *time.Timer }

func (r realTimer) C() <-chan time.Time        { return r.t.C }
func (r realTimer) Stop() bool                 { return r.t.Stop() }
func (r realTimer) Reset(d time.Duration) bool { return r.t.Reset(d) }
