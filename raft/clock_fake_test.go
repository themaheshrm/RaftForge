package raft

import (
	"sync"
	"testing"
	"time"
)

var epoch = time.Unix(1_000_000, 0)

func fired(t Timer) bool {
	select {
	case <-t.C():
		return true
	default:
		return false
	}
}

func TestFakeClockTimerFiresAtDeadline(t *testing.T) {
	t.Parallel()
	c := NewFakeClock(epoch)
	tm := c.NewTimer(100 * time.Millisecond)

	c.Advance(99 * time.Millisecond)
	if fired(tm) {
		t.Fatal("fired before deadline")
	}
	c.Advance(time.Millisecond)
	select {
	case at := <-tm.C():
		if want := epoch.Add(100 * time.Millisecond); !at.Equal(want) {
			t.Fatalf("fired with time %v, want %v", at, want)
		}
	default:
		t.Fatal("did not fire at deadline")
	}
	if got := c.Now(); !got.Equal(epoch.Add(100 * time.Millisecond)) {
		t.Fatalf("Now = %v", got)
	}
	if c.Pending() != 0 {
		t.Fatalf("Pending = %d after firing", c.Pending())
	}
}

func TestFakeClockStop(t *testing.T) {
	t.Parallel()
	c := NewFakeClock(epoch)
	tm := c.NewTimer(time.Second)
	if !tm.Stop() {
		t.Fatal("Stop on active timer returned false")
	}
	if tm.Stop() {
		t.Fatal("second Stop returned true")
	}
	c.Advance(2 * time.Second)
	if fired(tm) {
		t.Fatal("stopped timer fired")
	}
}

// Go 1.23 semantics: a value that fired but was not received is discarded
// by Stop/Reset, so the event loop never sees a stale election timeout.
func TestFakeClockStopAndResetDrainStaleValue(t *testing.T) {
	t.Parallel()
	c := NewFakeClock(epoch)
	tm := c.NewTimer(time.Second)
	c.Advance(time.Second) // fired, value buffered, not received
	if tm.Stop() {
		t.Fatal("Stop after firing returned true")
	}
	if fired(tm) {
		t.Fatal("stale value observed after Stop")
	}

	tm2 := c.NewTimer(time.Second)
	c.Advance(time.Second)
	if tm2.Reset(time.Second) {
		t.Fatal("Reset of fired timer returned true")
	}
	if fired(tm2) {
		t.Fatal("stale value observed after Reset")
	}
	c.Advance(time.Second)
	if !fired(tm2) {
		t.Fatal("reset timer did not fire")
	}
}

func TestFakeClockResetActive(t *testing.T) {
	t.Parallel()
	c := NewFakeClock(epoch)
	tm := c.NewTimer(time.Second)
	c.Advance(900 * time.Millisecond)
	if !tm.Reset(time.Second) { // new deadline = epoch+1.9s
		t.Fatal("Reset of active timer returned false")
	}
	c.Advance(900 * time.Millisecond)
	if fired(tm) {
		t.Fatal("fired at old deadline")
	}
	c.Advance(100 * time.Millisecond)
	if !fired(tm) {
		t.Fatal("did not fire at new deadline")
	}
}

// One big Advance fires every due timer, each stamped with its own deadline
// (not the post-Advance time), and leaves later timers pending.
func TestFakeClockAdvanceFiresAllDue(t *testing.T) {
	t.Parallel()
	c := NewFakeClock(epoch)
	chans := map[int]<-chan time.Time{}
	for _, d := range []int{3, 1, 2, 20} { // created out of order
		chans[d] = c.After(time.Duration(d) * time.Second)
	}
	c.Advance(10 * time.Second)
	for _, d := range []int{1, 2, 3} {
		select {
		case at := <-chans[d]:
			if want := epoch.Add(time.Duration(d) * time.Second); !at.Equal(want) {
				t.Errorf("timer %ds fired with %v, want %v", d, at, want)
			}
		default:
			t.Errorf("timer %ds did not fire", d)
		}
	}
	select {
	case <-chans[20]:
		t.Fatal("20s timer fired at 10s")
	default:
	}
	if c.Pending() != 1 {
		t.Fatalf("Pending = %d, want 1", c.Pending())
	}
}

func TestFakeClockZeroDurationFiresOnNextAdvance(t *testing.T) {
	t.Parallel()
	c := NewFakeClock(epoch)
	tm := c.NewTimer(0)
	if fired(tm) {
		t.Fatal("fired without Advance")
	}
	c.Advance(0)
	if !fired(tm) {
		t.Fatal("zero-duration timer did not fire on Advance(0)")
	}
}

func TestFakeClockWaitForTimers(t *testing.T) {
	t.Parallel()
	c := NewFakeClock(epoch)
	done := make(chan struct{})
	go func() {
		<-c.After(time.Second) // registers a timer, then blocks
		close(done)
	}()
	c.WaitForTimers(1) // must not race the goroutine above
	c.Advance(time.Second)
	<-done
}

func TestFakeClockConcurrentUse(t *testing.T) {
	t.Parallel()
	c := NewFakeClock(epoch)
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				tm := c.NewTimer(time.Millisecond)
				tm.Reset(2 * time.Millisecond)
				tm.Stop()
				_ = c.Now()
			}
		}()
	}
	for range 100 {
		c.Advance(time.Millisecond)
	}
	wg.Wait()
}

func TestRealClockSmoke(t *testing.T) {
	t.Parallel()
	c := RealClock()
	tm := c.NewTimer(time.Hour)
	if !tm.Stop() {
		t.Fatal("Stop on fresh real timer returned false")
	}
	<-c.After(time.Millisecond)
	if c.Now().IsZero() {
		t.Fatal("zero Now")
	}
}
