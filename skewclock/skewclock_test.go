package skewclock

import (
	"testing"
	"time"
)

func TestRateChangesSpeedWithoutJumps(t *testing.T) {
	t.Parallel()
	c := New()
	c.SetRate(4)
	start := c.Now()
	time.Sleep(50 * time.Millisecond)
	if d := c.Now().Sub(start); d < 180*time.Millisecond || d > 600*time.Millisecond {
		t.Fatalf("4x clock advanced %v in ~50ms of real time", d)
	}
	before := c.Now()
	c.SetRate(0.25)
	if after := c.Now(); after.Before(before) || after.Sub(before) > 50*time.Millisecond {
		t.Fatalf("SetRate made Now jump from %v to %v", before, after)
	}
	tm := c.NewTimer(10 * time.Millisecond) // 40ms of real time at 0.25x
	t0 := time.Now()
	<-tm.C()
	if el := time.Since(t0); el < 35*time.Millisecond {
		t.Fatalf("10ms timer at rate 0.25 fired after %v", el)
	}
}
