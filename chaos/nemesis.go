package chaos

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"
)

// Fault is a kind of failure the nemesis injects.
type Fault string

// Faults. Each is applied, held for a while, then reverted, one at a time.
const (
	FaultKill          Fault = "kill"           // SIGKILL a minority of nodes, restart them later
	FaultKillLeader    Fault = "kill-leader"    // SIGKILL the leader
	FaultRestart       Fault = "restart"        // kill and restart at once: crashes mid-election
	FaultPartition     Fault = "partition"      // random majority/minority split
	FaultBridge        Fault = "bridge"         // two halves that only one node connects
	FaultIsolateLeader Fault = "isolate-leader" // cut the leader off from everyone
	FaultLatency       Fault = "latency"        // delay with jitter on every Raft message
	FaultLoss          Fault = "loss"           // drop a share of Raft messages
	FaultPause         Fault = "pause"          // SIGSTOP a node (sometimes the leader), SIGCONT later
	FaultClockSkew     Fault = "clock-skew"     // one node's clock runs fast or slow
	// FaultCrashStorm, for the whole hold, changes the cluster every few
	// milliseconds: kill and restart a node (often the leader), cut a
	// random minority off, or heal, with a few ms of latency so elections
	// overlap. It packs dozens of terms, and crashes in the middle of
	// elections and of replication, into one scenario: the narrow windows
	// in which a lost vote or a premature commit does damage.
	FaultCrashStorm Fault = "crash-storm"
)

// AllFaults lists every Fault, in the order the summary prints them.
var AllFaults = []Fault{
	FaultKill, FaultKillLeader, FaultRestart, FaultPartition, FaultBridge, FaultIsolateLeader,
	FaultLatency, FaultLoss, FaultPause, FaultClockSkew, FaultCrashStorm, FaultVoteCrash, FaultFigure8,
}

// ParseFaults parses a comma-separated fault list ("" or "all": every fault).
func ParseFaults(s string) ([]Fault, error) {
	if s == "" || s == "all" {
		return AllFaults, nil
	}
	var out []Fault
	for f := range strings.SplitSeq(s, ",") {
		f = strings.TrimSpace(f)
		if !slices.Contains(AllFaults, Fault(f)) {
			return nil, fmt.Errorf("unknown fault %q (have %v)", f, AllFaults)
		}
		out = append(out, Fault(f))
	}
	return out, nil
}

// Nemesis timing.
type Nemesis struct {
	Faults []Fault
	// Quiet and Hold bound the random pause between faults and how long
	// each fault lasts.
	QuietMin, QuietMax time.Duration
	HoldMin, HoldMax   time.Duration
}

// FaultEvent is one entry of the fault log.
type FaultEvent struct {
	At     time.Duration `json:"at"` // since the scenario started
	Fault  Fault         `json:"fault"`
	Detail string        `json:"detail"`
	Err    string        `json:"error,omitempty"`
}

// runNemesis injects faults until ctx is done, then reverts the last one.
// Choices come from rnd (seeded); which node is "the leader" depends on
// the run.
func runNemesis(ctx context.Context, c Cluster, n Nemesis, rnd *rand.Rand, h *History) []FaultEvent {
	var log []FaultEvent
	note := func(f Fault, detail string, err error) {
		e := FaultEvent{At: time.Duration(h.Now()), Fault: f, Detail: detail}
		if err != nil {
			e.Err = err.Error()
		}
		log = append(log, e)
	}
	between := func(lo, hi time.Duration) time.Duration {
		if hi <= lo {
			return lo
		}
		return lo + time.Duration(rnd.Int64N(int64(hi-lo)))
	}
	nodes := c.Nodes()
	for {
		sleep(ctx, between(n.QuietMin, n.QuietMax))
		if ctx.Err() != nil {
			return log
		}
		f := n.Faults[rnd.IntN(len(n.Faults))]
		revert, detail, err := apply(ctx, c, f, nodes, rnd)
		note(f, detail, err)
		if err != nil {
			continue
		}
		sleep(ctx, between(n.HoldMin, n.HoldMax))
		if err := revert(); err != nil {
			note(f, "revert", err)
		}
	}
}

// apply injects f and returns the function that undoes it.
func apply(ctx context.Context, c Cluster, f Fault, nodes []string, rnd *rand.Rand) (func() error, string, error) {
	shuffled := slices.Clone(nodes)
	rnd.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
	minority := (len(nodes) - 1) / 2
	leader := func() (string, error) {
		lctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		if l, ok := c.Leader(lctx); ok {
			return l, nil
		}
		return "", fmt.Errorf("no leader")
	}
	nothing := func() error { return nil }

	switch f {
	case FaultKill, FaultKillLeader, FaultRestart:
		victims := shuffled[:1+rnd.IntN(minority)]
		if f == FaultKillLeader {
			l, err := leader()
			if err != nil {
				return nil, "", err
			}
			victims = []string{l}
		}
		for _, v := range victims {
			if err := c.Kill(v); err != nil {
				return nil, "", err
			}
		}
		restart := func() error {
			var errs []string
			for _, v := range victims {
				if err := c.Restart(v); err != nil {
					errs = append(errs, err.Error())
				}
			}
			if errs != nil {
				return fmt.Errorf("%s", strings.Join(errs, "; "))
			}
			return nil
		}
		if f == FaultRestart {
			return nothing, fmt.Sprint(victims), restart()
		}
		return restart, fmt.Sprint(victims), nil

	case FaultPartition:
		cut := 1 + rnd.IntN(minority)
		return heal(c), fmt.Sprintf("%v | %v", shuffled[:cut], shuffled[cut:]), c.Block(split(shuffled[:cut], shuffled[cut:]))

	case FaultBridge:
		// a b | bridge | d e: each side alone is a minority, the bridge
		// sees a majority on both sides.
		half := (len(shuffled) - 1) / 2
		bridge, left, right := shuffled[0], shuffled[1:1+half], shuffled[1+half:]
		return heal(c), fmt.Sprintf("%v <%s> %v", left, bridge, right), c.Block(split(left, right))

	case FaultIsolateLeader:
		l, err := leader()
		if err != nil {
			return nil, "", err
		}
		others := slices.DeleteFunc(slices.Clone(nodes), func(n string) bool { return n == l })
		return heal(c), l, c.Block(split([]string{l}, others))

	case FaultLatency:
		d := time.Duration(1+rnd.IntN(40)) * time.Millisecond
		j := time.Duration(rnd.IntN(int(d/time.Millisecond)+1)) * time.Millisecond
		return c.Restore, fmt.Sprintf("%v±%v", d, j), c.Degrade(d, j, 0)

	case FaultLoss:
		p := 0.05 + 0.25*rnd.Float64()
		return c.Restore, fmt.Sprintf("%.0f%%", 100*p), c.Degrade(0, 0, p)

	case FaultPause:
		v := shuffled[0]
		if rnd.IntN(2) == 0 {
			if l, err := leader(); err == nil {
				v = l
			}
		}
		return func() error { return c.Resume(v) }, v, c.Pause(v)

	case FaultCrashStorm:
		return storm(ctx, c, nodes, rand.New(rand.NewPCG(rnd.Uint64(), rnd.Uint64())))

	case FaultVoteCrash:
		return voteCrash(ctx, c, nodes)

	case FaultFigure8:
		return figure8(ctx, c, nodes)

	case FaultClockSkew:
		v := shuffled[0]
		rate := 0.5 + 1.5*rnd.Float64() // 0.5x .. 2x
		return func() error { return c.SkewClock(v, 1) }, fmt.Sprintf("%s ×%.2f", v, rate), c.SkewClock(v, rate)
	}
	return nil, "", fmt.Errorf("unknown fault %q", f)
}

func heal(c Cluster) func() error { return c.Heal }

// split lists every link between a and b.
func split(a, b []string) [][2]string {
	var out [][2]string
	for _, x := range a {
		for _, y := range b {
			out = append(out, [2]string{x, y})
		}
	}
	return out
}

// storm runs FaultCrashStorm until its revert function is called.
func storm(ctx context.Context, c Cluster, nodes []string, rnd *rand.Rand) (func() error, string, error) {
	if err := c.Degrade(4*time.Millisecond, 3*time.Millisecond, 0); err != nil {
		return nil, "", err
	}
	stop, done := make(chan struct{}), make(chan struct{})
	wait := func(lo, hi int) bool {
		t := time.NewTimer(time.Duration(lo+rnd.IntN(hi-lo)) * time.Millisecond)
		defer t.Stop()
		select {
		case <-t.C:
			return true
		case <-stop:
			return false
		}
	}
	go func() {
		defer close(done)
		for {
			switch r := rnd.IntN(10); {
			case r < 4: // crash and restart one node
				v := nodes[rnd.IntN(len(nodes))]
				if rnd.IntN(2) == 0 {
					if l, ok := c.Leader(ctx); ok {
						v = l
					}
				}
				_ = c.Kill(v)
				ok := wait(1, 40)
				_ = c.Restart(v)
				if !ok {
					return
				}
			case r < 8: // a new random partition: a minority, or the leader, cut off
				_ = c.Heal()
				shuffled := slices.Clone(nodes)
				rnd.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
				cut := 1 + rnd.IntN((len(nodes)-1)/2)
				if l, ok := c.Leader(ctx); ok && rnd.IntN(2) == 0 {
					shuffled = append([]string{l}, slices.DeleteFunc(shuffled, func(n string) bool { return n == l })...)
				}
				_ = c.Block(split(shuffled[:cut], shuffled[cut:]))
			default:
				_ = c.Heal()
			}
			if !wait(5, 60) {
				return
			}
		}
	}()
	return func() error {
		close(stop)
		<-done
		return errors.Join(c.Heal(), c.Restore())
	}, "kill/restart/partition every 5-100ms", nil
}
