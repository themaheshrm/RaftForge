package chaos

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

// Targeted faults replay, on a live cluster, the exact failure sequence a
// safety rule exists for. Random faults almost never line them up: each
// one needs a crash or partition inside a window of a few milliseconds
// (a vote and the winner's first AppendEntries; an old-term entry on a
// majority and the new leader's no-op). Like kill-leader they use cluster
// state (who leads, who voted for whom, how far commit got); a correct
// implementation survives them like any other fault.

// FaultVoteCrash: voters crash right after voting, so only a durable
// votedFor stops a second leader in the same term.
const FaultVoteCrash Fault = "vote-crash"

// FaultFigure8: the scenario of Figure 8 of the Raft paper, driven with
// partitions and a crash, so only the current-term commit rule stops an
// acknowledged write from being overwritten.
const FaultFigure8 Fault = "figure-8"

// waitFor polls cond every 200µs until it holds or d passes.
func waitFor(ctx context.Context, d time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		if cond() {
			return true
		}
		time.Sleep(200 * time.Microsecond)
	}
	return false
}

// others returns nodes minus the excluded ones.
func others(nodes []string, excl ...string) []string {
	return slices.DeleteFunc(slices.Clone(nodes), func(n string) bool { return slices.Contains(excl, n) })
}

// voteCrash:
//  1. kill leader L (with a few ms of latency, so votes and the winner's
//     first AppendEntries are distinguishable);
//  2. as soon as a new leader X of term T is elected, crash and restart
//     every node that voted for X, before X's first AppendEntries reaches
//     them, and isolate X;
//  3. restart L. Durable votes: the voters refuse L in term T, L wins
//     T+1 and X is deposed. Lost votes: L also wins term T;
//  4. reconnect X to everyone but L: the voters now bridge two leaders of
//     one term. Each accepts the other's entries as matching (same index,
//     same term), so both leaders commit, and apply, different writes.
func voteCrash(ctx context.Context, c Cluster, nodes []string) (func() error, string, error) {
	l, ok := c.Leader(ctx)
	if !ok {
		return nil, "", errors.New("no leader")
	}
	revert := func() error { return errors.Join(c.Heal(), c.Restore(), c.Restart(l)) }
	// Latency opens a window between X winning (its voters' replies
	// arrive) and X's first AppendEntries reaching the voters.
	if err := c.Degrade(10*time.Millisecond, 2*time.Millisecond, 0); err != nil {
		return nil, "", err
	}
	st0, _ := c.Status(ctx, l)
	lTerm0 := st0.Term
	if err := c.Kill(l); err != nil {
		return nil, "", errors.Join(err, revert())
	}
	var x string
	var xTerm, lTerm uint64
	var voters []string
	found := waitFor(ctx, 2*time.Second, func() bool {
		for _, id := range others(nodes, l) {
			st, ok := c.Status(ctx, id)
			if !ok || st.Role != "leader" || st.Term <= lTerm0 {
				continue
			}
			voters = voters[:0]
			for _, v := range others(nodes, l, id) {
				if vs, ok := c.Status(ctx, v); ok && vs.Term == st.Term && vs.VotedFor == id {
					voters = append(voters, v)
				}
			}
			if len(voters) > 0 {
				x, xTerm = id, st.Term
				return true
			}
		}
		return false
	})
	if !found {
		return nil, "", errors.Join(errors.New("no vote seen"), revert())
	}
	for _, v := range voters {
		_ = c.Kill(v)
		_ = c.Restart(v)
	}
	_ = c.Block(split([]string{x}, others(nodes, x)))
	_ = c.Restart(l)
	// Wait for L to lead (in T with lost votes, in a later term otherwise).
	waitFor(ctx, 2*time.Second, func() bool {
		st, ok := c.Status(ctx, l)
		lTerm = st.Term
		return ok && st.Role == "leader"
	})
	_ = c.Heal()
	_ = c.Block([][2]string{{x, l}})
	return revert, fmt.Sprintf("killed %s; %v voted for %s in term %d, crashed; %s leads term %d; %s cut from %s",
		l, voters, x, xTerm, l, lTerm, x, l), nil
}

// figure8 (Figure 8 of the paper, with live clients):
//  1. isolate leader L1 of term t: it keeps accepting writes it cannot
//     commit (old-term entries, from the next leader's point of view);
//  2. the others elect L2; isolate L2 at once, so its entries stay local
//     but its log ends in a newer term than anyone else's;
//  3. reconnect L1 to everyone but L2. L1 wins and replicates its old
//     entries, one per AppendEntries (in -bug commit-old-term runs), so
//     they reach a majority before its no-op does;
//  4. as soon as L1's commit index moves while its no-op is not yet
//     committed, kill L1 (with the bug, it has just committed, applied and
//     acknowledged old-term writes; without it, its commit index cannot
//     move before the no-op is on a majority);
//  5. reconnect L2: its newer last term wins it the election, and it
//     overwrites what L1 committed.
func figure8(ctx context.Context, c Cluster, nodes []string) (func() error, string, error) {
	l1, ok := c.Leader(ctx)
	if !ok {
		return nil, "", errors.New("no leader")
	}
	var l2 string
	revert := func() error {
		return errors.Join(c.Heal(), c.Restore(), c.Restart(l1))
	}
	if err := c.Degrade(3*time.Millisecond, 2*time.Millisecond, 0); err != nil {
		return nil, "", err
	}
	_ = c.Block(split([]string{l1}, others(nodes, l1)))
	st1, _ := c.Status(ctx, l1)
	sleep(ctx, 60*time.Millisecond) // L1 collects writes it cannot commit

	if !waitFor(ctx, 2*time.Second, func() bool {
		for _, id := range others(nodes, l1) {
			if st, ok := c.Status(ctx, id); ok && st.Role == "leader" && st.Term > st1.Term {
				l2 = id
				return true
			}
		}
		return false
	}) {
		return nil, "", errors.Join(errors.New("no second leader"), revert())
	}
	_ = c.Heal()
	_ = c.Block(split([]string{l2}, others(nodes, l2)))

	// When L1 is re-elected its no-op is (about) its last entry.
	var commit0, noop uint64
	if !waitFor(ctx, 2*time.Second, func() bool {
		st, ok := c.Status(ctx, l1)
		commit0, noop = st.Commit, st.Last
		return ok && st.Role == "leader" && st.Term > st1.Term
	}) {
		return nil, "", errors.Join(errors.New("old leader not re-elected"), revert())
	}
	killed := false
	waitFor(ctx, time.Second, func() bool {
		st, ok := c.Status(ctx, l1)
		switch {
		case !ok || st.Commit >= noop: // down, or the no-op committed: window closed
			return true
		case st.Commit > commit0: // committed something older than its no-op
			_ = c.Kill(l1)
			killed = true
			return true
		}
		return false
	})
	_ = c.Heal()
	detail := fmt.Sprintf("L1=%s L2=%s", l1, l2)
	if killed {
		detail += fmt.Sprintf(", killed %s: commit passed %d before its no-op at %d", l1, commit0, noop)
	} else {
		detail += ", no early commit"
	}
	return revert, detail, nil
}
