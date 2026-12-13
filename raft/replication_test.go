package raft_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/themaheshrm/RaftForge/raft"
)

// Replication integration tests: real nodes, real clock, in-memory network.
// The cluster's ApplyCh consumers check State Machine Safety on every
// delivered entry (see cluster.consume).

func TestBasicAgreement(t *testing.T) {
	t.Parallel()
	forSizes(t, []bool{true}, func(t *testing.T, n int, pv bool) {
		c := newCluster(t, n, pv, uint64(100+n))
		var last uint64
		for i := range 10 {
			idx := c.one(fmt.Sprintf("c%d", i), n, 3*time.Second)
			if idx <= last {
				t.Fatalf("command %d got index %d after %d", i, idx, last)
			}
			last = idx
		}
		want := make([]string, 10)
		for i := range want {
			want[i] = fmt.Sprintf("c%d", i)
		}
		if got := c.waitConverged(2 * time.Second); !slices.Equal(got, want) {
			t.Fatalf("applied %v, want %v", got, want)
		}
	})
}

func TestFollowerDisconnectedThenCatchesUp(t *testing.T) {
	t.Parallel()
	forSizes(t, []bool{true}, func(t *testing.T, n int, pv bool) {
		c := newCluster(t, n, pv, uint64(110+n))
		l, _ := c.waitLeader(c.ids, time.Second)
		f := others(c.ids, l)[0]
		c.one("before", n, 3*time.Second)

		c.net.Disconnect(f)
		for i := range 10 {
			c.one(fmt.Sprintf("while-away-%d", i), n-1, 3*time.Second)
		}
		c.net.Reconnect(f)
		c.one("after", n, 3*time.Second)
		got := c.waitConverged(3 * time.Second)
		if len(got) != 12 || got[0] != "before" || got[11] != "after" {
			t.Fatalf("converged on %v", got)
		}
	})
}

func TestFollowerCrashedThenCatchesUp(t *testing.T) {
	t.Parallel()
	forSizes(t, []bool{true}, func(t *testing.T, n int, pv bool) {
		c := newCluster(t, n, pv, uint64(120+n))
		l, _ := c.waitLeader(c.ids, time.Second)
		f := others(c.ids, l)[0]
		c.one("before", n, 3*time.Second)

		c.stop(f)
		for i := range 10 {
			c.one(fmt.Sprintf("while-down-%d", i), n-1, 3*time.Second)
		}
		// Restarted from its persisted log only; it relearns commitIndex
		// from the leader and re-applies everything from index 1.
		c.start(f, 999)
		c.one("after", n, 3*time.Second)
		if got := c.waitConverged(3 * time.Second); len(got) != 12 {
			t.Fatalf("converged on %v", got)
		}
	})
}

// A leader is cut off, accepts entries it can never commit, and crashes.
// The majority elects a new leader and commits different entries at those
// indexes. When the old leader returns, its uncommitted entries are
// truncated and replaced (Fig2/AppendEntries.3), never applied.
func TestLeaderUncommittedEntriesOverwritten(t *testing.T) {
	t.Parallel()
	forSizes(t, []bool{true}, func(t *testing.T, n int, pv bool) {
		c := newCluster(t, n, pv, uint64(130+n))
		old, _ := c.waitLeader(c.ids, time.Second)
		c.one("committed", n, 3*time.Second)

		c.net.Disconnect(old)
		oldNode := c.node(old)
		var lostIdx []uint64
		for i := range 3 {
			idx, _, err := oldNode.Propose(t.Context(), []byte(fmt.Sprintf("lost-%d", i)))
			if err != nil {
				t.Fatalf("isolated leader refused a proposal: %v", err)
			}
			lostIdx = append(lostIdx, idx)
		}
		if s, _ := c.status(old); s.CommitIndex >= lostIdx[0] {
			t.Fatalf("isolated leader committed index %d", s.CommitIndex)
		}
		c.stop(old) // crash it with the uncommitted entries on "disk"

		rest := others(c.ids, old)
		c.waitLeader(rest, 2*time.Second)
		for i := range 5 {
			c.one(fmt.Sprintf("new-%d", i), n-1, 3*time.Second)
		}
		c.net.Reconnect(old)
		c.start(old, 777)
		c.one("final", n, 3*time.Second)

		got := c.waitConverged(3 * time.Second)
		want := []string{"committed", "new-0", "new-1", "new-2", "new-3", "new-4", "final"}
		if !slices.Equal(got, want) {
			t.Fatalf("converged on %v, want %v", got, want)
		}
		st, err := c.stores[old].Load()
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range st.Entries {
			if slices.Contains(lostIdx, e.Index) && strings.HasPrefix(string(e.Data), "lost") {
				t.Fatalf("old leader's log still holds uncommitted %q at %d", e.Data, e.Index)
			}
		}
	})
}

// 10% loss on each leg, 0–20ms delays and occasional 30ms reordering.
func TestUnreliableNetworkConverges(t *testing.T) {
	t.Parallel()
	forSizes(t, []bool{true}, func(t *testing.T, n int, pv bool) {
		c := newCluster(t, n, pv, uint64(140+n))
		c.net.SetDropRate(0.1)
		c.net.SetDelay(0, 20*time.Millisecond)
		c.net.SetReorder(0.05, 30*time.Millisecond)

		want := make([]string, 20)
		for i := range want {
			want[i] = fmt.Sprintf("u%d", i)
			c.one(want[i], n, 10*time.Second)
		}
		c.net.SetDropRate(0)
		got := c.waitConverged(5 * time.Second)
		// Retries can commit a command twice (no client sessions until
		// Phase 5), so require each command at least once, in order.
		next := 0
		for _, cmd := range got {
			if next < len(want) && cmd == want[next] {
				next++
			}
		}
		if next != len(want) {
			t.Fatalf("converged log %v does not contain %v in order", got, want)
		}
	})
}

func TestProposeOnFollowerFails(t *testing.T) {
	t.Parallel()
	c := newCluster(t, 3, true, 150)
	l, _ := c.waitLeader(c.ids, time.Second)
	f := others(c.ids, l)[0]
	if _, _, err := c.node(f).Propose(t.Context(), []byte("x")); !errors.Is(err, raft.ErrNotLeader) {
		t.Fatalf("Propose on follower: %v, want ErrNotLeader", err)
	}
}
