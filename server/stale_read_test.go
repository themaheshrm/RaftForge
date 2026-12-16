package server_test

import (
	"context"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/themaheshrm/RaftForge/client"
	"github.com/themaheshrm/RaftForge/proto/kvpb"
	"github.com/themaheshrm/RaftForge/raft"
	"github.com/themaheshrm/RaftForge/server"
)

// staleReadScenario builds the textbook stale read and returns what the
// deposed leader answers to Get(x):
//
//  1. x=1 is written and applied on all 5 servers.
//  2. The leader L is cut off from the other four (but clients can still
//     reach it, as when the partition is between server racks).
//  3. The four elect a new leader, and x=2 is written and acknowledged.
//  4. L has heard nothing to the contrary: it still believes it leads
//     (Raft has no rule that makes an isolated leader step down by
//     itself), and its state machine still says x=1.
//  5. A client asks L for x. Answering "1" is a stale read: it misses a
//     write that completed before the read began, which linearizability
//     forbids.
func staleReadScenario(t *testing.T, seed uint64, opts ...func(*kvCluster)) (*kvpb.GetResponse, error) {
	t.Helper()
	c := newKVCluster(t, 5, seed, opts...)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	cl := c.newClient(ctx)
	if err := cl.Put(ctx, "x", []byte("1")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "x=1 applied everywhere", func() bool {
		for _, id := range c.ids {
			if v, _ := c.node(id).srv.Replica().Lookup("x"); string(v) != "1" {
				return false
			}
		}
		return true
	})
	var old raft.NodeID
	var oldTerm uint64
	waitFor(t, "a leader", func() bool {
		id, ok := c.leader()
		if ok {
			s, _ := c.node(id).srv.Node().Status()
			old, oldTerm = id, s.Term
		}
		return ok
	})

	rest := slices.DeleteFunc(slices.Clone(c.ids), func(id raft.NodeID) bool { return id == old })
	c.net.Partition([]raft.NodeID{old}, rest)
	waitFor(t, "a new leader among the majority", func() bool {
		for _, id := range rest {
			if s, err := c.node(id).srv.Node().Status(); err == nil && s.Role == raft.Leader && s.Term > oldTerm {
				return true
			}
		}
		return false
	})
	cfg := c.clientConfig()
	delete(cfg.Servers, string(old))
	majority, err := client.New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = majority.Close() }()
	if err := majority.Put(ctx, "x", []byte("2")); err != nil {
		t.Fatal(err)
	}
	if s, _ := c.node(old).srv.Node().Status(); s.Role != raft.Leader {
		t.Fatalf("setup: the isolated %s is %v, want it still believing it is the leader", old, s.Role)
	}

	cc, err := grpc.NewClient("passthrough:///"+string(old), grpc.WithContextDialer(c.dial),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cc.Close() }()
	rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
	defer rcancel()
	return kvpb.NewKVClient(cc).Get(rctx, &kvpb.GetRequest{Key: "x"})
}

// TestNoStaleReadFromDeposedLeader: with ReadIndex, the deposed leader
// cannot get a majority to acknowledge a heartbeat round, so it refuses
// (RETRY) instead of answering from its stale state. Disable the leadership
// confirmation (serve reads from local state) and this test fails; see
// TestLocalReadsAreStale for exactly that.
func TestNoStaleReadFromDeposedLeader(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		opt  func(*kvCluster)
	}{
		{"ReadIndex", func(*kvCluster) {}},
		{"ReadIndex with leases", func(c *kvCluster) { c.leases = true }},
		{"reads through the log", func(c *kvCluster) { c.reads = server.ReadsThroughLog }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			resp, err := staleReadScenario(t, 7, tc.opt)
			if err != nil {
				t.Fatalf("Get from deposed leader: %v", err)
			}
			if h := resp.GetHeader(); h.GetStatus() == kvpb.Status_STATUS_OK && string(resp.GetValue()) != "2" {
				t.Fatalf("STALE READ: deposed leader answered x=%q after x=2 was acknowledged", resp.GetValue())
			}
			t.Logf("deposed leader answered %v (not served)", resp.GetHeader().GetStatus())
		})
	}
}

// TestLocalReadsAreStale proves the scenario bites: a leader that serves
// reads from local state without confirming leadership returns the stale
// x=1. This is what TestNoStaleReadFromDeposedLeader guards against.
func TestLocalReadsAreStale(t *testing.T) {
	t.Parallel()
	resp, err := staleReadScenario(t, 7, func(c *kvCluster) { c.reads = server.ReadsLocalUnsafe })
	if err != nil {
		t.Fatal(err)
	}
	if resp.GetHeader().GetStatus() != kvpb.Status_STATUS_OK || string(resp.GetValue()) != "1" {
		t.Fatalf("expected the unsafe mode to serve the stale x=1, got %v %q", resp.GetHeader(), resp.GetValue())
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
