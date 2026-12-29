package daemon_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/themaheshrm/RaftForge/client"
	"github.com/themaheshrm/RaftForge/daemon"
	"github.com/themaheshrm/RaftForge/proto/adminpb"
	"github.com/themaheshrm/RaftForge/raft"
)

// A real cluster: every node is a full daemon (WAL on disk, gRPC Raft
// transport over loopback TCP, KV and Admin APIs, metrics) in this process.

type testCluster struct {
	t     *testing.T
	ids   []string
	peers daemon.PeerMap
	dirs  map[string]string
	nodes map[string]*daemon.Daemon
}

func newTestCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	c := &testCluster{t: t, peers: daemon.PeerMap{}, dirs: map[string]string{}, nodes: map[string]*daemon.Daemon{}}
	lis := map[string]net.Listener{}
	for i := range n {
		id := fmt.Sprintf("n%d", i+1)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.ids = append(c.ids, id)
		c.peers[id] = l.Addr().String()
		c.dirs[id] = t.TempDir()
		lis[id] = l
	}
	for _, id := range c.ids {
		c.start(id, lis[id])
	}
	t.Cleanup(func() {
		for _, id := range c.ids {
			c.stop(id)
		}
	})
	return c
}

func (c *testCluster) config(id string, lis net.Listener) daemon.Config {
	cfg := daemon.Defaults()
	cfg.ID, cfg.Peers, cfg.DataDir = id, c.peers, c.dirs[id]
	cfg.ElectionTimeoutMin = daemon.Duration(100 * time.Millisecond)
	cfg.ElectionTimeoutMax = daemon.Duration(200 * time.Millisecond)
	cfg.HeartbeatInterval = daemon.Duration(20 * time.Millisecond)
	cfg.ProposeTimeout = daemon.Duration(time.Second)
	cfg.SnapshotBytes = 4 << 10 // compact often, so InstallSnapshot runs over gRPC too
	cfg.SnapshotChunkSize = 1 << 10
	cfg.GRPCListener = lis
	hl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		c.t.Fatal(err)
	}
	cfg.HTTPListener = hl
	return cfg
}

func (c *testCluster) start(id string, lis net.Listener) {
	c.t.Helper()
	if lis == nil {
		var err error
		// Restart on the same address, as a real node would.
		if lis, err = listenRetry(c.peers[id]); err != nil {
			c.t.Fatal(err)
		}
	}
	d, err := daemon.Start(c.config(id, lis), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[id] = d
}

func listenRetry(addr string) (net.Listener, error) {
	var err error
	for range 50 {
		var l net.Listener
		if l, err = net.Listen("tcp", addr); err == nil {
			return l, nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return nil, err
}

func (c *testCluster) stop(id string) {
	if d := c.nodes[id]; d != nil {
		if err := d.Stop(); err != nil {
			c.t.Errorf("stop %s: %v", id, err)
		}
		c.nodes[id] = nil
	}
}

func (c *testCluster) leader() string {
	c.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, id := range c.ids {
			if d := c.nodes[id]; d != nil {
				if s, err := d.Server().Node().Status(); err == nil && s.Role == raft.Leader {
					return id
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatal("no leader within 10s")
	return ""
}

func (c *testCluster) client(ctx context.Context) *client.Client {
	c.t.Helper()
	cl, err := client.New(ctx, client.Config{Servers: c.peers, AttemptTimeout: 500 * time.Millisecond})
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { _ = cl.Close() })
	return cl
}

func TestClusterOverGRPCSurvivesLeaderCrashAndRestart(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	cl := c.client(ctx)

	const n = 200
	put := func(from, to int) {
		t.Helper()
		for i := from; i < to; i++ {
			if err := cl.Put(ctx, fmt.Sprintf("k%03d", i), fmt.Appendf(nil, "v%d", i)); err != nil {
				t.Fatalf("put %d: %v", i, err)
			}
		}
	}
	put(0, n/2)

	// Crash the leader; the other two elect a new one and keep going.
	old := c.leader()
	c.stop(old)
	put(n/2, n)
	if nl := c.leader(); nl == old {
		t.Fatalf("leader %s is still leader after being stopped", old)
	}

	for i := range n {
		v, found, err := cl.Get(ctx, fmt.Sprintf("k%03d", i))
		if err != nil || !found || string(v) != fmt.Sprintf("v%d", i) {
			t.Fatalf("get k%03d = %q, %v, %v", i, v, found, err)
		}
	}

	// The old leader restarts from its WAL on the same port and catches
	// up (through a snapshot: the others compacted while it was down).
	c.start(old, nil)
	lead := c.nodes[c.leader()].Server().Node()
	ls, err := lead.Status()
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, 15*time.Second, func() bool {
		return c.nodes[old].Server().Replica().Applied() >= ls.CommitIndex
	})
	for i := range n {
		v, ok := c.nodes[old].Server().Replica().Lookup(fmt.Sprintf("k%03d", i))
		if !ok || string(v) != fmt.Sprintf("v%d", i) {
			t.Fatalf("restarted %s: k%03d = %q, %v", old, i, v, ok)
		}
	}
	if ls.SnapshotIndex == 0 {
		t.Errorf("leader never snapshotted; InstallSnapshot over gRPC not exercised")
	}
}

func TestAdminStatusAndHTTPEndpoints(t *testing.T) {
	t.Parallel()
	c := newTestCluster(t, 3)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cl := c.client(ctx)
	if err := cl.Put(ctx, "a", []byte("1")); err != nil {
		t.Fatal(err)
	}
	lead := c.leader()

	// Admin.Status on the leader.
	cc, err := grpc.NewClient(c.peers[lead], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cc.Close() }()
	st, err := adminpb.NewAdminClient(cc).Status(ctx, &adminpb.StatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if st.GetId() != lead || st.GetRole() != adminpb.Role_ROLE_LEADER || st.GetLeaderId() != lead ||
		st.GetLeaderAddr() != c.peers[lead] || st.GetTerm() == 0 || st.GetCommitIndex() < 3 ||
		len(st.GetMembers()) != 3 || len(st.GetMatchIndex()) != 2 || st.GetElectionsWon() == 0 {
		t.Fatalf("leader status: %v", st)
	}

	// Metrics, health and pprof on the HTTP port.
	base := "http://" + c.nodes[lead].HTTPAddr().String()
	want := []string{
		"raft_term ", `raft_role{role="leader"} 1`, "raft_is_leader 1", "raft_commit_lag_entries ",
		"raft_apply_lag_entries ", "raft_follower_lag_entries{peer=", "raft_elections_won_total ",
		"raft_elections_started_total ", "raft_leader_changes_total ",
		`raft_rpc_duration_seconds_bucket{method="Heartbeat",outcome="ok",peer=`,
		`raftkv_request_duration_seconds_bucket{method="Put",status="ok"`,
		`raft_transport_queue_depth{lane="control",peer=`, `raft_transport_rpcs_total{lane="data",peer=`,
		"go_goroutines ", "process_",
	}
	// The first idle heartbeat may not have gone out yet: poll.
	expectMetrics(t, base, want)
	httpGet(t, base+"/healthz", http.StatusOK)
	if r := httpGet(t, base+"/readyz", http.StatusOK); !strings.Contains(r, "leader "+lead) {
		t.Errorf("/readyz = %q", r)
	}
	if r := httpGet(t, base+"/debug/pprof/", http.StatusOK); !strings.Contains(r, "goroutine") {
		t.Errorf("/debug/pprof/ = %q", r)
	}
	httpGet(t, base+"/debug/pprof/goroutine?debug=1", http.StatusOK)

	// A follower is live and ready, and follower-only metrics hold.
	for _, id := range c.ids {
		if id == lead {
			continue
		}
		fb := "http://" + c.nodes[id].HTTPAddr().String()
		expectMetrics(t, fb, []string{
			`raft_role{role="follower"} 1`, "raft_is_leader 0",
			`raft_rpc_handle_duration_seconds_bucket{method="AppendEntries",outcome="ok"`,
		})
		if strings.Contains(httpGet(t, fb+"/metrics", http.StatusOK), "raft_follower_lag_entries{") {
			t.Errorf("follower %s exports leader-only raft_follower_lag_entries", id)
		}
	}
}

// expectMetrics polls base/metrics until it contains every string in want.
func expectMetrics(t *testing.T, base string, want []string) {
	t.Helper()
	var missing []string
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		body := httpGet(t, base+"/metrics", http.StatusOK)
		missing = missing[:0]
		for _, w := range want {
			if !strings.Contains(body, w) {
				missing = append(missing, w)
			}
		}
		if len(missing) == 0 {
			return
		}
	}
	t.Errorf("%s/metrics lacks %q", base, missing)
}

func httpGet(t *testing.T, url string, want int) string {
	t.Helper()
	resp, err := http.Get(url) //nolint:noctx // test against a local server
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != want {
		t.Fatalf("GET %s: %d %s", url, resp.StatusCode, b)
	}
	return string(b)
}

func TestConfigValidateReportsEveryProblem(t *testing.T) {
	t.Parallel()
	cfg := daemon.Defaults()
	cfg.ID = "x"
	cfg.Peers = daemon.PeerMap{"a": "h:1"}
	cfg.Reads = "fast"
	cfg.HeartbeatInterval = cfg.ElectionTimeoutMin
	err := cfg.Validate()
	if err == nil {
		t.Fatal("invalid config accepted")
	}
	for _, want := range []string{`id "x" is not in peers`, "reads must be", "HeartbeatInterval"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q lacks %q", err, want)
		}
	}
}

func TestParsePeers(t *testing.T) {
	t.Parallel()
	p, err := daemon.ParsePeers(" n1=a:1, n2=b:2,")
	if err != nil || len(p) != 2 || p["n1"] != "a:1" || p["n2"] != "b:2" || p.String() != "n1=a:1,n2=b:2" {
		t.Fatalf("ParsePeers = %v, %v", p, err)
	}
	for _, bad := range []string{"n1", "n1=", "=a:1", "n1=a:1,n1=b:2"} {
		if _, err := daemon.ParsePeers(bad); err == nil {
			t.Errorf("ParsePeers(%q) accepted", bad)
		}
	}
}

func waitFor(t *testing.T, d time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("condition not reached in %v", d)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
