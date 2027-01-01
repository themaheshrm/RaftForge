package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/themaheshrm/RaftForge/daemon"
	"github.com/themaheshrm/RaftForge/proto/adminpb"
)

// startCluster runs a 3-node cluster in-process and returns its
// endpoints as plain addresses (no IDs), the way a user would type them.
func startCluster(t *testing.T) []string {
	t.Helper()
	peers := daemon.PeerMap{}
	lis := map[string]net.Listener{}
	for i := range 3 {
		id := fmt.Sprintf("n%d", i+1)
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		peers[id], lis[id] = l.Addr().String(), l
	}
	var addrs []string
	for id := range peers {
		cfg := daemon.Defaults()
		cfg.ID, cfg.Peers, cfg.DataDir, cfg.GRPCListener, cfg.HTTPListen = id, peers, t.TempDir(), lis[id], ""
		cfg.ElectionTimeoutMin = daemon.Duration(100 * time.Millisecond)
		cfg.ElectionTimeoutMax = daemon.Duration(200 * time.Millisecond)
		cfg.HeartbeatInterval = daemon.Duration(20 * time.Millisecond)
		d, err := daemon.Start(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = d.Stop() })
		addrs = append(addrs, peers[id])
	}
	return addrs
}

func ctl(t *testing.T, endpoints []string, stdin string, args ...string) (code int, stdout, stderr string) {
	t.Helper()
	var out, errb bytes.Buffer
	full := append([]string{"--endpoints", strings.Join(endpoints, ","), "--timeout", "10s"}, args...)
	code = run(context.Background(), full, func(string) string { return "" }, strings.NewReader(stdin), &out, &errb)
	return code, out.String(), errb.String()
}

func TestPutGetDelStatusLeader(t *testing.T) {
	t.Parallel()
	eps := startCluster(t)

	if code, _, e := ctl(t, eps, "", "put", "greeting", "hello"); code != 0 {
		t.Fatalf("put: exit %d: %s", code, e)
	}
	if code, out, e := ctl(t, eps, "", "get", "greeting"); code != 0 || out != "hello\n" {
		t.Fatalf("get: exit %d, out %q, err %s", code, out, e)
	}
	if code, _, e := ctl(t, eps, "multi\nline", "put", "doc", "-"); code != 0 {
		t.Fatalf("put from stdin: exit %d: %s", code, e)
	}
	if _, out, _ := ctl(t, eps, "", "get", "doc"); out != "multi\nline\n" {
		t.Fatalf("get doc = %q", out)
	}
	if code, _, e := ctl(t, eps, "", "del", "greeting"); code != 0 {
		t.Fatalf("del: exit %d: %s", code, e)
	}
	if code, _, e := ctl(t, eps, "", "get", "greeting"); code != 1 || !strings.Contains(e, "not found") {
		t.Fatalf("get after del: exit %d, stderr %q", code, e)
	}

	// status: one row per endpoint, exactly one leader, and every node
	// has applied the writes above.
	code, out, e := ctl(t, eps, "", "status")
	if code != 0 {
		t.Fatalf("status: exit %d: %s", code, e)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 4 || !strings.HasPrefix(lines[0], "ENDPOINT") || strings.Count(out, " leader ") != 1 {
		t.Fatalf("status output:\n%s", out)
	}

	code, out, e = ctl(t, eps, "", "--json", "status")
	if code != 0 {
		t.Fatalf("status --json: exit %d: %s", code, e)
	}
	var rows []struct {
		Endpoint string
		Status   map[string]any
	}
	if err := json.Unmarshal([]byte(out), &rows); err != nil || len(rows) != 3 {
		t.Fatalf("status --json: %v\n%s", err, out)
	}
	if r := rows[0].Status["role"]; r == nil || !strings.HasPrefix(r.(string), "ROLE_") {
		t.Fatalf("status --json role = %v", r)
	}

	code, out, e = ctl(t, eps, "", "leader")
	if code != 0 || !strings.Contains(out, ", confirmed, ") {
		t.Fatalf("leader: exit %d, out %q, err %s", code, out, e)
	}
}

func TestStatusFailsForUnreachableEndpoint(t *testing.T) {
	t.Parallel()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// Keep the port, and drop every connection. Closing the listener instead
	// would free the port for a parallel test's cluster to take.
	t.Cleanup(func() { _ = l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()
	addr := l.Addr().String()
	code, out, e := ctl(t, []string{addr}, "", "status")
	if code != 1 || !strings.Contains(out, "unreachable") || !strings.Contains(e, "1 of 1 endpoints unreachable") {
		t.Fatalf("exit %d\nstdout %s\nstderr %s", code, out, e)
	}
	if code, _, _ := ctl(t, []string{addr}, "", "leader"); code != 1 {
		t.Fatalf("leader with nothing reachable: exit %d", code)
	}
}

func TestUsageErrors(t *testing.T) {
	t.Parallel()
	for _, args := range [][]string{{}, {"frobnicate"}, {"get"}, {"put", "k"}} {
		if code, _, _ := ctl(t, []string{"x:1"}, "", args...); code != 2 {
			t.Errorf("%q: exit %d, want 2", args, code)
		}
	}
}

func TestParseEndpoints(t *testing.T) {
	t.Parallel()
	eps, err := parseEndpoints("n1=a:1, b:2 ,")
	if err != nil || len(eps) != 2 || eps[0] != (endpoint{"n1", "a:1"}) || eps[1] != (endpoint{"", "b:2"}) {
		t.Fatalf("parseEndpoints = %v, %v", eps, err)
	}
	if _, err := parseEndpoints(" , "); err == nil {
		t.Fatal("empty endpoint list accepted")
	}
}

func st(id string, role adminpb.Role, term uint64, leader string) statusResult {
	return statusResult{
		ep:   endpoint{addr: id + ":7000"},
		resp: &adminpb.StatusResponse{Id: id, Role: role, Term: term, LeaderId: leader, LeaderAddr: leader + ":cfg"},
	}
}

func TestPickLeaderPrefersNewestTerm(t *testing.T) {
	t.Parallel()
	F, L := adminpb.Role_ROLE_FOLLOWER, adminpb.Role_ROLE_LEADER
	// n1 was deposed but has not heard yet; n2 leads term 4.
	info, ok := pickLeader([]statusResult{st("n1", L, 3, "n1"), st("n2", L, 4, "n2"), st("n3", F, 4, "n2")})
	if !ok || info.ID != "n2" || info.Term != 4 || !info.Confirmed || info.Agree != 2 || info.Addr != "n2:7000" {
		t.Fatalf("got %+v", info)
	}
	// The leader itself is unreachable: followers' view, its configured address.
	info, ok = pickLeader([]statusResult{st("n1", F, 5, "n3"), st("n2", F, 5, "n3"), {ep: endpoint{addr: "n3:7000"}, err: fmt.Errorf("down")}})
	if !ok || info.ID != "n3" || info.Confirmed || info.Agree != 2 || info.Responses != 2 || info.Addr != "n3:cfg" {
		t.Fatalf("got %+v", info)
	}
	// Mid-election: nobody knows a leader.
	if info, ok := pickLeader([]statusResult{st("n1", adminpb.Role_ROLE_CANDIDATE, 6, ""), st("n2", F, 6, "")}); ok {
		t.Fatalf("reported a leader mid-election: %+v", info)
	}
}
