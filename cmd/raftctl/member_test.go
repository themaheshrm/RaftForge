package main

import (
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/themaheshrm/RaftForge/daemon"
)

// Grow a running cluster over real gRPC and then remove its leader, with
// raftctl as the operator would.
func TestMemberAddPromoteRemoveLeader(t *testing.T) {
	t.Parallel()
	eps := startCluster(t)
	for i := range 100 { // data for the joiner to catch up on
		if code, _, e := ctl(t, eps, "", "put", fmt.Sprintf("k%d", i), strings.Repeat("v", 100)); code != 0 {
			t.Fatalf("put: %s", e)
		}
	}

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfg := daemon.Defaults()
	cfg.ID, cfg.Join, cfg.DataDir, cfg.GRPCListener, cfg.HTTPListen = "n4", true, t.TempDir(), l, ""
	cfg.Peers = daemon.PeerMap{"n4": l.Addr().String()}
	cfg.ElectionTimeoutMin = daemon.Duration(100 * time.Millisecond)
	cfg.ElectionTimeoutMax = daemon.Duration(200 * time.Millisecond)
	cfg.HeartbeatInterval = daemon.Duration(20 * time.Millisecond)
	d, err := daemon.Start(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.Stop() })

	member := func(args ...string) string {
		t.Helper()
		code, out, e := ctl(t, eps, "", append([]string{"member"}, args...)...)
		if code != 0 {
			t.Fatalf("member %v: exit %d: %s", args, code, e)
		}
		return out
	}
	member("add", "n4", l.Addr().String())
	if out := member("list"); !strings.Contains(out, "learner") {
		t.Fatalf("no learner listed:\n%s", out)
	}
	member("promote", "n4")
	eps = append(eps, l.Addr().String())
	if out := member("list"); strings.Contains(out, "learner") || strings.Count(out, "voter") != 4 {
		t.Fatalf("want four voters:\n%s", out)
	}

	_, out, _ := ctl(t, eps, "", "leader")
	leader, _, _ := strings.Cut(out, " ")
	member("remove", leader)
	if code, _, e := ctl(t, eps, "", "put", "after", "removal"); code != 0 {
		t.Fatalf("put after removing the leader: %s", e)
	}
	if out := member("list"); strings.Contains(out, leader+" ") || strings.Count(out, "voter") != 3 {
		t.Fatalf("want three voters without %s:\n%s", leader, out)
	}
	if code, out, e := ctl(t, eps, "", "get", "k99"); code != 0 || len(out) != 101 {
		t.Fatalf("get: exit %d, %d bytes, %s", code, len(out), e)
	}
	if code, _, _ := ctl(t, eps, "", "member", "add", "n4"); code != 2 {
		t.Error("missing address accepted")
	}
}
