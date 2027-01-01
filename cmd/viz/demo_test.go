package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestDemoScenarios drives the controls against a cluster of real raftkv
// processes. It is slow and starts processes, so it runs only on request:
//
//	RAFTKV_VIZ_E2E=1 go test -run TestDemoScenarios -v ./cmd/viz
func TestDemoScenarios(t *testing.T) {
	if os.Getenv("RAFTKV_VIZ_E2E") == "" {
		t.Skip("set RAFTKV_VIZ_E2E=1 to run")
	}
	bin := filepath.Join(t.TempDir(), "raftkv")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	if out, err := exec.Command("go", "build", "-o", bin, "../raftkv").CombinedOutput(); err != nil {
		t.Fatalf("build raftkv: %v\n%s", err, out)
	}
	be, err := newLocal(localOptions{Binary: bin, Nodes: 5, ElectMin: time.Second, ElectMax: 2 * time.Second, Heartbeat: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	dir := be.dir
	a := newApp(true, be, be.Endpoints)
	ctx, cancel := context.WithCancel(context.Background())
	polled := make(chan struct{})
	go func() { a.run(ctx, pollEvery); close(polled) }()
	t.Cleanup(func() {
		cancel()
		<-polled
		a.shutdown()
		if err := be.Close(); err != nil {
			t.Error(err)
		}
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Errorf("data directory %s left behind", dir)
		}
		_, events, _ := a.tl.since(0)
		for _, e := range events {
			t.Log(e.Time, e.Text)
		}
	})

	wait := func(what string, ok func(State) bool) State {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for {
			if s := a.snapshot(); ok(s) {
				return s
			} else if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s: %+v", what, s)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	said := func(text string) bool {
		_, events, _ := a.tl.since(0)
		return slices.ContainsFunc(events, func(e Event) bool { return strings.Contains(e.Text, text) })
	}
	do := func(r Request) {
		t.Helper()
		if err := a.do(ctx, r); err != nil {
			t.Fatalf("%s: %v", r.Action, err)
		}
	}
	node := func(s State, id string) NodeState {
		i := slices.IndexFunc(s.Nodes, func(n NodeState) bool { return n.ID == id })
		if i < 0 {
			return NodeState{}
		}
		return s.Nodes[i]
	}

	// A PUT before the leader is killed is readable after it.
	first := wait("a leader", func(s State) bool { return s.Leader != "" })
	do(Request{Action: "put", Key: "x", Value: "5"})
	if !said("PUT x=5 committed at index") {
		t.Fatal("no PUT event with its index")
	}
	do(Request{Action: "kill-leader"})
	second := wait("a new leader", func(s State) bool { return s.Leader != "" && s.Leader != first.Leader && s.Term > first.Term })
	do(Request{Action: "get", Key: "x"})
	if !said("GET x → 5") {
		t.Fatal("the value did not survive the failover")
	}
	do(Request{Action: "restart"})
	wait("the old leader to rejoin", func(s State) bool { return node(s, first.Leader).Role == "follower" })

	// A partitioned leader cannot commit; the majority elects and carries on.
	second = wait("a settled cluster", func(s State) bool { return s.Leader != "" && s.Term >= second.Term })
	old := second.Leader
	do(Request{Action: "partition-leader"})
	time.Sleep(3 * pollEvery) // a frame taken after the cut
	stuck := node(a.snapshot(), old).Commit
	third := wait("a majority leader", func(s State) bool { return s.Leader != "" && s.Leader != old && s.Term > second.Term })
	do(Request{Action: "put", Key: "y", Value: "7"})
	wait("the probe to fail", func(State) bool { return said("NOT committed") })
	s := wait("the majority to commit", func(s State) bool { return node(s, s.Leader).Commit > stuck })
	if got := node(s, old); got.Commit > stuck || got.Role != "leader" {
		t.Fatalf("isolated leader: %+v, want a stale leader stuck at commit %d", got, stuck)
	}
	do(Request{Action: "heal"})
	wait("the old leader to step down and catch up", func(s State) bool {
		o := node(s, old)
		return o.Role == "follower" && o.Term >= third.Term && o.Commit == node(s, s.Leader).Commit
	})

	// A new node joins as a learner, catches up and is promoted.
	do(Request{Action: "add-node"})
	wait("a learner", func(s State) bool { return node(s, "n6").Learner })
	wait("the promotion", func(s State) bool {
		n := node(s, "n6")
		return n.Member && !n.Learner && n.Commit > 0
	})
	do(Request{Action: "remove-node", Node: "n6"})
	wait("the removal", func(s State) bool { return len(s.Nodes) == 5 })

	// Load moves the commit index; reset gives a fresh cluster.
	before := node(a.snapshot(), a.snapshot().Leader).Commit
	do(Request{Action: "load"})
	wait("load to commit", func(s State) bool { return node(s, s.Leader).Commit >= before+5 })
	do(Request{Action: "reset"})
	dir = be.dir
	wait("a fresh cluster", func(s State) bool { return s.Leader != "" && len(s.Nodes) == 5 && !s.Load })
}
