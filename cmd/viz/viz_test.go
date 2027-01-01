package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/themaheshrm/RaftForge/proto/adminpb"
)

func TestDemoNeedsLoopback(t *testing.T) {
	for addr, want := range map[string]bool{
		"127.0.0.1:8080": true, "localhost:8080": true, "[::1]:8080": true,
		":8080": false, "0.0.0.0:8080": false, "192.168.1.5:8080": false,
	} {
		if got := loopback(addr); got != want {
			t.Errorf("loopback(%q) = %v, want %v", addr, got, want)
		}
	}
	if err := run([]string{"--demo", "--listen", "0.0.0.0:0"}); err == nil {
		t.Error("--demo on 0.0.0.0 was accepted")
	}
}

func TestControlsRejectOtherSites(t *testing.T) {
	a := newApp(true, nil, func() map[string]string { return nil })
	h := a.handler()
	for _, c := range []struct {
		host, origin, contentType string
		want                      int
	}{
		{"evil.example:8080", "", "application/json", http.StatusForbidden},
		{"localhost:8080", "http://evil.example", "application/json", http.StatusForbidden},
		{"localhost:8080", "", "text/plain", http.StatusUnsupportedMediaType},
		{"localhost:8080", "http://localhost:8080", "application/json", http.StatusConflict},
	} {
		r := httptest.NewRequest(http.MethodPost, "/api/control", strings.NewReader(`{"action":"nonsense"}`))
		r.Host = c.host
		r.Header.Set("Content-Type", c.contentType)
		if c.origin != "" {
			r.Header.Set("Origin", c.origin)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != c.want {
			t.Errorf("host %q origin %q type %q: %d, want %d", c.host, c.origin, c.contentType, w.Code, c.want)
		}
	}
}

func TestNoControlsWithoutDemo(t *testing.T) {
	h := newApp(false, nil, func() map[string]string { return nil }).handler()
	r := httptest.NewRequest(http.MethodPost, "/api/control", strings.NewReader(`{"action":"kill-leader"}`))
	r.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code < 400 {
		t.Errorf("control without --demo answered %d", w.Code)
	}
}

func TestSplitLeaderAndRemovable(t *testing.T) {
	var s State
	for i := 1; i <= 5; i++ {
		s.Nodes = append(s.Nodes, NodeState{ID: fmt.Sprintf("n%d", i), Up: true, Member: true})
	}
	s.Leader = "n5"
	minority, majority, err := splitLeader(s)
	if err != nil || !slices.Equal(minority, []string{"n5", "n1"}) || !slices.Equal(majority, []string{"n2", "n3", "n4"}) {
		t.Errorf("splitLeader = %v | %v, %v", minority, majority, err)
	}
	if id, _ := removable(s); id != "n4" {
		t.Errorf("removable = %s, want n4 (never the leader)", id)
	}
}

func TestWatcherEvents(t *testing.T) {
	var got []string
	log := func(_, format string, args ...any) { got = append(got, fmt.Sprintf(format, args...)) }
	w := &watcher{}
	members := func(learner bool) []*adminpb.Member {
		return []*adminpb.Member{{Id: "n1"}, {Id: "n2"}, {Id: "n3", Learner: learner}}
	}
	node := func(id, role string, term uint64) NodeState {
		return NodeState{ID: id, Up: role != "down", Role: role, Term: term}
	}
	w.observe([]NodeState{node("n1", "leader", 1), node("n2", "follower", 1)},
		map[string][]*adminpb.Member{"n1": members(true)[:2]}, log)
	w.observe([]NodeState{node("n1", "down", 1), node("n2", "leader", 2)},
		map[string][]*adminpb.Member{"n2": members(true)}, log)
	leader, term := w.observe([]NodeState{node("n1", "follower", 2), node("n2", "leader", 2)},
		map[string][]*adminpb.Member{"n2": members(false)}, log)
	want := []string{
		"term 1: N1 elected leader",
		"N1 down", "term 2: N2 elected leader", "N3 added as learner",
		"N1 up", "N3 promoted to voter",
	}
	if !slices.Equal(got, want) || leader != "n2" || term != 2 {
		t.Errorf("events %q (leader %s term %d), want %q", got, leader, term, want)
	}
}

func TestFabricBlocksBothDirections(t *testing.T) {
	f := newFabric()
	f.block([][2]string{{"n1", "n2"}})
	if f.check("n1", "n2") == nil || f.check("n2", "n1") == nil || f.check("n1", "n3") != nil {
		t.Error("block must cut exactly the named pair, both ways")
	}
	f.heal()
	if f.check("n1", "n2") != nil {
		t.Error("heal did not restore the link")
	}
}

func TestSumHeartbeats(t *testing.T) {
	n, err := sumHeartbeats(strings.NewReader(`# TYPE raft_rpc_handle_duration_seconds histogram
raft_rpc_handle_duration_seconds_count{method="AppendEntries",outcome="ok"} 7
raft_rpc_handle_duration_seconds_count{method="Heartbeat",outcome="ok"} 40
raft_rpc_handle_duration_seconds_count{method="Heartbeat",outcome="error"} 2
`))
	if err != nil || n != 42 {
		t.Errorf("sumHeartbeats = %v, %v; want 42", n, err)
	}
}
