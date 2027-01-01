package metrics

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/themaheshrm/RaftForge/proto/kvpb"
	"github.com/themaheshrm/RaftForge/raft"
)

func TestOutcome(t *testing.T) {
	t.Parallel()
	cases := []struct {
		err  error
		want string
	}{
		{nil, "ok"},
		{context.DeadlineExceeded, "timeout"},
		{fmt.Errorf("wrapped: %w", context.Canceled), "canceled"},
		{status.Error(codes.DeadlineExceeded, "x"), "timeout"},
		{status.Error(codes.Unavailable, "x"), "unavailable"},
		{status.Error(codes.Internal, "x"), "error"},
		{errors.New("plain"), "error"},
	}
	for _, c := range cases {
		if got := Outcome(c.err); got != c.want {
			t.Errorf("Outcome(%v) = %q, want %q", c.err, got, c.want)
		}
	}
}

func TestInterceptorLabelsByKVStatusAndSkipsRaft(t *testing.T) {
	t.Parallel()
	m := New()
	icpt := m.UnaryServerInterceptor()
	call := func(method string, resp any, err error) {
		_, _ = icpt(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: method},
			func(context.Context, any) (any, error) { return resp, err })
	}
	hdr := func(s kvpb.Status) *kvpb.ResponseHeader { return &kvpb.ResponseHeader{Status: s} }
	call("/raftkv.kv.v1.KV/Put", &kvpb.PutResponse{Header: hdr(kvpb.Status_STATUS_OK)}, nil)
	call("/raftkv.kv.v1.KV/Put", &kvpb.PutResponse{Header: hdr(kvpb.Status_STATUS_NOT_LEADER)}, nil)
	call("/raftkv.kv.v1.KV/Get", nil, status.Error(codes.DeadlineExceeded, "late"))
	call("/raftkv.admin.v1.Admin/Status", &struct{}{}, nil)
	call("/raftkv.raft.v1.Raft/AppendEntries", &struct{}{}, nil) // has its own histogram

	want := map[string]bool{
		`method="Put",status="ok"`:                false,
		`method="Put",status="not_leader"`:        false,
		`method="Get",status="deadline_exceeded"`: false,
		`method="Status",status="ok"`:             false,
	}
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	var series []string
	for _, mf := range mfs {
		if mf.GetName() != "raftkv_request_duration_seconds" {
			continue
		}
		for _, mt := range mf.GetMetric() {
			var labels []string
			for _, l := range mt.GetLabel() {
				labels = append(labels, fmt.Sprintf("%s=%q", l.GetName(), l.GetValue()))
			}
			series = append(series, strings.Join(labels, ","))
		}
	}
	for _, sr := range series {
		if strings.Contains(sr, "AppendEntries") {
			t.Errorf("Raft RPC recorded as a client request: %s", sr)
		}
		if _, ok := want[sr]; ok {
			want[sr] = true
		}
	}
	for k, seen := range want {
		if !seen {
			t.Errorf("no series with %s", k)
		}
	}
	if len(series) != len(want) {
		t.Errorf("series %q, want %d", series, len(want))
	}
}

type fakeNode struct {
	st  raft.Status
	err error
}

func (f fakeNode) Status() (raft.Status, error) { return f.st, f.err }

func TestCollectorLagsAndLeaderOnlySeries(t *testing.T) {
	t.Parallel()
	m := New()
	m.Watch(Source{
		Node: fakeNode{st: raft.Status{
			Role: raft.Leader, Term: 7, Leader: "a", LastIndex: 100, CommitIndex: 90,
			Match: map[raft.NodeID]uint64{"b": 100, "c": 60}, ElectionsStarted: 3, ElectionsWon: 2,
		}},
		Applied: func() uint64 { return 95 }, // read after Status: may pass commit
	})
	for name, want := range map[string]float64{
		"raft_term": 7, "raft_is_leader": 1, "raft_commit_lag_entries": 10,
		"raft_apply_lag_entries":       0, // clamped, not 2^64-5
		"raft_elections_started_total": 3, "raft_elections_won_total": 2,
	} {
		if got := gatherOne(t, m, name, ""); got != want {
			t.Errorf("%s = %v, want %v", name, got, want)
		}
	}
	if got := gatherOne(t, m, "raft_follower_lag_entries", "c"); got != 40 {
		t.Errorf("follower lag of c = %v, want 40", got)
	}

	down := New()
	down.Watch(Source{Node: fakeNode{err: raft.ErrStopped}})
	if got := gatherOne(t, down, "raft_node_up", ""); got != 0 {
		t.Errorf("raft_node_up = %v for a stopped node", got)
	}
}

// gatherOne returns the value of metric name (with label peer=peer, if
// peer is set) from m's registry.
func gatherOne(t *testing.T, m *Metrics, name, peer string) float64 {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, mt := range mf.GetMetric() {
			if peer != "" {
				match := false
				for _, l := range mt.GetLabel() {
					match = match || (l.GetName() == "peer" && l.GetValue() == peer)
				}
				if !match {
					continue
				}
			}
			if g := mt.GetGauge(); g != nil {
				return g.GetValue()
			}
			return mt.GetCounter().GetValue()
		}
	}
	t.Fatalf("metric %s not found", name)
	return 0
}
