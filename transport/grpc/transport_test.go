package grpctransport_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/themaheshrm/RaftForge/raft"
	grpctransport "github.com/themaheshrm/RaftForge/transport/grpc"
)

// fakeHandler is a raft.Handler whose behaviour each test scripts. By
// default it echoes the request's term and accepts.
type fakeHandler struct {
	mu        sync.Mutex
	block     chan struct{} // if non-nil, InstallSnapshot waits for it to close
	calls     map[string]int
	deadlines []time.Duration // time left on ctx when each RPC arrived
	lastAE    *raft.AppendEntriesArgs
	lastRV    *raft.RequestVoteArgs
	lastIS    *raft.InstallSnapshotArgs
	started   chan string // receives the method name as each RPC starts (buffered)
}

func newFakeHandler() *fakeHandler {
	return &fakeHandler{calls: map[string]int{}, started: make(chan string, 1024)}
}

func (h *fakeHandler) record(ctx context.Context, method string) {
	h.mu.Lock()
	h.calls[method]++
	if dl, ok := ctx.Deadline(); ok {
		h.deadlines = append(h.deadlines, time.Until(dl))
	} else {
		h.deadlines = append(h.deadlines, -1)
	}
	h.mu.Unlock()
	h.started <- method
}

func (h *fakeHandler) count(method string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls[method]
}

func (h *fakeHandler) HandleRequestVote(ctx context.Context, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	h.record(ctx, "RequestVote")
	h.mu.Lock()
	h.lastRV = a
	h.mu.Unlock()
	return &raft.RequestVoteReply{Term: a.Term, VoteGranted: true}, nil
}

func (h *fakeHandler) HandleAppendEntries(ctx context.Context, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	h.record(ctx, "AppendEntries")
	h.mu.Lock()
	h.lastAE = a
	h.mu.Unlock()
	return &raft.AppendEntriesReply{Term: a.Term, Success: true, ConflictIndex: 7, ConflictTerm: 3}, nil
}

func (h *fakeHandler) HandleInstallSnapshot(ctx context.Context, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	h.record(ctx, "InstallSnapshot")
	h.mu.Lock()
	h.lastIS = a
	block := h.block
	h.mu.Unlock()
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &raft.InstallSnapshotReply{Term: a.Term, NextOffset: a.Offset + uint64(len(a.Data)), Installed: a.Done}, nil
}

// peerServer serves h as peer "p" on a loopback port.
type peerServer struct {
	gs   *grpc.Server
	addr string
}

func servePeer(t *testing.T, h raft.Handler, addr string) *peerServer {
	t.Helper()
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	gs := grpc.NewServer(grpctransport.ServerOptions(0)...)
	grpctransport.Register(gs, h, nil)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	return &peerServer{gs: gs, addr: lis.Addr().String()}
}

func newTransport(t *testing.T, cfg grpctransport.Config) *grpctransport.Transport {
	t.Helper()
	cfg.ID = "self"
	tr, err := grpctransport.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func ctxFor(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func laneStats(tr *grpctransport.Transport, l grpctransport.Lane) grpctransport.LaneStats {
	for _, s := range tr.Stats() {
		if s.Peer == "p" && s.Lane == l {
			return s
		}
	}
	return grpctransport.LaneStats{}
}

func TestRPCsArriveIntactOverTheWire(t *testing.T) {
	t.Parallel()
	h := newFakeHandler()
	ps := servePeer(t, h, "")
	obs := &countingObserver{}
	tr := newTransport(t, grpctransport.Config{Peers: map[raft.NodeID]string{"p": ps.addr, "self": "ignored:1"}, Observer: obs})
	ctx := ctxFor(t, 5*time.Second)

	rvArgs := &raft.RequestVoteArgs{Term: 5, CandidateID: "self", LastLogIndex: 9, LastLogTerm: 4, PreVote: true}
	rvr, err := tr.RequestVote(ctx, "p", rvArgs)
	if err != nil || rvr.Term != 5 || !rvr.VoteGranted {
		t.Fatalf("RequestVote = %+v, %v", rvr, err)
	}
	aeArgs := &raft.AppendEntriesArgs{
		Term: 5, LeaderID: "self", PrevLogIndex: 9, PrevLogTerm: 4, LeaderCommit: 8,
		Entries: []raft.LogEntry{
			{Index: 10, Term: 5, Type: raft.EntryNoop},
			{Index: 11, Term: 5, Type: raft.EntryNormal, Data: []byte("x=1")},
		},
	}
	aer, err := tr.AppendEntries(ctx, "p", aeArgs)
	if err != nil || aer.Term != 5 || !aer.Success || aer.ConflictIndex != 7 || aer.ConflictTerm != 3 {
		t.Fatalf("AppendEntries = %+v, %v", aer, err)
	}
	isArgs := &raft.InstallSnapshotArgs{Term: 5, LeaderID: "self", LastIncludedIndex: 100, LastIncludedTerm: 4, Offset: 64, Data: []byte("chunk"), Done: true}
	isr, err := tr.InstallSnapshot(ctx, "p", isArgs)
	if err != nil || isr.Term != 5 || isr.NextOffset != 69 || !isr.Installed {
		t.Fatalf("InstallSnapshot = %+v, %v", isr, err)
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	if *h.lastRV != *rvArgs {
		t.Errorf("RequestVote arrived as %+v, sent %+v", h.lastRV, rvArgs)
	}
	got := h.lastAE
	if got.Term != 5 || got.LeaderID != "self" || got.PrevLogIndex != 9 || got.PrevLogTerm != 4 || got.LeaderCommit != 8 ||
		len(got.Entries) != 2 || got.Entries[0].Type != raft.EntryNoop || got.Entries[1].Index != 11 ||
		got.Entries[1].Term != 5 || string(got.Entries[1].Data) != "x=1" {
		t.Errorf("AppendEntries arrived as %+v", got)
	}
	gi := h.lastIS
	if gi.Term != 5 || gi.LeaderID != "self" || gi.LastIncludedIndex != 100 || gi.LastIncludedTerm != 4 ||
		gi.Offset != 64 || string(gi.Data) != "chunk" || !gi.Done {
		t.Errorf("InstallSnapshot arrived as %+v", gi)
	}
	if got := obs.sends.Load(); got != 3 {
		t.Errorf("observer saw %d sends, want 3", got)
	}
}

type countingObserver struct{ sends, handles atomic.Int64 }

func (o *countingObserver) ObserveSend(raft.NodeID, string, time.Duration, error) { o.sends.Add(1) }
func (o *countingObserver) ObserveHandle(string, time.Duration, error)            { o.handles.Add(1) }

func TestDeadlinePropagatesToPeer(t *testing.T) {
	t.Parallel()
	h := newFakeHandler()
	ps := servePeer(t, h, "")
	tr := newTransport(t, grpctransport.Config{Peers: map[raft.NodeID]string{"p": ps.addr}, DefaultTimeout: 3 * time.Second})

	if _, err := tr.AppendEntries(ctxFor(t, 2*time.Second), "p", &raft.AppendEntriesArgs{Term: 1}); err != nil {
		t.Fatal(err)
	}
	// No deadline from the caller: DefaultTimeout applies.
	if _, err := tr.AppendEntries(context.Background(), "p", &raft.AppendEntriesArgs{Term: 1}); err != nil {
		t.Fatal(err)
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if d := h.deadlines[0]; d <= 0 || d > 2*time.Second {
		t.Errorf("handler saw %v left of a 2s deadline", d)
	}
	if d := h.deadlines[1]; d <= 2*time.Second || d > 3*time.Second {
		t.Errorf("handler saw %v left of the 3s default deadline", d)
	}
}

// fillDataLane blocks the peer's InstallSnapshot handler and occupies all
// workers (1) and queue slots (depth) of the data lane. It returns the
// channel that unblocks the handler and the results of the queued calls.
func fillDataLane(t *testing.T, h *fakeHandler, tr *grpctransport.Transport, ctx context.Context, depth int) (chan struct{}, chan error) {
	t.Helper()
	block := make(chan struct{})
	h.mu.Lock()
	h.block = block
	h.mu.Unlock()
	results := make(chan error, depth+1)
	snap := func() {
		_, err := tr.InstallSnapshot(ctx, "p", &raft.InstallSnapshotArgs{Term: 1, Data: []byte("x")})
		results <- err
	}
	go snap()
	<-h.started // the one worker is now busy inside the handler
	for range depth {
		go snap()
	}
	waitFor(t, func() bool { return laneStats(tr, grpctransport.LaneData).Queued == depth })
	return block, results
}

func TestFullQueueRefusesImmediately(t *testing.T) {
	t.Parallel()
	h := newFakeHandler()
	ps := servePeer(t, h, "")
	const depth = 3
	tr := newTransport(t, grpctransport.Config{Peers: map[raft.NodeID]string{"p": ps.addr}, Workers: 1, QueueDepth: depth})
	ctx := ctxFor(t, 10*time.Second)
	block, results := fillDataLane(t, h, tr, ctx, depth)

	start := time.Now()
	_, err := tr.InstallSnapshot(ctx, "p", &raft.InstallSnapshotArgs{Term: 1})
	if !errors.Is(err, grpctransport.ErrBackpressure) {
		t.Fatalf("call on a full queue: err = %v, want ErrBackpressure", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("refusal took %v; it must not wait", d)
	}
	if s := laneStats(tr, grpctransport.LaneData); s.Rejected != 1 || s.InFlight != 1 || s.Queued != depth {
		t.Fatalf("stats %+v", s)
	}

	// Once the peer recovers, every queued RPC is delivered.
	close(block)
	for range depth + 1 {
		if err := <-results; err != nil {
			t.Fatalf("queued RPC failed: %v", err)
		}
	}
	if n := h.count("InstallSnapshot"); n != depth+1 {
		t.Fatalf("peer received %d snapshot chunks, want %d", n, depth+1)
	}
}

func TestControlLaneIsNotBlockedByData(t *testing.T) {
	t.Parallel()
	h := newFakeHandler()
	ps := servePeer(t, h, "")
	tr := newTransport(t, grpctransport.Config{Peers: map[raft.NodeID]string{"p": ps.addr}, Workers: 1, QueueDepth: 2})
	ctx := ctxFor(t, 10*time.Second)
	block, _ := fillDataLane(t, h, tr, ctx, 2)
	defer close(block)

	// Data lane is saturated and its peer handler stuck; votes and
	// heartbeats still go through, on their own queue and connection.
	for range 20 {
		hctx, cancel := context.WithTimeout(ctx, time.Second)
		if _, err := tr.AppendEntries(hctx, "p", &raft.AppendEntriesArgs{Term: 1}); err != nil {
			t.Fatalf("heartbeat behind a stuck snapshot transfer: %v", err)
		}
		if _, err := tr.RequestVote(hctx, "p", &raft.RequestVoteArgs{Term: 1}); err != nil {
			t.Fatalf("vote behind a stuck snapshot transfer: %v", err)
		}
		cancel()
	}
	// AppendEntries WITH entries is data traffic: refused like a chunk.
	_, err := tr.AppendEntries(ctx, "p", &raft.AppendEntriesArgs{Term: 1, Entries: []raft.LogEntry{{Index: 1, Term: 1}}})
	if !errors.Is(err, grpctransport.ErrBackpressure) {
		t.Fatalf("AppendEntries with entries on a full data lane: %v, want ErrBackpressure", err)
	}
}

func TestRPCExpiredInQueueIsNeverSent(t *testing.T) {
	t.Parallel()
	h := newFakeHandler()
	ps := servePeer(t, h, "")
	tr := newTransport(t, grpctransport.Config{Peers: map[raft.NodeID]string{"p": ps.addr}, Workers: 1, QueueDepth: 4})
	ctx := ctxFor(t, 10*time.Second)
	block, results := fillDataLane(t, h, tr, ctx, 0)

	// Queued behind the stuck RPC with a short deadline: the caller gets
	// its deadline error on time...
	short, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := tr.InstallSnapshot(short, "p", &raft.InstallSnapshotArgs{Term: 1})
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > time.Second {
		t.Fatalf("queued RPC: err = %v after %v, want DeadlineExceeded at ~50ms", err, time.Since(start))
	}
	// ...and when the worker frees up, it drops the RPC instead of sending it.
	close(block)
	if err := <-results; err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return laneStats(tr, grpctransport.LaneData).Expired == 1 })
	if n := h.count("InstallSnapshot"); n != 1 {
		t.Fatalf("peer received %d chunks; the expired one must not be sent", n)
	}
}

func TestUnreachablePeerFailsWithinDeadline(t *testing.T) {
	t.Parallel()
	// A port that was just free: nothing listens there.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()
	tr := newTransport(t, grpctransport.Config{Peers: map[raft.NodeID]string{"p": addr}})

	for range 3 {
		start := time.Now()
		if _, err := tr.RequestVote(ctxFor(t, 300*time.Millisecond), "p", &raft.RequestVoteArgs{Term: 1}); err == nil {
			t.Fatal("RPC to a closed port succeeded")
		}
		if d := time.Since(start); d > time.Second {
			t.Fatalf("failure took %v, past the 300ms deadline", d)
		}
	}
	if s := laneStats(tr, grpctransport.LaneControl); s.Failed+s.Expired != 3 || s.OK != 0 {
		t.Fatalf("stats %+v", s)
	}
}

func TestReconnectsAfterPeerRestart(t *testing.T) {
	t.Parallel()
	h := newFakeHandler()
	ps := servePeer(t, h, "")
	tr := newTransport(t, grpctransport.Config{Peers: map[raft.NodeID]string{"p": ps.addr}})
	hb := func() error {
		_, err := tr.AppendEntries(ctxFor(t, 200*time.Millisecond), "p", &raft.AppendEntriesArgs{Term: 1})
		return err
	}
	if err := hb(); err != nil {
		t.Fatal(err)
	}
	ps.gs.Stop()
	if err := hb(); err == nil {
		t.Fatal("heartbeat to a stopped peer succeeded")
	}
	// The peer comes back on the same address; the transport must find it
	// again quickly (the default gRPC backoff could take minutes).
	servePeer(t, h, ps.addr)
	start := time.Now()
	waitFor(t, func() bool { return hb() == nil })
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("took %v to reconnect", d)
	}
}

func TestUnknownPeerAndClose(t *testing.T) {
	t.Parallel()
	h := newFakeHandler()
	ps := servePeer(t, h, "")
	tr, err := grpctransport.New(grpctransport.Config{Peers: map[raft.NodeID]string{"p": ps.addr}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := ctxFor(t, 5*time.Second)
	if _, err := tr.RequestVote(ctx, "nobody", &raft.RequestVoteArgs{}); !errors.Is(err, grpctransport.ErrUnknownPeer) {
		t.Fatalf("unknown peer: %v", err)
	}
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tr.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := tr.RequestVote(ctx, "p", &raft.RequestVoteArgs{}); !errors.Is(err, grpctransport.ErrClosed) {
		t.Fatalf("after Close: %v, want ErrClosed", err)
	}
}

func TestCloseUnblocksWaitingCallers(t *testing.T) {
	t.Parallel()
	h := newFakeHandler()
	ps := servePeer(t, h, "")
	tr, err := grpctransport.New(grpctransport.Config{Peers: map[raft.NodeID]string{"p": ps.addr}, Workers: 1, QueueDepth: 2})
	if err != nil {
		t.Fatal(err)
	}
	ctx := ctxFor(t, 10*time.Second)
	block, results := fillDataLane(t, h, tr, ctx, 2)
	defer close(block)
	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		select {
		case err := <-results:
			if err == nil {
				t.Fatal("a blocked RPC succeeded after Close")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close left a caller waiting")
		}
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not reached in 5s")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestUpdatePeersAddsMovesAndRemoves(t *testing.T) {
	t.Parallel()
	h := newFakeHandler()
	a, b := servePeer(t, h, ""), servePeer(t, h, "")
	tr := newTransport(t, grpctransport.Config{ID: "self"})
	call := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := tr.RequestVote(ctx, "p", &raft.RequestVoteArgs{Term: 1})
		return err
	}
	if err := call(); !errors.Is(err, grpctransport.ErrUnknownPeer) {
		t.Fatalf("before adding: %v", err)
	}
	for _, addr := range []string{a.addr, "", b.addr} { // add, keep, move
		tr.UpdatePeers([]raft.Member{{ID: "self", Addr: "ignored:1"}, {ID: "p", Addr: addr}})
		if err := call(); err != nil {
			t.Fatalf("addr %q: %v", addr, err)
		}
	}
	tr.UpdatePeers(nil)
	if err := call(); !errors.Is(err, grpctransport.ErrUnknownPeer) {
		t.Fatalf("after removing: %v", err)
	}
}
