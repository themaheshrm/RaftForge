package inmem

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/themaheshrm/RaftForge/raft"
)

// echoHandler replies with Term = args.Term+1 and records what it saw.
type echoHandler struct {
	id    raft.NodeID
	calls atomic.Int64

	mu       sync.Mutex
	received []*raft.AppendEntriesArgs // retained on purpose, to test isolation
	order    []uint64                  // args.Term of each AppendEntries, in arrival order

	block chan struct{} // if non-nil, handlers wait on it
}

func (h *echoHandler) wait(ctx context.Context) error {
	if h.block == nil {
		return nil
	}
	select {
	case <-h.block:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (h *echoHandler) HandleRequestVote(ctx context.Context, a *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	h.calls.Add(1)
	if err := h.wait(ctx); err != nil {
		return nil, err
	}
	return &raft.RequestVoteReply{Term: a.Term + 1, VoteGranted: true}, nil
}

func (h *echoHandler) HandleAppendEntries(ctx context.Context, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	h.calls.Add(1)
	h.mu.Lock()
	h.received = append(h.received, a)
	h.order = append(h.order, a.Term)
	h.mu.Unlock()
	if err := h.wait(ctx); err != nil {
		return nil, err
	}
	return &raft.AppendEntriesReply{Term: a.Term + 1, Success: true}, nil
}

func (h *echoHandler) HandleInstallSnapshot(ctx context.Context, a *raft.InstallSnapshotArgs) (*raft.InstallSnapshotReply, error) {
	h.calls.Add(1)
	if err := h.wait(ctx); err != nil {
		return nil, err
	}
	return &raft.InstallSnapshotReply{Term: a.Term + 1}, nil
}

func cluster(t *testing.T, opts Options, ids ...raft.NodeID) (*Network, map[raft.NodeID]*echoHandler) {
	t.Helper()
	n := New(opts)
	t.Cleanup(n.Close)
	hs := make(map[raft.NodeID]*echoHandler)
	for _, id := range ids {
		hs[id] = &echoHandler{id: id}
		n.Register(id, hs[id])
	}
	return n, hs
}

func ctxTimeout(t *testing.T, d time.Duration) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	t.Cleanup(cancel)
	return ctx
}

func vote(n *Network, ctx context.Context, from, to raft.NodeID) (*raft.RequestVoteReply, error) {
	return n.Endpoint(from).RequestVote(ctx, to, &raft.RequestVoteArgs{Term: 7, CandidateID: from})
}

func TestDeliveryAllRPCs(t *testing.T) {
	t.Parallel()
	n, hs := cluster(t, Options{}, "a", "b")
	ctx := ctxTimeout(t, time.Second)
	ep := n.Endpoint("a")

	rv, err := ep.RequestVote(ctx, "b", &raft.RequestVoteArgs{Term: 1})
	if err != nil || rv.Term != 2 || !rv.VoteGranted {
		t.Fatalf("RequestVote = %+v, %v", rv, err)
	}
	ae, err := ep.AppendEntries(ctx, "b", &raft.AppendEntriesArgs{Term: 2})
	if err != nil || ae.Term != 3 || !ae.Success {
		t.Fatalf("AppendEntries = %+v, %v", ae, err)
	}
	is, err := ep.InstallSnapshot(ctx, "b", &raft.InstallSnapshotArgs{Term: 3, Data: []byte("s")})
	if err != nil || is.Term != 4 {
		t.Fatalf("InstallSnapshot = %+v, %v", is, err)
	}
	if got := hs["b"].calls.Load(); got != 3 {
		t.Fatalf("handler calls = %d, want 3", got)
	}
	for _, k := range []RPCKind{KindRequestVote, KindAppendEntries, KindInstallSnapshot} {
		if s := n.Stats(k); s != (Counts{Sent: 1, Delivered: 1, Replied: 1}) {
			t.Errorf("%v stats = %+v", k, s)
		}
	}
}

// Sender and receiver must never share memory, as over a real network.
func TestMessagesAreDeepCopied(t *testing.T) {
	t.Parallel()
	n, hs := cluster(t, Options{}, "a", "b")
	args := &raft.AppendEntriesArgs{Term: 1, Entries: []raft.LogEntry{{Index: 1, Term: 1, Data: []byte("orig")}}}
	if _, err := n.Endpoint("a").AppendEntries(ctxTimeout(t, time.Second), "b", args); err != nil {
		t.Fatal(err)
	}
	args.Entries[0].Data[0] = 'X' // sender reuses its buffer after the call
	args.Entries[0].Term = 42

	hs["b"].mu.Lock()
	got := hs["b"].received[0]
	hs["b"].mu.Unlock()
	if got == args {
		t.Fatal("handler received the sender's pointer")
	}
	if string(got.Entries[0].Data) != "orig" || got.Entries[0].Term != 1 {
		t.Fatalf("receiver saw sender's mutation: %+v", got.Entries[0])
	}
}

func TestPartition(t *testing.T) {
	t.Parallel()
	n, _ := cluster(t, Options{FailFast: true}, "a", "b", "c", "d")
	n.Partition([]raft.NodeID{"a", "b"}, []raft.NodeID{"c"}) // d unlisted => isolated
	ctx := ctxTimeout(t, time.Second)

	reach := func(from, to raft.NodeID) bool {
		_, err := vote(n, ctx, from, to)
		return err == nil
	}
	cases := []struct {
		from, to raft.NodeID
		want     bool
	}{
		{"a", "b", true}, {"b", "a", true},
		{"a", "c", false}, {"c", "a", false},
		{"c", "b", false},
		{"d", "a", false}, {"a", "d", false}, {"c", "d", false},
	}
	for _, c := range cases {
		if got := reach(c.from, c.to); got != c.want {
			t.Errorf("%s->%s reachable = %v, want %v", c.from, c.to, got, c.want)
		}
	}
	_, err := vote(n, ctx, "a", "c")
	if !errors.Is(err, ErrUnreachable) {
		t.Errorf("partitioned call error = %v, want ErrUnreachable", err)
	}

	n.Heal()
	for _, c := range cases {
		if !reach(c.from, c.to) {
			t.Errorf("after Heal %s->%s unreachable", c.from, c.to)
		}
	}
}

func TestPartitionRejectsDuplicateMembership(t *testing.T) {
	t.Parallel()
	n := New(Options{})
	defer func() {
		if recover() == nil {
			t.Fatal("no panic for node in two groups")
		}
	}()
	n.Partition([]raft.NodeID{"a"}, []raft.NodeID{"a", "b"})
}

// A lost message without FailFast behaves like a timeout: it blocks until
// the caller's deadline, and the error wraps both causes.
func TestLostMessageBlocksUntilDeadline(t *testing.T) {
	t.Parallel()
	n, hs := cluster(t, Options{}, "a", "b")
	n.Disconnect("b")
	start := time.Now()
	_, err := vote(n, ctxTimeout(t, 30*time.Millisecond), "a", "b")
	if !errors.Is(err, ErrUnreachable) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want ErrUnreachable wrapping DeadlineExceeded", err)
	}
	if el := time.Since(start); el < 25*time.Millisecond {
		t.Fatalf("returned after %v, should block until deadline", el)
	}
	if hs["b"].calls.Load() != 0 {
		t.Fatal("handler ran on a disconnected node")
	}

	n.Reconnect("b")
	if _, err := vote(n, ctxTimeout(t, time.Second), "a", "b"); err != nil {
		t.Fatalf("after Reconnect: %v", err)
	}
}

// Cut(a,b) is one-way. An RPC b->a still RUNS on a, but its reply (a->b)
// is lost: the canonical "outcome unknown" case.
func TestAsymmetricCut(t *testing.T) {
	t.Parallel()
	n, hs := cluster(t, Options{FailFast: true}, "a", "b")
	n.Cut("a", "b")
	ctx := ctxTimeout(t, time.Second)

	if _, err := vote(n, ctx, "a", "b"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("a->b err = %v, want ErrUnreachable", err)
	}
	if hs["b"].calls.Load() != 0 {
		t.Fatal("request crossed a cut link")
	}

	if _, err := vote(n, ctx, "b", "a"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("b->a err = %v, want lost reply", err)
	}
	if hs["a"].calls.Load() != 1 {
		t.Fatalf("handler on a ran %d times, want 1 (request leg is fine)", hs["a"].calls.Load())
	}
	if s := n.Stats(KindRequestVote); s.Delivered != 1 || s.Replied != 0 || s.Lost != 2 {
		t.Fatalf("stats = %+v", s)
	}

	n.Restore("a", "b")
	if _, err := vote(n, ctx, "a", "b"); err != nil {
		t.Fatalf("after Restore: %v", err)
	}
}

// A partition that starts while a message is in flight drops it at delivery.
func TestPartitionDuringFlight(t *testing.T) {
	t.Parallel()
	clk := raft.NewFakeClock(time.Unix(0, 0))
	n, hs := cluster(t, Options{Clock: clk, FailFast: true}, "a", "b")
	n.SetDelay(50*time.Millisecond, 50*time.Millisecond)

	errc := make(chan error, 1)
	go func() {
		_, err := vote(n, context.Background(), "a", "b")
		errc <- err
	}()
	clk.WaitForTimers(1) // request is now in flight
	n.Partition([]raft.NodeID{"a"}, []raft.NodeID{"b"})
	clk.Advance(50 * time.Millisecond)
	if err := <-errc; !errors.Is(err, ErrUnreachable) {
		t.Fatalf("err = %v, want ErrUnreachable", err)
	}
	if hs["b"].calls.Load() != 0 {
		t.Fatal("message delivered across a partition formed mid-flight")
	}
}

func TestDropRateExtremes(t *testing.T) {
	t.Parallel()
	n, hs := cluster(t, Options{FailFast: true}, "a", "b")
	ctx := ctxTimeout(t, time.Second)

	n.SetDropRate(1)
	for range 20 {
		if _, err := vote(n, ctx, "a", "b"); !errors.Is(err, ErrDropped) {
			t.Fatalf("drop=1: err = %v", err)
		}
	}
	if hs["b"].calls.Load() != 0 {
		t.Fatal("drop=1 delivered a request")
	}
	n.SetDropRate(0)
	for range 20 {
		if _, err := vote(n, ctx, "a", "b"); err != nil {
			t.Fatalf("drop=0: %v", err)
		}
	}
}

// Each leg is dropped independently, so success ≈ (1-p)^2 and some
// handlers run without their reply arriving.
func TestDropRateStatistics(t *testing.T) {
	t.Parallel()
	n, hs := cluster(t, Options{FailFast: true, Seed: 42}, "a", "b")
	n.SetDropRate(0.5)
	ctx := ctxTimeout(t, 5*time.Second)
	const calls = 2000
	ok := 0
	for range calls {
		if _, err := vote(n, ctx, "a", "b"); err == nil {
			ok++
		}
	}
	// Expected 500 successes (sd ≈ 19) and 1000 deliveries (sd ≈ 22).
	if ok < 400 || ok > 600 {
		t.Errorf("successes = %d of %d, want ≈ 500", ok, calls)
	}
	if d := hs["b"].calls.Load(); d < 900 || d > 1100 {
		t.Errorf("deliveries = %d of %d, want ≈ 1000", d, calls)
	}
	s := n.Stats(KindRequestVote)
	if s.Sent != calls || s.Replied != int64(ok) || s.Delivered != hs["b"].calls.Load() || s.Lost != calls-int64(ok) {
		t.Errorf("stats inconsistent: %+v ok=%d", s, ok)
	}
}

// Same seed + same call sequence => same drop decisions.
func TestDropsAreDeterministicPerSeed(t *testing.T) {
	t.Parallel()
	pattern := func() string {
		n, _ := cluster(t, Options{FailFast: true, Seed: 7}, "a", "b")
		n.SetDropRate(0.3)
		ctx := ctxTimeout(t, time.Second)
		var s []byte
		for range 64 {
			if _, err := vote(n, ctx, "a", "b"); err == nil {
				s = append(s, '1')
			} else {
				s = append(s, '0')
			}
		}
		return string(s)
	}
	if a, b := pattern(), pattern(); a != b {
		t.Fatalf("seeded runs differ:\n%s\n%s", a, b)
	}
}

func TestDelayUsesInjectedClock(t *testing.T) {
	t.Parallel()
	clk := raft.NewFakeClock(time.Unix(0, 0))
	n, hs := cluster(t, Options{Clock: clk}, "a", "b")
	n.SetDelay(100*time.Millisecond, 100*time.Millisecond)

	done := make(chan error, 1)
	go func() {
		_, err := vote(n, context.Background(), "a", "b")
		done <- err
	}()

	clk.WaitForTimers(1) // request leg waiting
	clk.Advance(99 * time.Millisecond)
	if hs["b"].calls.Load() != 0 {
		t.Fatal("delivered before delay elapsed")
	}
	clk.Advance(time.Millisecond)
	clk.WaitForTimers(1) // handler ran; reply leg waiting
	if hs["b"].calls.Load() != 1 {
		t.Fatal("not delivered after delay")
	}
	select {
	case err := <-done:
		t.Fatalf("reply arrived without reply-leg delay (err=%v)", err)
	default:
	}
	clk.Advance(100 * time.Millisecond)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// With reorder p=1 the first message is held back; the second (sent after
// reordering is turned off) overtakes it.
func TestReorder(t *testing.T) {
	t.Parallel()
	clk := raft.NewFakeClock(time.Unix(0, 0))
	n, hs := cluster(t, Options{Clock: clk}, "a", "b")
	ep := n.Endpoint("a")
	send := func(term uint64) chan error {
		c := make(chan error, 1)
		go func() {
			_, err := ep.AppendEntries(context.Background(), "b", &raft.AppendEntriesArgs{Term: term})
			c <- err
		}()
		return c
	}

	n.SetReorder(1, 50*time.Millisecond)
	first := send(1)
	clk.WaitForTimers(1) // first is held in flight
	n.SetReorder(0, 0)
	if err := <-send(2); err != nil { // no delay: completes immediately
		t.Fatal(err)
	}
	clk.Advance(50 * time.Millisecond)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	hs["b"].mu.Lock()
	defer hs["b"].mu.Unlock()
	if fmt.Sprint(hs["b"].order) != "[2 1]" {
		t.Fatalf("arrival order = %v, want [2 1]", hs["b"].order)
	}
}

// Random per-message delays reorder concurrent messages.
func TestRandomDelayReordersConcurrentMessages(t *testing.T) {
	t.Parallel()
	n, hs := cluster(t, Options{Seed: 3}, "a", "b")
	n.SetDelay(0, 5*time.Millisecond)
	ep := n.Endpoint("a")
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = ep.AppendEntries(context.Background(), "b", &raft.AppendEntriesArgs{Term: uint64(i)})
		}()
		time.Sleep(100 * time.Microsecond) // send in order
	}
	wg.Wait()
	hs["b"].mu.Lock()
	defer hs["b"].mu.Unlock()
	inversions := 0
	for i := 1; i < len(hs["b"].order); i++ {
		if hs["b"].order[i] < hs["b"].order[i-1] {
			inversions++
		}
	}
	if inversions == 0 {
		t.Fatalf("50 messages with 0–5ms jitter arrived in order: %v", hs["b"].order)
	}
}

// A cancelled caller returns promptly; the server-side handler keeps going.
func TestCallerCancelDoesNotWaitForHandler(t *testing.T) {
	t.Parallel()
	n, hs := cluster(t, Options{}, "a", "b")
	hs["b"].block = make(chan struct{})
	defer close(hs["b"].block)

	_, err := n.Endpoint("a").RequestVote(ctxTimeout(t, 20*time.Millisecond), "b", &raft.RequestVoteArgs{})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want DeadlineExceeded", err)
	}
	if hs["b"].calls.Load() != 1 {
		t.Fatal("handler did not run")
	}
}

// Re-registering an ID (a restarted node) routes new messages to the new handler.
func TestReRegisterAndUnregister(t *testing.T) {
	t.Parallel()
	n, hs := cluster(t, Options{FailFast: true}, "a", "b")
	ctx := ctxTimeout(t, time.Second)
	restarted := &echoHandler{id: "b"}
	n.Register("b", restarted)
	if _, err := vote(n, ctx, "a", "b"); err != nil {
		t.Fatal(err)
	}
	if hs["b"].calls.Load() != 0 || restarted.calls.Load() != 1 {
		t.Fatal("message went to the old handler")
	}
	n.Unregister("b")
	if _, err := vote(n, ctx, "a", "b"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("unregistered: err = %v", err)
	}
	if _, err := vote(n, ctx, "a", "nobody"); !errors.Is(err, ErrUnreachable) {
		t.Fatalf("unknown node: err = %v", err)
	}
}

func TestCloseUnblocksLostCalls(t *testing.T) {
	t.Parallel()
	n, _ := cluster(t, Options{}, "a", "b")
	n.Disconnect("b")
	errc := make(chan error, 1)
	go func() {
		_, err := vote(n, context.Background(), "a", "b") // would block forever
		errc <- err
	}()
	time.Sleep(5 * time.Millisecond)
	n.Close()
	n.Close() // idempotent
	select {
	case err := <-errc:
		if !errors.Is(err, ErrClosed) {
			t.Fatalf("err = %v, want ErrClosed", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close did not unblock a lost call")
	}
	if _, err := vote(n, context.Background(), "a", "b"); !errors.Is(err, ErrClosed) {
		t.Fatalf("call after Close: %v", err)
	}
}

type nilHandler struct{ echoHandler }

func (*nilHandler) HandleRequestVote(context.Context, *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return nil, nil // deliberately broken handler
}

type errHandler struct{ echoHandler }

var errApp = errors.New("node stopped")

func (*errHandler) HandleRequestVote(context.Context, *raft.RequestVoteArgs) (*raft.RequestVoteReply, error) {
	return nil, errApp
}

func TestHandlerErrors(t *testing.T) {
	t.Parallel()
	n := New(Options{})
	t.Cleanup(n.Close)
	n.Register("nil", &nilHandler{})
	n.Register("err", &errHandler{})
	ctx := ctxTimeout(t, time.Second)
	if _, err := vote(n, ctx, "a", "nil"); !errors.Is(err, ErrNilReply) {
		t.Errorf("nil reply: err = %v", err)
	}
	if _, err := vote(n, ctx, "a", "err"); !errors.Is(err, errApp) {
		t.Errorf("handler error: err = %v", err)
	}
}

// Hammer the network with concurrent RPCs while flipping every fault knob.
// The point is the race detector, not the outcome.
func TestConcurrentFaultInjection(t *testing.T) {
	t.Parallel()
	ids := []raft.NodeID{"a", "b", "c", "d", "e"}
	n, _ := cluster(t, Options{Seed: 11}, ids...)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup
	for _, from := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ep := n.Endpoint(from)
			for i := 0; ctx.Err() == nil; i++ {
				to := ids[i%len(ids)]
				rctx, rcancel := context.WithTimeout(ctx, 2*time.Millisecond)
				switch i % 3 {
				case 0:
					_, _ = ep.RequestVote(rctx, to, &raft.RequestVoteArgs{Term: uint64(i)})
				case 1:
					_, _ = ep.AppendEntries(rctx, to, &raft.AppendEntriesArgs{
						Term: uint64(i), Entries: []raft.LogEntry{{Index: 1, Data: []byte("x")}},
					})
				default:
					_, _ = ep.InstallSnapshot(rctx, to, &raft.InstallSnapshotArgs{Data: []byte("s")})
				}
				rcancel()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; ctx.Err() == nil; i++ {
			switch i % 6 {
			case 0:
				n.Partition(ids[:2], ids[2:])
			case 1:
				n.Heal()
			case 2:
				n.SetDropRate(0.2)
			case 3:
				n.SetDelay(0, time.Millisecond)
			case 4:
				n.Cut("a", "b")
				n.Disconnect("c")
			case 5:
				n.Reconnect("c")
				n.SetReorder(0.1, time.Millisecond)
				n.Register("e", &echoHandler{id: "e"})
			}
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
	if n.Stats(KindAppendEntries).Sent == 0 {
		t.Fatal("no traffic generated")
	}
}
