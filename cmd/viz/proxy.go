package main

import (
	"context"
	"fmt"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/themaheshrm/RaftForge/kv"
	"github.com/themaheshrm/RaftForge/proto/raftpb"
	grpctransport "github.com/themaheshrm/RaftForge/transport/grpc"
)

// maxWrites bounds the writes remembered for IndexOf.
const maxWrites = 1024

type link struct{ from, to string }

type writeID struct {
	client     uint64
	key, value string
}

// fabric is the network between local nodes. Every node's peer address is
// a proxy owned by this process, so a partition is a matter of refusing to
// forward: each Raft request names its sender. Clients and status polls
// use the node's own port and are never blocked, as in chaos.Docker.
type fabric struct {
	mu      sync.Mutex
	blocked map[link]bool
	lastHB  map[string]time.Time
	writes  map[writeID]uint64
}

func newFabric() *fabric {
	f := &fabric{}
	f.reset()
	return f
}

func (f *fabric) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.blocked, f.lastHB, f.writes = map[link]bool{}, map[string]time.Time{}, map[writeID]uint64{}
}

// block cuts each pair in links in both directions.
func (f *fabric) block(links [][2]string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, l := range links {
		f.blocked[link{l[0], l[1]}], f.blocked[link{l[1], l[0]}] = true, true
	}
}

func (f *fabric) heal() {
	f.mu.Lock()
	defer f.mu.Unlock()
	clear(f.blocked)
}

func (f *fabric) check(from, to string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.blocked[link{from, to}] {
		return status.Errorf(codes.Unavailable, "partitioned: %s -> %s", from, to)
	}
	return nil
}

func (f *fabric) heartbeatAges() map[string]time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]time.Duration, len(f.lastHB))
	for id, t := range f.lastHB {
		out[id] = time.Since(t)
	}
	return out
}

func (f *fabric) indexOf(client uint64, key, value string) (uint64, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	i, ok := f.writes[writeID{client, key, value}]
	return i, ok
}

// record notes where client writes landed in the log.
func (f *fabric) record(entries []*raftpb.LogEntry) {
	for _, e := range entries {
		if e.GetType() != raftpb.EntryType_ENTRY_TYPE_NORMAL {
			continue
		}
		c, err := kv.DecodeCommand(e.GetData())
		if err != nil || c.Op != kv.OpPut {
			continue
		}
		f.mu.Lock()
		if len(f.writes) >= maxWrites {
			clear(f.writes)
		}
		f.writes[writeID{c.ClientID, c.Key, string(c.Value)}] = e.GetIndex()
		f.mu.Unlock()
	}
}

// proxy is one node's peer-facing port.
type proxy struct {
	raftpb.UnimplementedRaftServer
	f    *fabric
	to   string
	addr string
	gs   *grpc.Server
	cc   *grpc.ClientConn
	node raftpb.RaftClient
}

// newProxy listens on a free loopback port and forwards to target.
func newProxy(f *fabric, to, target string) (*proxy, error) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	cc, err := grpc.NewClient(target,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 20 * time.Millisecond, Multiplier: 1.6, MaxDelay: 200 * time.Millisecond},
			MinConnectTimeout: 500 * time.Millisecond,
		}),
		grpc.WithDefaultCallOptions(grpc.MaxCallSendMsgSize(grpctransport.DefaultMaxMsgSize)))
	if err != nil {
		_ = lis.Close()
		return nil, fmt.Errorf("proxy %s: %w", to, err)
	}
	p := &proxy{f: f, to: to, addr: lis.Addr().String(), cc: cc, node: raftpb.NewRaftClient(cc)}
	p.gs = grpc.NewServer(grpctransport.ServerOptions(grpctransport.DefaultMaxMsgSize)...)
	raftpb.RegisterRaftServer(p.gs, p)
	go func() { _ = p.gs.Serve(lis) }()
	return p, nil
}

func (p *proxy) close() {
	p.gs.Stop()
	_ = p.cc.Close()
}

// RequestVote implements raftpb.RaftServer.
func (p *proxy) RequestVote(ctx context.Context, r *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	if err := p.f.check(r.GetCandidateId(), p.to); err != nil {
		return nil, err
	}
	return p.node.RequestVote(ctx, r)
}

// AppendEntries implements raftpb.RaftServer.
func (p *proxy) AppendEntries(ctx context.Context, r *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	if err := p.f.check(r.GetLeaderId(), p.to); err != nil {
		return nil, err
	}
	p.f.record(r.GetEntries())
	resp, err := p.node.AppendEntries(ctx, r)
	// A reply with a newer term rejects a stale leader: not a heartbeat.
	if err == nil && resp.GetTerm() == r.GetTerm() {
		p.f.mu.Lock()
		p.f.lastHB[p.to] = time.Now()
		p.f.mu.Unlock()
	}
	return resp, err
}

// InstallSnapshot implements raftpb.RaftServer.
func (p *proxy) InstallSnapshot(ctx context.Context, r *raftpb.InstallSnapshotChunk) (*raftpb.InstallSnapshotResponse, error) {
	if err := p.f.check(r.GetLeaderId(), p.to); err != nil {
		return nil, err
	}
	return p.node.InstallSnapshot(ctx, r)
}
