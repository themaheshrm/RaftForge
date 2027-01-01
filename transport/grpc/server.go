package grpctransport

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/themaheshrm/RaftForge/proto/raftpb"
	"github.com/themaheshrm/RaftForge/raft"
)

// ServerOptions returns the gRPC server options the Raft service needs:
// message limits matching Config.MaxMsgSize (0: DefaultMaxMsgSize) and a
// keepalive policy that accepts the pings Transport sends.
func ServerOptions(maxMsgSize int) []grpc.ServerOption {
	if maxMsgSize <= 0 {
		maxMsgSize = DefaultMaxMsgSize
	}
	return []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxMsgSize),
		grpc.MaxSendMsgSize(maxMsgSize),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second, PermitWithoutStream: true}),
		grpc.KeepaliveParams(keepalive.ServerParameters{Time: 30 * time.Second, Timeout: 10 * time.Second}),
	}
}

// Register adds the Raft service to s, dispatching every RPC to h (the
// raft.Node). obs may be nil.
//
// The request's deadline, which the sending Transport propagates, becomes
// the handler's context: if the sender has already given up, the handler
// stops waiting for the event loop too.
func Register(s grpc.ServiceRegistrar, h raft.Handler, obs Observer) {
	if obs == nil {
		obs = nopObserver{}
	}
	raftpb.RegisterRaftServer(s, &service{h: h, obs: obs})
}

type service struct {
	raftpb.UnimplementedRaftServer
	h   raft.Handler
	obs Observer
}

func (s *service) RequestVote(ctx context.Context, req *raftpb.RequestVoteRequest) (*raftpb.RequestVoteResponse, error) {
	method := MethodRequestVote
	if req.GetPreVote() {
		method = MethodPreVote
	}
	start := time.Now()
	r, err := s.h.HandleRequestVote(ctx, requestVoteFromPB(req))
	s.obs.ObserveHandle(method, time.Since(start), err)
	if err != nil {
		return nil, toStatus(err)
	}
	return requestVoteReplyToPB(r), nil
}

func (s *service) AppendEntries(ctx context.Context, req *raftpb.AppendEntriesRequest) (*raftpb.AppendEntriesResponse, error) {
	method := MethodAppendEntries
	if len(req.GetEntries()) == 0 {
		method = MethodHeartbeat
	}
	start := time.Now()
	r, err := s.h.HandleAppendEntries(ctx, appendEntriesFromPB(req))
	s.obs.ObserveHandle(method, time.Since(start), err)
	if err != nil {
		return nil, toStatus(err)
	}
	return appendEntriesReplyToPB(r), nil
}

func (s *service) InstallSnapshot(ctx context.Context, req *raftpb.InstallSnapshotChunk) (*raftpb.InstallSnapshotResponse, error) {
	start := time.Now()
	r, err := s.h.HandleInstallSnapshot(ctx, installSnapshotFromPB(req))
	s.obs.ObserveHandle(MethodInstallSnapshot, time.Since(start), err)
	if err != nil {
		return nil, toStatus(err)
	}
	return installSnapshotReplyToPB(r), nil
}

func toStatus(err error) error {
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return status.FromContextError(err).Err()
	case errors.Is(err, raft.ErrStopped):
		return status.Error(codes.Unavailable, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}
