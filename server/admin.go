package server

import (
	"context"
	"errors"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/themaheshrm/RaftForge/proto/adminpb"
	"github.com/themaheshrm/RaftForge/raft"
)

// admin serves the Admin API (proto/adminpb) from local state only.
type admin struct {
	adminpb.UnimplementedAdminServer
	s *Server
}

// Status implements adminpb.AdminServer.
func (a admin) Status(context.Context, *adminpb.StatusRequest) (*adminpb.StatusResponse, error) {
	st, err := a.s.node.Status() //nolint:contextcheck // a short query on the local event loop; no network
	if err != nil {
		return nil, status.Error(codes.Unavailable, err.Error())
	}
	resp := &adminpb.StatusResponse{
		Id: string(st.ID), Role: roleToPB(st.Role), Term: st.Term,
		LeaderId: string(st.Leader), LeaderAddr: a.s.addr(st, st.Leader), VotedFor: string(st.VotedFor),
		LastIndex: st.LastIndex, CommitIndex: st.CommitIndex, AppliedIndex: a.s.replica.Applied(),
		SnapshotIndex: st.SnapshotIndex, LogEntries: uint64(st.LogEntries), LogBytes: st.LogBytes,
		ElectionsStarted: st.ElectionsStarted, ElectionsWon: st.ElectionsWon, LeaderChanges: st.LeaderChanges,
	}
	for _, m := range st.Members {
		resp.Members = append(resp.Members, &adminpb.Member{Id: string(m.ID), Addr: a.s.addr(st, m.ID), Learner: m.Learner})
	}
	if st.Match != nil {
		resp.MatchIndex = make(map[string]uint64, len(st.Match))
		for id, m := range st.Match {
			resp.MatchIndex[string(id)] = m
		}
	}
	return resp, nil
}

// addr is where id is reached: the configuration's address, else the one
// this node was started with.
func (s *Server) addr(st raft.Status, id raft.NodeID) string {
	for _, m := range st.Members {
		if m.ID == id && m.Addr != "" {
			return m.Addr
		}
	}
	return s.members[id]
}

// ChangeMembership implements adminpb.AdminServer.
func (a admin) ChangeMembership(ctx context.Context, req *adminpb.ChangeMembershipRequest) (*adminpb.ChangeMembershipResponse, error) {
	ch := raft.ConfChange{ID: raft.NodeID(req.GetId()), Addr: req.GetAddr()}
	switch req.GetOp() {
	case adminpb.MembershipOp_MEMBERSHIP_OP_ADD_LEARNER:
		if ch.Addr == "" {
			return nil, status.Error(codes.InvalidArgument, "adding a server needs its address")
		}
		ch.Op = raft.AddLearner
	case adminpb.MembershipOp_MEMBERSHIP_OP_PROMOTE:
		ch.Op = raft.Promote
	case adminpb.MembershipOp_MEMBERSHIP_OP_REMOVE:
		ch.Op = raft.Remove
	default:
		return nil, status.Error(codes.InvalidArgument, "unknown membership operation")
	}
	index, err := a.s.node.ChangeMembership(ctx, ch)
	switch {
	case err == nil:
		return &adminpb.ChangeMembershipResponse{ConfigIndex: index}, nil
	case errors.Is(err, raft.ErrNotLeader):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, raft.ErrInvalidChange):
		return nil, status.Error(codes.InvalidArgument, err.Error())
	case ctx.Err() != nil:
		return nil, status.FromContextError(ctx.Err()).Err()
	default:
		return nil, status.Error(codes.Unavailable, err.Error())
	}
}

func roleToPB(r raft.Role) adminpb.Role {
	switch r {
	case raft.Follower:
		return adminpb.Role_ROLE_FOLLOWER
	case raft.PreCandidate:
		return adminpb.Role_ROLE_PRE_CANDIDATE
	case raft.Candidate:
		return adminpb.Role_ROLE_CANDIDATE
	case raft.Leader:
		return adminpb.Role_ROLE_LEADER
	default:
		return adminpb.Role_ROLE_UNSPECIFIED
	}
}
