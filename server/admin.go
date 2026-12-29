package server

import (
	"context"
	"maps"
	"slices"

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
		LeaderId: string(st.Leader), LeaderAddr: a.s.members[st.Leader], VotedFor: string(st.VotedFor),
		LastIndex: st.LastIndex, CommitIndex: st.CommitIndex, AppliedIndex: a.s.replica.Applied(),
		SnapshotIndex: st.SnapshotIndex, LogEntries: uint64(st.LogEntries), LogBytes: st.LogBytes,
		ElectionsStarted: st.ElectionsStarted, ElectionsWon: st.ElectionsWon, LeaderChanges: st.LeaderChanges,
	}
	for _, id := range slices.Sorted(maps.Keys(a.s.members)) {
		resp.Members = append(resp.Members, &adminpb.Member{Id: string(id), Addr: a.s.members[id]})
	}
	if st.Match != nil {
		resp.MatchIndex = make(map[string]uint64, len(st.Match))
		for id, m := range st.Match {
			resp.MatchIndex[string(id)] = m
		}
	}
	return resp, nil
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
