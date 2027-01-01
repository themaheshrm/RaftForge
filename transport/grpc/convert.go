package grpctransport

import (
	"github.com/themaheshrm/RaftForge/proto/raftpb"
	"github.com/themaheshrm/RaftForge/raft"
)

// Conversions between raft's Go structs and the wire messages. Byte slices
// are shared, not copied: outbound, raft hands the transport args it owns
// exclusively (the core clones every message it sends), and inbound, gRPC
// unmarshals each request into fresh buffers that nothing else references.

func entriesToPB(in []raft.LogEntry) []*raftpb.LogEntry {
	if len(in) == 0 {
		return nil
	}
	out := make([]*raftpb.LogEntry, len(in))
	for i, e := range in {
		out[i] = &raftpb.LogEntry{Index: e.Index, Term: e.Term, Type: entryTypeToPB(e.Type), Data: e.Data}
	}
	return out
}

func entriesFromPB(in []*raftpb.LogEntry) []raft.LogEntry {
	if len(in) == 0 {
		return nil
	}
	out := make([]raft.LogEntry, len(in))
	for i, e := range in {
		out[i] = raft.LogEntry{Index: e.GetIndex(), Term: e.GetTerm(), Type: entryTypeFromPB(e.GetType()), Data: e.GetData()}
	}
	return out
}

func entryTypeToPB(t raft.EntryType) raftpb.EntryType {
	switch t {
	case raft.EntryNoop:
		return raftpb.EntryType_ENTRY_TYPE_NOOP
	case raft.EntryConfig:
		return raftpb.EntryType_ENTRY_TYPE_CONFIG
	default:
		return raftpb.EntryType_ENTRY_TYPE_NORMAL
	}
}

func entryTypeFromPB(t raftpb.EntryType) raft.EntryType {
	switch t {
	case raftpb.EntryType_ENTRY_TYPE_NOOP:
		return raft.EntryNoop
	case raftpb.EntryType_ENTRY_TYPE_CONFIG:
		return raft.EntryConfig
	default:
		return raft.EntryNormal
	}
}

func requestVoteToPB(a *raft.RequestVoteArgs) *raftpb.RequestVoteRequest {
	return &raftpb.RequestVoteRequest{
		Term: a.Term, CandidateId: string(a.CandidateID),
		LastLogIndex: a.LastLogIndex, LastLogTerm: a.LastLogTerm, PreVote: a.PreVote,
	}
}

func requestVoteFromPB(r *raftpb.RequestVoteRequest) *raft.RequestVoteArgs {
	return &raft.RequestVoteArgs{
		Term: r.GetTerm(), CandidateID: raft.NodeID(r.GetCandidateId()),
		LastLogIndex: r.GetLastLogIndex(), LastLogTerm: r.GetLastLogTerm(), PreVote: r.GetPreVote(),
	}
}

func requestVoteReplyToPB(r *raft.RequestVoteReply) *raftpb.RequestVoteResponse {
	return &raftpb.RequestVoteResponse{Term: r.Term, VoteGranted: r.VoteGranted}
}

func requestVoteReplyFromPB(r *raftpb.RequestVoteResponse) *raft.RequestVoteReply {
	return &raft.RequestVoteReply{Term: r.GetTerm(), VoteGranted: r.GetVoteGranted()}
}

func appendEntriesToPB(a *raft.AppendEntriesArgs) *raftpb.AppendEntriesRequest {
	return &raftpb.AppendEntriesRequest{
		Term: a.Term, LeaderId: string(a.LeaderID), PrevLogIndex: a.PrevLogIndex, PrevLogTerm: a.PrevLogTerm,
		Entries: entriesToPB(a.Entries), LeaderCommit: a.LeaderCommit,
	}
}

func appendEntriesFromPB(r *raftpb.AppendEntriesRequest) *raft.AppendEntriesArgs {
	return &raft.AppendEntriesArgs{
		Term: r.GetTerm(), LeaderID: raft.NodeID(r.GetLeaderId()), PrevLogIndex: r.GetPrevLogIndex(),
		PrevLogTerm: r.GetPrevLogTerm(), Entries: entriesFromPB(r.GetEntries()), LeaderCommit: r.GetLeaderCommit(),
	}
}

func appendEntriesReplyToPB(r *raft.AppendEntriesReply) *raftpb.AppendEntriesResponse {
	return &raftpb.AppendEntriesResponse{
		Term: r.Term, Success: r.Success, ConflictIndex: r.ConflictIndex, ConflictTerm: r.ConflictTerm,
	}
}

func appendEntriesReplyFromPB(r *raftpb.AppendEntriesResponse) *raft.AppendEntriesReply {
	return &raft.AppendEntriesReply{
		Term: r.GetTerm(), Success: r.GetSuccess(), ConflictIndex: r.GetConflictIndex(), ConflictTerm: r.GetConflictTerm(),
	}
}

func installSnapshotToPB(a *raft.InstallSnapshotArgs) *raftpb.InstallSnapshotChunk {
	return &raftpb.InstallSnapshotChunk{
		Term: a.Term, LeaderId: string(a.LeaderID), LastIncludedIndex: a.LastIncludedIndex,
		LastIncludedTerm: a.LastIncludedTerm, Offset: a.Offset, Data: a.Data, Done: a.Done, Config: a.Config,
	}
}

func installSnapshotFromPB(r *raftpb.InstallSnapshotChunk) *raft.InstallSnapshotArgs {
	return &raft.InstallSnapshotArgs{
		Term: r.GetTerm(), LeaderID: raft.NodeID(r.GetLeaderId()), LastIncludedIndex: r.GetLastIncludedIndex(),
		LastIncludedTerm: r.GetLastIncludedTerm(), Offset: r.GetOffset(), Data: r.GetData(), Done: r.GetDone(), Config: r.GetConfig(),
	}
}

func installSnapshotReplyToPB(r *raft.InstallSnapshotReply) *raftpb.InstallSnapshotResponse {
	return &raftpb.InstallSnapshotResponse{Term: r.Term, NextOffset: r.NextOffset, Installed: r.Installed}
}

func installSnapshotReplyFromPB(r *raftpb.InstallSnapshotResponse) *raft.InstallSnapshotReply {
	return &raft.InstallSnapshotReply{Term: r.GetTerm(), NextOffset: r.GetNextOffset(), Installed: r.GetInstalled()}
}
