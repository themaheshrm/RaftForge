package raft

import "context"

// Transport is the outbound half of Raft networking: how this node sends
// RPCs to peers. Implementations: transport/inmem (tests) and
// transport/grpc (production).
//
// Contract:
//   - Safe for concurrent use. The event loop never calls Transport
//     directly; each RPC is issued from its own goroutine and the reply is
//     sent back to the loop as an event (so a slow peer cannot stall it).
//   - Callers always pass a ctx with a deadline. Implementations must return
//     promptly once ctx is done.
//   - A non-nil error means the outcome is UNKNOWN: the request may or may
//     not have been processed by the peer. Raft is safe under this because
//     every RPC is idempotent with respect to Figure 2's receiver rules.
//   - On success the reply is non-nil and owned by the caller.
//   - Implementations must not retain or modify args after returning, and
//     the caller must not modify args while the call is in flight.
type Transport interface {
	RequestVote(ctx context.Context, to NodeID, args *RequestVoteArgs) (*RequestVoteReply, error)
	AppendEntries(ctx context.Context, to NodeID, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	InstallSnapshot(ctx context.Context, to NodeID, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}

// PeerUpdater is implemented by transports that need to be told who the
// members are (to open connections). The node calls it with the whole
// configuration at start and whenever it changes, on the event loop, before
// sending anything that depends on it: it must not block.
type PeerUpdater interface {
	UpdatePeers(members []Member)
}

// Handler is the inbound half: the Raft node implements it and a transport
// server dispatches received RPCs to it.
//
// Contract:
//   - Safe for concurrent use (the node forwards each call into its event
//     loop and waits for the answer).
//   - Fig2/AllServers: a reply is returned only after any state change it
//     reflects (currentTerm, votedFor, log[]) has been made durable through
//     Storage.
//   - The handler must not retain args beyond the call.
//   - If ctx is cancelled before the loop answers, the handler returns
//     ctx.Err(); the request may still be processed.
type Handler interface {
	HandleRequestVote(ctx context.Context, args *RequestVoteArgs) (*RequestVoteReply, error)
	HandleAppendEntries(ctx context.Context, args *AppendEntriesArgs) (*AppendEntriesReply, error)
	HandleInstallSnapshot(ctx context.Context, args *InstallSnapshotArgs) (*InstallSnapshotReply, error)
}
