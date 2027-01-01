// Package grpctransport is the production raft.Transport: Raft's RPCs
// over gRPC, using the messages in proto/raftpb.
//
// Two halves:
//
//   - Transport (client side) implements raft.Transport. Create one per
//     node with the addresses of the other servers.
//   - Register (server side) exposes a raft.Handler, normally the
//     *raft.Node, as the Raft gRPC service; pass ServerOptions to
//     grpc.NewServer.
//
// # Sending
//
// Every peer gets a small pool of connections and two lanes, control
// (RequestVote, heartbeats) and data (AppendEntries with entries,
// InstallSnapshot chunks). Each lane is a bounded queue drained by a fixed
// number of workers. This shape answers four questions a naive "one RPC,
// one goroutine" transport leaves open:
//
//  1. What stops a dead peer from consuming unbounded goroutines and
//     memory? The queue is bounded, and a full queue refuses new RPCs at
//     once (ErrBackpressure). raft.Node issues RPCs from short-lived
//     goroutines that return as soon as the transport answers, so a
//     refusal also frees the caller's goroutine.
//  2. What stops a snapshot transfer from delaying heartbeats until
//     followers start an election? Control traffic has its own queue,
//     workers and connection (connection 0 of the pool), so it never
//     waits behind a 64 KiB chunk, neither here nor in HTTP/2 flow
//     control.
//  3. What happens to an RPC that waited too long? It carries the
//     caller's deadline. If the deadline passes while the RPC is queued,
//     it is dropped unsent (its reply could no longer be used). On the
//     wire, gRPC propagates the deadline to the server, which stops
//     waiting for its event loop when the sender has already given up.
//  4. How fast does a restarted peer become reachable again? Connections
//     reconnect with a 50 ms base backoff capped at 1 s (gRPC's default
//     grows to 2 minutes), and keepalives detect peers that vanished
//     without closing their connections.
//
// Raft tolerates loss, duplication and reordering, so a refused, expired
// or failed RPC is simply a lost message: the leader resends on the next
// heartbeat, and elections retry on the next timeout. Messages on the two
// lanes may overtake each other, which Raft also tolerates.
//
// Transport.Stats reports each lane's queue depth, RPCs in flight, and
// totals of successes, failures, refusals and expiries; an Observer sees
// the latency of every RPC. Package metrics exports both to Prometheus.
package grpctransport
