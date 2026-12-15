// Package server is one replica of the KV service: a Raft node, the kv
// state machine it drives, and the gRPC KV API (proto/kvpb) in front.
//
// Statuses: a follower answers NOT_LEADER with the leader's node ID as a
// hint, without proposing anything. A request whose entry did not commit
// in time, or lost its index to another leader's entry, answers RETRY: the
// outcome is unknown, and retrying with the same (client_id, seq) is safe.
// An unknown or evicted session answers SESSION_EXPIRED.
//
// Get is linearizable without a log write: see ReadMode (ReadIndex by
// default).
//
// Raft traffic between servers goes through whatever raft.Transport the
// Config carries; tests use transport/inmem.
package server
