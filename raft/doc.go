// Package raft is the consensus core of raftkv.
//
// It knows nothing about networking, disk formats, or the key-value state
// machine. Everything with side effects is injected through Config:
//
//   - Transport: outbound RPCs (see transport.go); inbound RPCs arrive via Handler.
//   - Storage:   durable persistent state (Figure 2 "Persistent state on all servers").
//   - Clock:     all timers (election timeout, heartbeats).
//   - Rand:      election timeout randomization (§5.2).
//
// Concurrency model (decided in Phase 0, never mixed):
// one event-loop goroutine owns ALL mutable Raft state. Inbound RPCs,
// RPC replies, timer firings and client proposals are delivered to that loop
// as events and processed one at a time. No mutex guards Raft state. Outbound
// RPCs and state-machine delivery run on other goroutines and report back to
// the loop via channels; their results are re-checked against currentTerm
// when they arrive.
//
// References in comments of the form "Fig2/RequestVote.2" point at the
// numbered rules of Figure 2 in the extended Raft paper (Ongaro & Ousterhout).
package raft
