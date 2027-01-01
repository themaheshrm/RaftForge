package main

import (
	"context"
	"time"

	"github.com/themaheshrm/RaftForge/chaos"
)

// faults is the part of chaos.Cluster the demo controls use. chaos.Docker
// satisfies it as is; local implements it for child processes.
type faults interface {
	Kill(id string) error
	Restart(id string) error
	Block(links [][2]string) error
	Heal() error
}

var (
	_ faults = (*chaos.Docker)(nil)
	_ faults = (*local)(nil)
)

// backend is a cluster the visualizer watches and controls.
type backend interface {
	faults
	// Endpoints maps the ID of every node in the cluster, up or down, to
	// the gRPC address that serves its KV and Admin APIs.
	Endpoints() map[string]string
	// Heartbeats reports how long ago each node last received an
	// AppendEntries. Nodes with no known heartbeat are absent.
	Heartbeats(ctx context.Context) map[string]time.Duration
	// IndexOf is the log index of clientID's write of key=value, if the
	// backend saw it replicated.
	IndexOf(clientID uint64, key, value string) (uint64, bool)
	// CanResize reports whether Add and Forget work.
	CanResize() bool
	// Add starts a new, empty server that waits to be added to the
	// cluster, and returns its ID and the address peers reach it at.
	Add() (id, peerAddr string, err error)
	// Forget stops a server that left the cluster and deletes its data.
	Forget(id string) error
	// Reset returns to a fresh cluster.
	Reset() error
	Close() error
}
