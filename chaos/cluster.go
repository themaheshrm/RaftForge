package chaos

import (
	"context"
	"time"

	"google.golang.org/grpc"
)

// Cluster is what the workload and the nemesis drive: a running raftkv
// cluster and the faults it can suffer. Two implementations: InMem (one
// process, in-memory network; fast and seeded) and Docker (real
// containers, faults through docker, iptables and tc/netem).
//
// Node IDs are strings ("n1" ...). Fault methods are called by one
// goroutine (the nemesis) at a time.
type Cluster interface {
	// Nodes lists every member, up or down.
	Nodes() []string
	// Leader returns the leader of the newest term any reachable node
	// reports, if one is known.
	Leader(ctx context.Context) (string, bool)
	// Status is one running node's view (false if it is down or does not
	// answer). Targeted faults use it, as Jepsen nemeses use cluster state.
	Status(ctx context.Context, id string) (NodeStatus, bool)

	// Endpoints maps node IDs to gRPC targets for clients, and DialOptions
	// are needed to reach them.
	Endpoints() map[string]string
	DialOptions() []grpc.DialOption

	// Kill stops a node abruptly (SIGKILL); Restart brings it back from
	// its durable state.
	Kill(id string) error
	Restart(id string) error
	// Pause freezes a node (SIGSTOP): it keeps its state, sends nothing,
	// and answers nothing until Resume.
	Pause(id string) error
	Resume(id string) error
	// Block makes every pair of nodes in links unable to exchange Raft
	// messages, in both directions; Heal restores full connectivity.
	// Clients can still reach every node.
	Block(links [][2]string) error
	Heal() error
	// Degrade adds latency (delay ± jitter) and packet loss to Raft
	// traffic; Restore removes it.
	Degrade(delay, jitter time.Duration, loss float64) error
	Restore() error
	// SkewClock makes id's clock run at rate × real time (1 = normal).
	SkewClock(id string, rate float64) error

	// Crashes reports nodes that stopped on their own (a failed safety
	// assertion in a raftbugs build) since the last call. Backends that
	// cannot tell return nil.
	Crashes() []string
	Close() error
}

// NodeStatus is the part of a node's state targeted faults look at.
type NodeStatus struct {
	Role     string // follower, precandidate, candidate, leader
	Term     uint64
	VotedFor string
	Leader   string
	Commit   uint64
	Last     uint64
}
