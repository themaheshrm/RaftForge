package raft

import (
	"errors"
	"fmt"
	"time"
)

// Config holds everything a Raft node needs. All side effects are injected.
type Config struct {
	// ID is this node's identity. It must appear in Peers.
	ID NodeID
	// Peers is the membership the cluster was bootstrapped with, including
	// ID. Every one of them votes. It only matters until the log or a
	// snapshot holds a configuration (membership.go); after that, theirs
	// wins and Peers is ignored.
	Peers []NodeID
	// Addrs optionally gives the bootstrap members' addresses, which are
	// recorded in configurations for the transport of servers added later.
	Addrs map[NodeID]string
	// Join starts a server that is to be added to a running cluster: it
	// knows no configuration, so it starts no elections until a leader has
	// replicated one to it. Peers must be empty.
	Join bool

	// Each election timeout is drawn uniformly from
	// [ElectionTimeoutMin, ElectionTimeoutMax) every time the timer is reset
	// (§5.2 "randomized election timeouts").
	ElectionTimeoutMin time.Duration
	ElectionTimeoutMax time.Duration
	// HeartbeatInterval is how often an idle leader sends empty
	// AppendEntries (Fig2/Leaders.1 "repeat during idle periods to prevent
	// election timeouts"). It must be well below ElectionTimeoutMin
	// (§5.6: broadcastTime ≪ electionTimeout ≪ MTBF); ≤ min/3 is a good rule.
	HeartbeatInterval time.Duration
	// RPCTimeout bounds each outbound RPC. Zero means HeartbeatInterval*2.
	RPCTimeout time.Duration

	// PreVote enables the pre-vote phase (thesis §9.6): before incrementing
	// its term, a would-be candidate asks a majority whether they would vote
	// for it. A partitioned node therefore cannot inflate its term and
	// depose a healthy leader when it rejoins.
	PreVote bool

	// MaxEntriesPerAppend caps entries per AppendEntries. Zero means 64.
	MaxEntriesPerAppend int
	// ApplyBuffer is the apply channel's buffer size. Zero means 128.
	ApplyBuffer int
	// MaxProposalBatch caps how many queued proposals the leader appends
	// with one Storage.AppendLog call: group commit. Proposals that arrive
	// while the event loop is busy (typically in an fsync) wait in a queue
	// of this size, and the next loop iteration takes them all, paying for
	// one fsync and one AppendEntries per follower instead of one each.
	// Zero means 256; 1 disables batching.
	MaxProposalBatch int
	// MaxReadBatch caps how many queued ReadIndex calls share one
	// heartbeat round. Zero means 256; 1 gives every read its own round.
	MaxReadBatch int
	// MaxInflightAppends is how many AppendEntries carrying entries the
	// leader may have unacknowledged per follower (pipelining, thesis
	// §10.2.1; pipeline.go). Zero means 1: wait for each reply.
	MaxInflightAppends int
	// GroupSync makes the event loop handle every input already waiting
	// before it fsyncs, once, and only then release replies and messages.
	// It needs a Storage that implements BatchStorage; otherwise it has no
	// effect.
	GroupSync bool

	// LeaseReads lets a leader answer ReadIndex without a heartbeat round
	// while it holds a lease (thesis §6.4.1): after a majority acks a round
	// sent at time T, no other leader can be elected before
	// T + ElectionTimeoutMin, because followers refuse to vote that soon
	// after hearing from a leader (a rule this flag also turns on).
	//
	// The lease is measured on the leader's clock and the fence on each
	// follower's, so it is only safe if clock RATES differ by less than
	// MaxClockDrift. A leader whose clock runs slow (a VM paused, a host
	// suspended, NTP slewing badly) keeps "holding" a lease that already
	// expired in real time and serves stale reads. ReadIndex makes no
	// timing assumption at all. Every node must use the same setting.
	LeaseReads bool

	// SnapshotChunkSize is the most snapshot bytes per InstallSnapshot RPC.
	// Zero means 64 KiB.
	SnapshotChunkSize int

	// MaxClockDrift is the assumed bound on relative clock-rate error
	// between any two servers, as a fraction (0.1 = 10%). Zero means 0.1.
	// The lease is ElectionTimeoutMin * (1-MaxClockDrift)/(1+MaxClockDrift).
	MaxClockDrift float64

	Clock     Clock
	Rand      Rand
	Transport Transport
	Storage   Storage
}

// DefaultTimeouts returns the paper's suggested values (§9.3: 150–300ms).
func DefaultTimeouts() (electionMin, electionMax, heartbeat time.Duration) {
	return 150 * time.Millisecond, 300 * time.Millisecond, 50 * time.Millisecond
}

// Validate reports every configuration error at once.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if c.ID == None {
		add("ID must be set")
	}
	seen := make(map[NodeID]bool, len(c.Peers))
	for _, p := range c.Peers {
		if p == None {
			add("Peers contains an empty ID")
			continue
		}
		if seen[p] {
			add("Peers contains duplicate ID %q", p)
		}
		seen[p] = true
	}
	if c.Join && len(c.Peers) > 0 {
		add("Peers must be empty when Join is set")
	}
	if c.ID != None && !c.Join && !seen[c.ID] {
		add("ID %q is not in Peers", c.ID)
	}

	if c.ElectionTimeoutMin <= 0 {
		add("ElectionTimeoutMin must be > 0, got %v", c.ElectionTimeoutMin)
	}
	// Strictly greater: with min == max all nodes time out together and
	// split votes repeat forever, which is what §5.2 randomization prevents.
	if c.ElectionTimeoutMax <= c.ElectionTimeoutMin {
		add("ElectionTimeoutMax (%v) must be > ElectionTimeoutMin (%v)", c.ElectionTimeoutMax, c.ElectionTimeoutMin)
	}
	if c.HeartbeatInterval <= 0 {
		add("HeartbeatInterval must be > 0, got %v", c.HeartbeatInterval)
	} else if c.HeartbeatInterval >= c.ElectionTimeoutMin {
		add("HeartbeatInterval (%v) must be < ElectionTimeoutMin (%v), or followers time out under a healthy leader",
			c.HeartbeatInterval, c.ElectionTimeoutMin)
	}
	if c.RPCTimeout < 0 {
		add("RPCTimeout must be >= 0, got %v", c.RPCTimeout)
	}
	if c.MaxEntriesPerAppend < 0 {
		add("MaxEntriesPerAppend must be >= 0, got %d", c.MaxEntriesPerAppend)
	}
	if c.ApplyBuffer < 0 {
		add("ApplyBuffer must be >= 0, got %d", c.ApplyBuffer)
	}
	if c.MaxClockDrift < 0 || c.MaxClockDrift >= 1 {
		add("MaxClockDrift must be in [0, 1), got %v", c.MaxClockDrift)
	}
	if c.SnapshotChunkSize < 0 {
		add("SnapshotChunkSize must be >= 0, got %d", c.SnapshotChunkSize)
	}
	if c.MaxProposalBatch < 0 {
		add("MaxProposalBatch must be >= 0, got %d", c.MaxProposalBatch)
	}

	if c.MaxReadBatch < 0 {
		add("MaxReadBatch must be >= 0, got %d", c.MaxReadBatch)
	}
	if c.MaxInflightAppends < 0 {
		add("MaxInflightAppends must be >= 0, got %d", c.MaxInflightAppends)
	}

	if c.Clock == nil {
		add("Clock must be set")
	}
	if c.Rand == nil {
		add("Rand must be set")
	}
	if c.Transport == nil {
		add("Transport must be set")
	}
	if c.Storage == nil {
		add("Storage must be set")
	}
	return errors.Join(errs...)
}

// withDefaults returns a copy of c with zero-valued optional fields filled.
func (c Config) withDefaults() Config {
	if c.RPCTimeout == 0 {
		c.RPCTimeout = 2 * c.HeartbeatInterval
	}
	if c.MaxEntriesPerAppend == 0 {
		c.MaxEntriesPerAppend = 64
	}
	if c.ApplyBuffer == 0 {
		c.ApplyBuffer = 128
	}
	if c.MaxProposalBatch == 0 {
		c.MaxProposalBatch = 256
	}
	if c.MaxReadBatch == 0 {
		c.MaxReadBatch = 256
	}
	if c.MaxInflightAppends == 0 {
		c.MaxInflightAppends = 1
	}
	if c.SnapshotChunkSize == 0 {
		c.SnapshotChunkSize = 64 << 10
	}
	if c.MaxClockDrift == 0 {
		c.MaxClockDrift = 0.1
	}
	return c
}

// leaseDuration is how long after SENDING a majority-acked round the
// leader may serve reads without another round. A follower that received
// that round cannot vote until ElectionTimeoutMin later on its own clock.
// If its clock runs up to (1+ρ) fast and the leader's up to (1-ρ) slow,
// the leader must stop at ElectionTimeoutMin·(1-ρ)/(1+ρ) by its own clock.
func (c *Config) leaseDuration() time.Duration {
	r := c.MaxClockDrift
	return time.Duration(float64(c.ElectionTimeoutMin) * (1 - r) / (1 + r))
}

// randomElectionTimeout draws a timeout in [min, max) (§5.2).
// Call it on every timer reset, not once at startup: a fixed per-node
// timeout lets two nodes that collided once keep colliding.
func (c *Config) randomElectionTimeout() time.Duration {
	span := int64(c.ElectionTimeoutMax - c.ElectionTimeoutMin)
	return c.ElectionTimeoutMin + time.Duration(c.Rand.Int64N(span))
}
