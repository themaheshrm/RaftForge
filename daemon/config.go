package daemon

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"time"

	"github.com/themaheshrm/RaftForge/raft"
	"github.com/themaheshrm/RaftForge/server"
	grpctransport "github.com/themaheshrm/RaftForge/transport/grpc"
)

// Config is everything one raftkv node needs. Its JSON form is the
// config file format of cmd/raftkv (see Defaults for each field's
// default and the README for an example).
type Config struct {
	// ID is this node's Raft ID; it must be a key of Peers.
	ID string `json:"id"`
	// Peers maps every member's ID, this node's included, to the gRPC
	// address the others (and clients) reach it at.
	Peers PeerMap `json:"peers"`
	// Join starts a server to be added to a running cluster (raftctl
	// member add): it starts no elections until the leader has sent it a
	// configuration. Peers then only needs this node's own entry.
	Join bool `json:"join"`
	// Listen is the gRPC listen address, serving the Raft, KV and Admin
	// APIs.
	Listen string `json:"listen"`
	// HTTPListen serves /metrics, /healthz, /readyz and /debug/pprof/
	// ("" disables it).
	HTTPListen string `json:"http_listen"`
	// DataDir holds the WAL and snapshot.
	DataDir string `json:"data_dir"`

	ElectionTimeoutMin Duration `json:"election_timeout_min"`
	ElectionTimeoutMax Duration `json:"election_timeout_max"`
	HeartbeatInterval  Duration `json:"heartbeat_interval"`
	// RPCTimeout bounds each Raft RPC (0: 2 × heartbeat interval).
	RPCTimeout Duration `json:"rpc_timeout"`
	PreVote    bool     `json:"pre_vote"`
	LeaseReads bool     `json:"lease_reads"`
	// Reads is "readindex" (default) or "log".
	Reads             string   `json:"reads"`
	SnapshotBytes     int64    `json:"snapshot_bytes"`
	SnapshotChunkSize int      `json:"snapshot_chunk_size"`
	MaxSessions       int      `json:"max_sessions"`
	ProposeTimeout    Duration `json:"propose_timeout"`

	// Write-path batching (raft.Config fields of the same names). For each,
	// 1 (or false) turns the optimization off.
	MaxAppendEntries   int  `json:"max_append_entries"`
	MaxInflightAppends int  `json:"max_inflight_appends"`
	MaxProposalBatch   int  `json:"max_proposal_batch"`
	MaxReadBatch       int  `json:"max_read_batch"`
	GroupSync          bool `json:"group_sync"`

	// Transport tuning (grpctransport.Config).
	PeerConns   int `json:"peer_conns"`
	PeerQueue   int `json:"peer_queue"`
	PeerWorkers int `json:"peer_workers"`
	MaxMsgSize  int `json:"max_msg_size"`

	// ShutdownTimeout bounds the graceful part of Stop (in-flight RPCs).
	ShutdownTimeout Duration `json:"shutdown_timeout"`
	// DebugClock runs Raft on a skewable clock and adds
	// POST /debug/clock?rate=R to the HTTP server, so a chaos test can make
	// this node's clock run fast or slow. Testing only.
	DebugClock bool `json:"debug_clock"`

	// Listeners to use instead of Listen / HTTPListen (tests).
	GRPCListener net.Listener `json:"-"`
	HTTPListener net.Listener `json:"-"`
}

// Defaults returns the default configuration. Timers follow the paper's
// suggestion (§9.3: 150–300 ms) with a 50 ms heartbeat.
func Defaults() Config {
	return Config{
		Listen:             ":7000",
		HTTPListen:         ":9000",
		DataDir:            "data",
		ElectionTimeoutMin: Duration(150 * time.Millisecond),
		ElectionTimeoutMax: Duration(300 * time.Millisecond),
		HeartbeatInterval:  Duration(50 * time.Millisecond),
		PreVote:            true,
		Reads:              "readindex",
		SnapshotBytes:      server.DefaultSnapshotBytes,
		SnapshotChunkSize:  64 << 10,
		ProposeTimeout:     Duration(2 * time.Second),
		MaxAppendEntries:   64,
		MaxInflightAppends: 1,
		MaxProposalBatch:   256,
		MaxReadBatch:       256,
		GroupSync:          true,
		PeerConns:          grpctransport.DefaultConnsPerPeer,
		PeerQueue:          grpctransport.DefaultQueueDepth,
		PeerWorkers:        grpctransport.DefaultWorkers,
		MaxMsgSize:         grpctransport.DefaultMaxMsgSize,
		ShutdownTimeout:    Duration(5 * time.Second),
	}
}

// Validate reports every problem at once, including the Raft timer rules.
func (c *Config) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }
	if c.ID == "" {
		add("id must be set")
	}
	if len(c.Peers) == 0 {
		add("peers must be set (id=host:port,...; this node included)")
	} else if _, ok := c.Peers[c.ID]; c.ID != "" && !ok {
		add("id %q is not in peers", c.ID)
	}
	for id, addr := range c.Peers {
		if id == "" || addr == "" {
			add("peers: empty id or address in %q=%q", id, addr)
		}
	}
	if c.Listen == "" && c.GRPCListener == nil {
		add("listen must be set")
	}
	if c.DataDir == "" {
		add("data_dir must be set")
	}
	if _, err := c.readMode(); err != nil {
		errs = append(errs, err)
	}
	rc := c.raftConfig(nil, nil)
	rc.Clock, rc.Rand, rc.Transport, rc.Storage = raft.RealClock(), noRand{}, noTransport{}, noStorage{}
	if err := rc.Validate(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (c *Config) readMode() (server.ReadMode, error) {
	switch strings.ToLower(c.Reads) {
	case "", "readindex":
		return server.ReadIndex, nil
	case "log":
		return server.ReadsThroughLog, nil
	default:
		return 0, fmt.Errorf("reads must be readindex or log, got %q", c.Reads)
	}
}

// raftConfig maps c to a raft.Config without the injected dependencies.
func (c *Config) raftConfig(tr raft.Transport, st raft.Storage) raft.Config {
	ids := slices.Sorted(maps.Keys(c.Peers))
	peers := make([]raft.NodeID, len(ids))
	for i, id := range ids {
		peers[i] = raft.NodeID(id)
	}
	addrs := make(map[raft.NodeID]string, len(c.Peers))
	for id, addr := range c.Peers {
		addrs[raft.NodeID(id)] = addr
	}
	if c.Join {
		peers = nil
	}
	return raft.Config{
		ID: raft.NodeID(c.ID), Peers: peers, Addrs: addrs, Join: c.Join,
		ElectionTimeoutMin: time.Duration(c.ElectionTimeoutMin), ElectionTimeoutMax: time.Duration(c.ElectionTimeoutMax),
		HeartbeatInterval: time.Duration(c.HeartbeatInterval), RPCTimeout: time.Duration(c.RPCTimeout),
		PreVote: c.PreVote, LeaseReads: c.LeaseReads, SnapshotChunkSize: c.SnapshotChunkSize,
		MaxEntriesPerAppend: c.MaxAppendEntries, MaxInflightAppends: c.MaxInflightAppends,
		MaxProposalBatch: c.MaxProposalBatch, MaxReadBatch: c.MaxReadBatch, GroupSync: c.GroupSync,
		Transport: tr, Storage: st,
	}
}

// Duration is a time.Duration that reads and writes as "150ms" in JSON
// and on the command line.
type Duration time.Duration

func (d Duration) String() string { return time.Duration(d).String() }

// Set implements flag.Value.
func (d *Duration) Set(s string) error {
	v, err := time.ParseDuration(s)
	if err != nil {
		return err
	}
	*d = Duration(v)
	return nil
}

// MarshalJSON implements json.Marshaler.
func (d Duration) MarshalJSON() ([]byte, error) { return json.Marshal(d.String()) }

// UnmarshalJSON accepts "150ms" or a number of nanoseconds.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		var n int64
		if err := json.Unmarshal(b, &n); err != nil {
			return fmt.Errorf("duration: want a string like \"150ms\", got %s", b)
		}
		*d = Duration(n)
		return nil
	}
	return d.Set(s)
}

// PeerMap is the cluster membership, node ID to address. On the command
// line it is written id=host:port,id=host:port.
type PeerMap map[string]string

func (p PeerMap) String() string {
	parts := make([]string, 0, len(p))
	for _, id := range slices.Sorted(maps.Keys(p)) {
		parts = append(parts, id+"="+p[id])
	}
	return strings.Join(parts, ",")
}

// Set implements flag.Value; it replaces the whole map.
func (p *PeerMap) Set(s string) error {
	m, err := ParsePeers(s)
	if err != nil {
		return err
	}
	*p = m
	return nil
}

// ParsePeers parses id=host:port,id=host:port.
func ParsePeers(s string) (PeerMap, error) {
	m := PeerMap{}
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		id, addr = strings.TrimSpace(id), strings.TrimSpace(addr)
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("peer %q: want id=host:port", part)
		}
		if _, dup := m[id]; dup {
			return nil, fmt.Errorf("peer %q listed twice", id)
		}
		m[id] = addr
	}
	return m, nil
}

// Placeholders so Validate can run raft.Config.Validate before the real
// dependencies exist.
type (
	noRand      struct{}
	noTransport struct{ raft.Transport }
	noStorage   struct{ raft.Storage }
)

func (noRand) Int64N(int64) int64 { return 0 }
