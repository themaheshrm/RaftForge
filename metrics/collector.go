package metrics

import (
	"strings"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/themaheshrm/RaftForge/raft"
	grpctransport "github.com/themaheshrm/RaftForge/transport/grpc"
)

// Source is what the Raft collector reads on each scrape.
type Source struct {
	// Node is the Raft node (required).
	Node interface{ Status() (raft.Status, error) }
	// Applied returns the state machine's applied index (optional; without
	// it the applied index is raft's, the last entry handed to the apply
	// channel).
	Applied func() uint64
	// Transport, if set, adds the send queue metrics.
	Transport interface {
		Stats() []grpctransport.LaneStats
	}
}

// Watch registers a collector that reads src on every scrape.
func (m *Metrics) Watch(src Source) {
	m.reg.MustRegister(&raftCollector{src: src})
}

var roles = []raft.Role{raft.Follower, raft.PreCandidate, raft.Candidate, raft.Leader}

func desc(name, help string, labels ...string) *prometheus.Desc {
	return prometheus.NewDesc(name, help, labels, nil)
}

var (
	descUp       = desc("raft_node_up", "1 if the Raft node is running, 0 if it has stopped (e.g. after a fatal storage error).")
	descTerm     = desc("raft_term", "Current term.")
	descRole     = desc("raft_role", "1 for the node's current role, 0 for the others.", "role")
	descIsLeader = desc("raft_is_leader", "1 if this node is the leader.")
	descHasLead  = desc("raft_has_leader", "1 if this node knows a leader for the current term.")
	descLast     = desc("raft_last_index", "Index of the last entry in this node's log.")
	descCommit   = desc("raft_commit_index", "Highest log index known to be committed.")
	descApplied  = desc("raft_applied_index", "Highest log index applied by the state machine.")
	descSnap     = desc("raft_snapshot_index", "Last index covered by the latest snapshot.")
	descCLag     = desc("raft_commit_lag_entries", "last_index - commit_index: entries in this node's log not yet known to be committed.")
	descALag     = desc("raft_apply_lag_entries", "commit_index - applied_index: committed entries the state machine has not applied yet.")
	descFLag     = desc("raft_follower_lag_entries", "Leader only: last_index - matchIndex for each follower.", "peer")
	descLogN     = desc("raft_log_entries", "Log entries held in memory (after the snapshot).")
	descLogB     = desc("raft_log_bytes", "Approximate size of the in-memory log.")
	descElect    = desc("raft_elections_started_total", "Elections this node started (it became candidate and incremented its term).")
	descWon      = desc("raft_elections_won_total", "Elections this node won.")
	descLChg     = desc("raft_leader_changes_total", "Leaders this node has learned of (one per term at most), itself included.")

	descQueue    = desc("raft_transport_queue_depth", "RPCs waiting in a peer's send queue.", "peer", "lane")
	descInflight = desc("raft_transport_inflight", "RPCs sent to a peer and awaiting a reply.", "peer", "lane")
	descRPCs     = desc("raft_transport_rpcs_total", "RPCs per peer and lane by result: ok, failed (sent but failed), rejected (queue full: backpressure), expired (deadline passed while queued).", "peer", "lane", "result")
)

type raftCollector struct{ src Source }

func (c *raftCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{
		descUp, descTerm, descRole, descIsLeader, descHasLead, descLast, descCommit, descApplied, descSnap,
		descCLag, descALag, descFLag, descLogN, descLogB, descElect, descWon, descLChg,
	} {
		ch <- d
	}
	if c.src.Transport != nil {
		ch <- descQueue
		ch <- descInflight
		ch <- descRPCs
	}
}

func (c *raftCollector) Collect(ch chan<- prometheus.Metric) {
	gauge := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
	}
	counter := func(d *prometheus.Desc, v float64, labels ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.CounterValue, v, labels...)
	}
	c.collectTransport(gauge, counter)

	st, err := c.src.Node.Status()
	if err != nil {
		gauge(descUp, 0)
		return
	}
	gauge(descUp, 1)
	applied := st.LastApplied
	if c.src.Applied != nil {
		applied = c.src.Applied()
	}
	gauge(descTerm, float64(st.Term))
	for _, r := range roles {
		gauge(descRole, b2f(st.Role == r), strings.ToLower(r.String()))
	}
	gauge(descIsLeader, b2f(st.Role == raft.Leader))
	gauge(descHasLead, b2f(st.Leader != raft.None))
	gauge(descLast, float64(st.LastIndex))
	gauge(descCommit, float64(st.CommitIndex))
	gauge(descApplied, float64(applied))
	gauge(descSnap, float64(st.SnapshotIndex))
	gauge(descCLag, float64(sub(st.LastIndex, st.CommitIndex)))
	// Status and Applied are read a moment apart, so applied can already
	// be past the commit index we saw: clamp instead of underflowing.
	gauge(descALag, float64(sub(st.CommitIndex, applied)))
	for p, match := range st.Match {
		gauge(descFLag, float64(sub(st.LastIndex, match)), string(p))
	}
	gauge(descLogN, float64(st.LogEntries))
	gauge(descLogB, float64(st.LogBytes))
	counter(descElect, float64(st.ElectionsStarted))
	counter(descWon, float64(st.ElectionsWon))
	counter(descLChg, float64(st.LeaderChanges))
}

func (c *raftCollector) collectTransport(gauge, counter func(*prometheus.Desc, float64, ...string)) {
	if c.src.Transport == nil {
		return
	}
	for _, s := range c.src.Transport.Stats() {
		p, l := string(s.Peer), s.Lane.String()
		gauge(descQueue, float64(s.Queued), p, l)
		gauge(descInflight, float64(s.InFlight), p, l)
		counter(descRPCs, float64(s.OK), p, l, "ok")
		counter(descRPCs, float64(s.Failed), p, l, "failed")
		counter(descRPCs, float64(s.Rejected), p, l, "rejected")
		counter(descRPCs, float64(s.Expired), p, l, "expired")
	}
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func sub(a, b uint64) uint64 {
	if a < b {
		return 0
	}
	return a - b
}
