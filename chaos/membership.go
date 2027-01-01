package chaos

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/themaheshrm/RaftForge/raft"
)

// Membership churn (Scenario.Membership) adds and removes servers while the
// nemesis does its worst, so that changes happen in the middle of partitions,
// crashes and elections. It runs beside the nemesis rather than as one of its
// faults, which are applied one at a time.
//
// The cluster starts with Scenario.Nodes voters and Spares more servers that
// are running but not members. A removed server keeps running (and keeps its
// storage), so it also tests that it cannot disrupt the cluster, and it can
// be added again later.

// FaultMember is one committed membership change in the fault log.
const FaultMember Fault = "member"

// Spares is how many non-members a membership scenario starts with.
const Spares = 2

// minVoters keeps a majority able to lose a server.
const minVoters = 3

// Reconfigurable is a Cluster whose membership can change.
type Reconfigurable interface {
	Cluster
	// Configuration is the membership as running node id sees it.
	Configuration(id string) ([]raft.Member, bool)
	// ChangeMembership asks node id, which must be the leader, to make ch,
	// and waits for it to commit.
	ChangeMembership(ctx context.Context, id string, ch raft.ConfChange) error
}

// runMembership makes changes until ctx is done and returns those that
// committed.
func runMembership(ctx context.Context, c Reconfigurable, rnd *rand.Rand, h *History) []FaultEvent {
	var log []FaultEvent
	for {
		sleep(ctx, 20*time.Millisecond+time.Duration(rnd.Int64N(int64(130*time.Millisecond))))
		if ctx.Err() != nil {
			return log
		}
		actx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		leader, ok := c.Leader(actx)
		if ok {
			if conf, ok := c.Configuration(leader); ok {
				if ch, ok := nextChange(conf, c.Nodes(), leader, rnd); ok && c.ChangeMembership(actx, leader, ch) == nil {
					log = append(log, FaultEvent{At: time.Duration(h.Now()), Fault: FaultMember, Detail: ch.Op.String() + " " + string(ch.ID)})
				}
			}
		}
		cancel()
	}
}

// nextChange picks a plausible change: promote a learner if there is one;
// otherwise grow while there are servers outside, or shrink while more than
// minVoters vote. One removal in three is the leader's own.
func nextChange(conf []raft.Member, nodes []string, leader string, rnd *rand.Rand) (raft.ConfChange, bool) {
	member := map[raft.NodeID]bool{}
	var voters []raft.NodeID
	for _, m := range conf {
		member[m.ID] = true
		if m.Learner {
			return raft.ConfChange{Op: raft.Promote, ID: m.ID}, true
		}
		voters = append(voters, m.ID)
	}
	var outside []raft.NodeID
	for _, id := range nodes {
		if !member[raft.NodeID(id)] {
			outside = append(outside, raft.NodeID(id))
		}
	}
	switch {
	case len(outside) > 0 && (len(voters) <= minVoters || rnd.IntN(2) == 0):
		return raft.ConfChange{Op: raft.AddLearner, ID: outside[rnd.IntN(len(outside))]}, true
	case len(voters) > minVoters:
		victim := voters[rnd.IntN(len(voters))]
		if rnd.IntN(3) == 0 {
			victim = raft.NodeID(leader)
		}
		return raft.ConfChange{Op: raft.Remove, ID: victim}, true
	}
	return raft.ConfChange{}, false
}
