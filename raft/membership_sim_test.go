package raft

import (
	"fmt"
	"testing"
	"time"
)

// TestMembershipChurnSim adds and removes servers while proposing commands
// and crashing, partitioning and dropping messages. The simulator checks
// Election Safety, State Machine Safety, Leader Completeness and Log Matching
// as it goes; at the end the healed cluster must converge.
func TestMembershipChurnSim(t *testing.T) {
	t.Parallel()
	seeds := 200
	if testing.Short() {
		seeds = 20
	}
	changes := map[ConfOp]int{}
	leaderRemovals := 0
	for seed := range seeds {
		o := defaultSimOpts(3, uint64(seed))
		o.spares, o.preVote = 3, seed%2 == 0
		if seed%3 == 0 {
			o.snapEvery, o.chunkSize, o.maxEntries = 10, 64, 4
		}
		if seed%4 < 2 {
			o.inflight = 4
		}
		s := newSim(t, o)
		s.runFor(time.Second)
		for step := range 150 {
			switch r := s.rng.IntN(20); {
			case r < 2:
				live := s.live()
				if len(live) > 4 {
					s.crash(live[s.rng.IntN(len(live))])
				}
			case r < 5:
				for _, id := range s.ids {
					if s.cores[id] == nil {
						s.restart(id)
						break
					}
				}
			case r < 7:
				a := s.ids[s.rng.IntN(len(s.ids))]
				s.partition([]NodeID{a}, without(s.ids, a))
			case r < 10:
				s.heal()
				s.dropRate = 0
			case r < 11:
				s.dropRate = 0.2
			}
			s.propose(fmt.Sprintf("c%d", step))
			if op, self, ok := s.churn(); ok {
				changes[op]++
				if self {
					leaderRemovals++
				}
			}
			s.runFor(time.Duration(20+s.rng.IntN(200)) * time.Millisecond)
		}
		s.heal()
		s.dropRate = 0
		for _, id := range s.ids {
			if s.cores[id] == nil {
				s.restart(id)
			}
		}
		// Converged: one leader, and every member of its configuration has
		// applied a command proposed now.
		var last, term uint64
		_, ok := s.runUntil(20*time.Second, func() bool {
			leader := s.leader()
			if leader == None {
				return false
			}
			c := s.cores[leader]
			if term != c.currentTerm { // a new leader may have dropped it
				term = c.currentTerm
				last, _, _, _ = s.propose("final")
				return false
			}
			for _, m := range c.conf.Members {
				if s.cores[m.ID].lastApplied < last {
					return false
				}
			}
			return true
		})
		if !ok {
			for _, id := range s.ids {
				t.Logf("%s: %+v", id, s.cores[id].status())
			}
			t.Fatalf("seed %d: cluster did not converge", seed)
		}
		s.checkLogMatching()
	}
	t.Logf("changes: add-learner %d, promote %d, remove %d (leader removed itself %d times)",
		changes[AddLearner], changes[Promote], changes[Remove], leaderRemovals)
	for _, op := range []ConfOp{AddLearner, Promote, Remove} {
		if changes[op] < seeds {
			t.Errorf("only %d %v changes: the test is not exercising them", changes[op], op)
		}
	}
	if leaderRemovals == 0 {
		t.Error("no leader ever removed itself")
	}
}

// leader is the live leader of the highest term, or None.
func (s *sim) leader() NodeID {
	var best NodeID
	for _, id := range s.ids {
		c := s.cores[id]
		if c != nil && c.role == Leader && (best == None || c.currentTerm > s.cores[best].currentTerm) {
			best = id
		}
	}
	return best
}

// churn asks the leader for one plausible change: promote a learner, grow up
// to five voters, or shrink down to three. self reports that the leader
// removed itself.
func (s *sim) churn() (op ConfOp, self, ok bool) {
	id := s.leader()
	if id == None {
		return 0, false, false
	}
	c := s.cores[id]
	var learner, outsider NodeID
	for _, m := range c.conf.Members {
		if m.Learner {
			learner = m.ID
		}
	}
	for _, i := range s.rng.Perm(len(s.ids)) {
		if _, member := c.conf.Member(s.ids[i]); !member {
			outsider = s.ids[i]
		}
	}
	voters := c.conf.Voters()
	var ch ConfChange
	switch {
	case learner != None:
		ch = ConfChange{Op: Promote, ID: learner}
	case len(voters) < 5 && outsider != None && (len(voters) <= 3 || s.rng.IntN(2) == 0):
		ch = ConfChange{Op: AddLearner, ID: outsider}
	case len(voters) > 3:
		victim := voters[s.rng.IntN(len(voters))]
		if s.rng.IntN(3) == 0 {
			victim = id
		}
		ch = ConfChange{Op: Remove, ID: victim}
	default:
		return 0, false, false
	}
	var err error
	c.now = s.now
	before := c.confIndex
	s.observe(id, func() { _, err = c.changeMembership(ch) })
	return ch.Op, ch.Op == Remove && ch.ID == id, err == nil && c.confIndex != before
}
