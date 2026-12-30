package raft

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// Simulator tests run in virtual time with the paper's timeouts
// (150–300ms election, 50ms heartbeat). Each (size, preVote, seed) case is
// an exact replay, so these cannot flake: a failure names a seed that fails
// every time.

const simSeeds = 100

func forEachSimCase(t *testing.T, seeds int, f func(t *testing.T, o simOpts)) {
	for _, n := range []int{3, 5} {
		for _, pv := range []bool{false, true} {
			// Pipelined runs cap entries per message so the window fills.
			for _, inflight := range []int{1, 4} {
				t.Run(fmt.Sprintf("n=%d/preVote=%v/inflight=%d", n, pv, inflight), func(t *testing.T) {
					t.Parallel()
					for seed := range uint64(seeds) {
						o := defaultSimOpts(n, seed)
						o.preVote, o.inflight = pv, inflight
						if inflight > 1 {
							o.maxEntries = 2
						}
						f(t, o)
						if t.Failed() {
							t.Fatalf("failed with seed %d", seed)
						}
					}
				})
			}
		}
	}
}

func mustElect(t *testing.T, s *sim, among []NodeID, within time.Duration) (NodeID, uint64) {
	t.Helper()
	var l NodeID
	var term uint64
	_, ok := s.runUntil(within, func() bool {
		var ok bool
		l, term, ok = s.stableLeader(among)
		return ok
	})
	if !ok {
		t.Fatalf("no stable leader among %v within %v", among, within)
	}
	return l, term
}

// Exactly one leader within 1s, and it stays leader (heartbeats suppress
// further elections) for the next 3s.
func TestSimElectsExactlyOneLeaderWithin1s(t *testing.T) {
	t.Parallel()
	forEachSimCase(t, simSeeds, func(t *testing.T, o simOpts) {
		s := newSim(t, o)
		l, term := mustElect(t, s, s.ids, time.Second)
		t0 := s.now
		s.runFor(3 * time.Second)
		if l2, term2, ok := s.stableLeader(s.ids); !ok || l2 != l || term2 != term {
			t.Fatalf("leader changed: %s@%d -> %s@%d (stable=%v)", l, term, l2, term2, ok)
		}
		if e := s.electionsAfter(t0); len(e) != 0 {
			t.Fatalf("elections while a healthy leader exists: %+v", e)
		}
	})
}

// Leader crash: the survivors elect a new leader, in a higher term, within 1s.
func TestSimLeaderCrashElectsNewLeader(t *testing.T) {
	t.Parallel()
	forEachSimCase(t, simSeeds, func(t *testing.T, o simOpts) {
		s := newSim(t, o)
		old, oldTerm := mustElect(t, s, s.ids, time.Second)
		s.crash(old)
		rest := without(s.ids, old)
		l, term := mustElect(t, s, rest, time.Second)
		if l == old || term <= oldTerm {
			t.Fatalf("new leader %s@%d, old %s@%d", l, term, old, oldTerm)
		}
		// The old leader restarts as a follower and joins the new term.
		s.restart(old)
		if l2, term2 := mustElect(t, s, s.ids, time.Second); l2 != l || term2 != term {
			t.Fatalf("restart of old leader disrupted the cluster: %s@%d -> %s@%d", l, term, l2, term2)
		}
	})
}

// A minority partition never elects a leader, whether or not it contains
// the old leader; the majority keeps or elects one.
func TestSimMinorityPartitionNeverElects(t *testing.T) {
	t.Parallel()
	for _, withLeader := range []bool{false, true} {
		t.Run(fmt.Sprintf("minorityHasLeader=%v", withLeader), func(t *testing.T) {
			t.Parallel()
			forEachSimCase(t, simSeeds/2, func(t *testing.T, o simOpts) {
				s := newSim(t, o)
				l, term := mustElect(t, s, s.ids, time.Second)

				// Minority of size floor((n-1)/2).
				followers := without(s.ids, l)
				minority := followers[:(o.n-1)/2]
				if withLeader {
					minority = append([]NodeID{l}, followers[:(o.n-1)/2-1]...)
				}
				majority := without(s.ids, minority...)
				s.partition(minority, majority)
				t0 := s.now
				s.runFor(5 * time.Second)

				for _, e := range s.electionsAfter(t0) {
					if slices.Contains(minority, e.id) {
						t.Fatalf("minority node %s elected in term %d", e.id, e.term)
					}
				}
				ml, mterm, ok := s.stableLeader(majority)
				if !ok {
					t.Fatalf("majority %v has no stable leader", majority)
				}
				if withLeader && mterm <= term {
					t.Fatalf("majority leader %s@%d not in a newer term than %d", ml, mterm, term)
				}
				if !withLeader && (ml != l || mterm != term) {
					t.Fatalf("majority leader changed without cause: %s@%d -> %s@%d", l, term, ml, mterm)
				}
				// Heal: everyone converges on one leader. Only with PreVote is
				// that guaranteed to be the majority's leader: without it the
				// minority inflated its terms (see TestSimRejoinAfterPartition).
				s.heal()
				l2, _ := mustElect(t, s, s.ids, time.Second)
				if o.preVote && l2 != ml {
					t.Fatalf("heal with PreVote changed leader %s -> %s", ml, l2)
				}
			})
		})
	}
}

// The PreVote claim, demonstrated both ways. A follower is isolated for 5s
// (≈ 20 election timeouts), then rejoins.
//
//   - With PreVote it never gets a majority of pre-votes, so it never
//     increments its term. On rejoin its term is <= the leader's, the
//     leader's next heartbeat makes it a follower again, and NOTHING else
//     changes: same leader, same term, zero elections.
//   - Without PreVote it starts ~20 real elections, each bumping its term.
//     On rejoin its higher term (in a RequestVote, or in its reply to a
//     heartbeat) forces the healthy leader to step down (Fig2/AllServers.2),
//     and the whole cluster jumps to the inflated term.
func TestSimRejoinAfterPartition(t *testing.T) {
	t.Parallel()
	for _, pv := range []bool{true, false} {
		t.Run(fmt.Sprintf("preVote=%v", pv), func(t *testing.T) {
			t.Parallel()
			for _, n := range []int{3, 5} {
				for seed := range uint64(simSeeds) {
					o := defaultSimOpts(n, seed)
					o.preVote = pv
					s := newSim(t, o)
					l, term := mustElect(t, s, s.ids, time.Second)
					f := without(s.ids, l)[0]
					s.partition([]NodeID{f}, without(s.ids, f))
					t0 := s.now
					s.runFor(5 * time.Second)
					isolatedTerm := s.cores[f].currentTerm

					s.heal()
					tHeal := s.now
					l2, term2 := mustElect(t, s, s.ids, time.Second)

					if pv {
						if isolatedTerm != term {
							t.Fatalf("n=%d seed=%d: isolated node's term moved %d -> %d with PreVote", n, seed, term, isolatedTerm)
						}
						if l2 != l || term2 != term {
							t.Fatalf("n=%d seed=%d: rejoin disrupted the leader: %s@%d -> %s@%d", n, seed, l, term, l2, term2)
						}
						if e := s.electionsAfter(t0); len(e) != 0 {
							t.Fatalf("n=%d seed=%d: elections with PreVote: %+v", n, seed, e)
						}
					} else {
						if isolatedTerm < term+10 {
							t.Fatalf("n=%d seed=%d: isolated term only %d -> %d; expected inflation", n, seed, term, isolatedTerm)
						}
						if term2 < isolatedTerm || len(s.electionsAfter(tHeal)) == 0 {
							t.Fatalf("n=%d seed=%d: expected disruption to term >= %d, got %s@%d", n, seed, isolatedTerm, l2, term2)
						}
					}
					if t.Failed() {
						return
					}
				}
			}
		})
	}
}

// Randomized chaos: crashes, restarts, random partitions, drops and long
// delays for 10s of virtual time. Safety invariants are checked after every
// event by the simulator. Afterwards all faults are removed and the cluster
// must recover a leader (liveness).
func TestSimSafetyUnderChaos(t *testing.T) {
	t.Parallel()
	forEachSimCase(t, simSeeds/2, func(t *testing.T, o simOpts) {
		s := newSim(t, o)
		end := s.now.Add(10 * time.Second)
		for s.now.Before(end) {
			s.runFor(time.Duration(50+s.rng.IntN(400)) * time.Millisecond)
			switch s.rng.IntN(6) {
			case 0: // crash a random live node, keep at least one alive
				if live := s.live(); len(live) > 1 {
					s.crash(live[s.rng.IntN(len(live))])
				}
			case 1: // restart a random crashed node
				for _, id := range s.ids {
					if s.cores[id] == nil {
						s.restart(id)
						break
					}
				}
			case 2: // random two-way split
				perm := slices.Clone(s.ids)
				s.rng.Shuffle(len(perm), func(i, j int) { perm[i], perm[j] = perm[j], perm[i] })
				k := 1 + s.rng.IntN(len(perm)-1)
				s.partition(perm[:k], perm[k:])
			case 3:
				s.heal()
			case 4:
				s.dropRate = s.rng.Float64() * 0.3
			case 5:
				s.minDelay, s.maxDelay = time.Millisecond, time.Duration(1+s.rng.IntN(60))*time.Millisecond
			}
		}
		// Remove every fault; a leader must emerge.
		s.heal()
		s.dropRate, s.minDelay, s.maxDelay = 0, time.Millisecond, 5*time.Millisecond
		for _, id := range s.ids {
			if s.cores[id] == nil {
				s.restart(id)
			}
		}
		mustElect(t, s, s.ids, 3*time.Second)
	})
}

// Same seed => identical history. This is what makes a failing seed useful.
func TestSimIsDeterministic(t *testing.T) {
	t.Parallel()
	run := func() string {
		o := defaultSimOpts(5, 42)
		o.preVote = true
		s := newSim(t, o)
		s.dropRate = 0.2
		s.runFor(2 * time.Second)
		s.crash(s.ids[0])
		s.partition(s.ids[:2], s.ids[2:])
		s.runFor(2 * time.Second)
		return fmt.Sprint(s.elections, s.maxTerm(s.ids))
	}
	if a, b := run(), run(); a != b {
		t.Fatalf("same seed, different histories:\n%s\n%s", a, b)
	}
}
