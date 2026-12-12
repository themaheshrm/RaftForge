package raft

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// Replication scenarios in the deterministic simulator. Every event is
// checked against Election Safety, Log Matching, Leader Completeness and
// State Machine Safety (see sim_test.go), so these tests assert liveness
// and the specific scenario; safety is checked throughout.

// submit proposes cmd until it is applied by `quorum` live nodes, retrying
// across leader changes. Without client sessions (Phase 5) a retried
// command may be committed twice; callers that care check exact sequences
// only on fault-free runs.
func (s *sim) submit(t *testing.T, cmd string, quorum int, within time.Duration) {
	t.Helper()
	deadline := s.now.Add(within)
	for s.now.Before(deadline) {
		if _, _, _, ok := s.propose(cmd); ok {
			_, done := s.runUntil(300*time.Millisecond, func() bool { return s.appliedOn(cmd) >= quorum })
			if done {
				return
			}
		} else {
			s.runFor(20 * time.Millisecond)
		}
	}
	t.Fatalf("command %q not applied on %d nodes within %v", cmd, quorum, within)
}

func (s *sim) appliedOn(cmd string) int {
	n := 0
	for _, id := range s.live() {
		if slices.Contains(s.appliedCommands(id), cmd) {
			n++
		}
	}
	return n
}

// converged reports whether every live node has applied the same sequence.
func (s *sim) converged() bool {
	live := s.live()
	want := s.appliedCommands(live[0])
	for _, id := range live[1:] {
		if !slices.Equal(s.appliedCommands(id), want) {
			return false
		}
	}
	return true
}

func cmds(prefix string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fmt.Sprintf("%s%d", prefix, i)
	}
	return out
}

func TestSimBasicAgreement(t *testing.T) {
	t.Parallel()
	forEachSimCase(t, 30, func(t *testing.T, o simOpts) {
		s := newSim(t, o)
		mustElect(t, s, s.ids, time.Second)
		want := cmds("c", 20)
		var lastIdx uint64
		for _, cmd := range want {
			idx, _, _, ok := s.propose(cmd)
			if !ok || idx <= lastIdx {
				t.Fatalf("propose %q: index %d (ok=%v) after %d", cmd, idx, ok, lastIdx)
			}
			lastIdx = idx
			s.runFor(5 * time.Millisecond)
		}
		allApplied := func() bool { return s.converged() && len(s.appliedCommands(s.ids[0])) == len(want) }
		if _, ok := s.runUntil(2*time.Second, allApplied); !ok || !slices.Equal(s.appliedCommands(s.ids[0]), want) {
			t.Fatalf("not every node applied %v in order: %v", want, s.appliedCommands(s.ids[0]))
		}
	})
}

func TestSimFollowerDownThenCatchesUp(t *testing.T) {
	t.Parallel()
	for _, how := range []string{"crash", "partition"} {
		t.Run(how, func(t *testing.T) {
			t.Parallel()
			forEachSimCase(t, 30, func(t *testing.T, o simOpts) {
				s := newSim(t, o)
				l, _ := mustElect(t, s, s.ids, time.Second)
				f := without(s.ids, l)[0]
				if how == "crash" {
					s.crash(f)
				} else {
					s.partition([]NodeID{f}, without(s.ids, f))
				}
				want := cmds("c", 30)
				for _, cmd := range want {
					s.submit(t, cmd, o.n-1, 2*time.Second)
				}
				if how == "crash" {
					s.restart(f) // comes back with only its persisted log
				} else {
					s.heal()
				}
				if _, ok := s.runUntil(3*time.Second, func() bool {
					return s.converged() && len(s.appliedCommands(f)) == len(want)
				}); !ok {
					t.Fatalf("%s did not catch up: has %d of %d", f, len(s.appliedCommands(f)), len(want))
				}
				if !slices.Equal(s.appliedCommands(f), want) {
					t.Fatalf("%s applied %v", f, s.appliedCommands(f))
				}
			})
		})
	}
}

// A leader accepts entries it cannot commit (it is cut off), crashes, and
// the new leader's entries overwrite them everywhere.
func TestSimUncommittedEntriesOverwritten(t *testing.T) {
	t.Parallel()
	forEachSimCase(t, 30, func(t *testing.T, o simOpts) {
		s := newSim(t, o)
		old, _ := mustElect(t, s, s.ids, time.Second)
		s.submit(t, "committed", o.n, time.Second)

		// Cut the leader off and give it entries nobody else will see.
		rest := without(s.ids, old)
		s.partition([]NodeID{old}, rest)
		var lost []uint64
		for _, cmd := range cmds("lost", 3) {
			idx, _, _, ok := s.propose(cmd)
			if !ok {
				t.Fatal("isolated old leader refused a proposal")
			}
			lost = append(lost, idx)
		}
		if s.cores[old].commitIndex >= lost[0] {
			t.Fatal("isolated leader committed entries without a majority")
		}
		s.crash(old)

		// The rest elect a new leader and commit new entries at those indexes.
		mustElect(t, s, rest, time.Second)
		for _, cmd := range cmds("new", 5) {
			s.submit(t, cmd, len(rest), 2*time.Second)
		}
		s.heal()
		s.restart(old)
		if _, ok := s.runUntil(3*time.Second, func() bool {
			return s.converged() && len(s.appliedCommands(old)) == 6
		}); !ok {
			t.Fatalf("old leader did not converge: %v", s.appliedCommands(old))
		}
		got := s.appliedCommands(old)
		if want := append([]string{"committed"}, cmds("new", 5)...); !slices.Equal(got, want) {
			t.Fatalf("applied %v, want %v", got, want)
		}
		// Its uncommitted entries were truncated and replaced.
		for _, idx := range lost {
			if e := s.cores[old].entry(idx); string(e.Data) == fmt.Sprintf("lost%d", idx-lost[0]) {
				t.Fatalf("old leader still holds its uncommitted entry at %d", idx)
			}
		}
	})
}

// 10% loss per leg and 1–30ms delays (so messages reorder): every command
// is eventually applied, identically, everywhere.
func TestSimUnreliableNetworkConverges(t *testing.T) {
	t.Parallel()
	forEachSimCase(t, 20, func(t *testing.T, o simOpts) {
		s := newSim(t, o)
		s.dropRate = 0.1
		s.minDelay, s.maxDelay = time.Millisecond, 30*time.Millisecond
		want := cmds("c", 30)
		for _, cmd := range want {
			s.submit(t, cmd, o.n, 5*time.Second)
		}
		s.dropRate = 0
		if _, ok := s.runUntil(3*time.Second, s.converged); !ok {
			t.Fatal("did not converge after the network recovered")
		}
		for _, cmd := range want {
			if !slices.Contains(s.appliedCommands(s.ids[0]), cmd) {
				t.Fatalf("%q never applied", cmd)
			}
		}
	})
}

// Figure 8 under randomized faults (cf. MIT 6.5840's Figure8Unreliable):
// leaders keep crashing right after accepting entries, terms churn, and
// old-term entries are left scattered over minorities — the setting in
// which committing by replica count goes wrong. The simulator's State
// Machine Safety and Leader Completeness checks run after every event.
func TestSimFigure8Chaos(t *testing.T) {
	t.Parallel()
	forEachSimCase(t, 30, func(t *testing.T, o simOpts) {
		s := newSim(t, o)
		s.minDelay, s.maxDelay = time.Millisecond, 20*time.Millisecond
		next := 0
		for range 60 {
			if _, _, l, ok := s.propose(fmt.Sprintf("x%d", next)); ok {
				next++
				// Usually crash the leader soon after it appended.
				if s.rng.IntN(1000) < 600 {
					s.runFor(time.Duration(s.rng.IntN(13)) * time.Millisecond)
					s.crash(l)
				}
			}
			s.runFor(time.Duration(s.rng.IntN(60)) * time.Millisecond)
			// Keep a majority alive.
			if len(s.live()) <= o.n/2 {
				for _, id := range s.ids {
					if s.cores[id] == nil {
						s.restart(id)
						break
					}
				}
			}
			if s.rng.IntN(4) == 0 {
				for _, id := range s.ids {
					if s.cores[id] == nil {
						s.restart(id)
						break
					}
				}
			}
		}
		for _, id := range s.ids {
			if s.cores[id] == nil {
				s.restart(id)
			}
		}
		s.minDelay, s.maxDelay = time.Millisecond, 5*time.Millisecond
		s.submit(t, "final", o.n, 5*time.Second)
		if _, ok := s.runUntil(2*time.Second, s.converged); !ok {
			t.Fatal("did not converge")
		}
		s.checkLogMatching()
	})
}
