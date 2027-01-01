package raft

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

// Snapshot scenarios in the simulator. Every node snapshots its applied
// commands every snapEvery entries; recordApply checks that each installed
// snapshot is exactly the committed prefix, and every other invariant in
// sim_test.go keeps running.

// load proposes n commands on the current leader, letting time pass every
// `every` proposals so they replicate (and snapshots happen) as they go.
func (s *sim) load(t *testing.T, prefix string, n, every int) {
	t.Helper()
	for i := 0; i < n; {
		if _, _, _, ok := s.propose(fmt.Sprintf("%s%d", prefix, i)); ok {
			i++
		}
		if i%every == 0 {
			s.runFor(5 * time.Millisecond)
		}
	}
}

func TestSimFollowerOffline10kEntriesCatchesUpViaInstallSnapshot(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		drop float64
	}{{"reliable", 0}, {"lossy", 0.2}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			o := defaultSimOpts(3, 7)
			o.snapEvery = 1000
			o.chunkSize = 4 << 10 // the snapshot is ~150 KB: dozens of chunks
			s := newSim(t, o)
			mustElect(t, s, s.ids, time.Second)
			s.submit(t, "warmup", 3, time.Second)

			_, _, leader, _ := s.propose("probe")
			var off NodeID
			for _, id := range s.ids {
				if id != leader {
					off = id
					break
				}
			}
			s.crash(off)
			s.load(t, "x", 10_000, 50)
			s.submit(t, "last-before-restart", 2, 2*time.Second)

			lc := s.cores[leader]
			st, _ := s.stores[off].Load()
			offLast := uint64(len(st.Entries))
			if st.Snapshot != nil {
				offLast += st.Snapshot.LastIncludedIndex
			}
			if lc.snapIndex <= offLast {
				t.Fatalf("leader snapshot %d does not cover past the follower's last entry %d: test does not exercise InstallSnapshot",
					lc.snapIndex, offLast)
			}
			if lc.lastIndex()-lc.snapIndex > uint64(o.snapEvery)+100 {
				t.Fatalf("leader log holds %d entries after compaction", lc.lastIndex()-lc.snapIndex)
			}

			s.dropRate = tc.drop
			s.restart(off)
			if _, ok := s.runUntil(30*time.Second, func() bool {
				return s.cores[off].lastApplied >= s.cores[leader].commitIndex && s.converged()
			}); !ok {
				t.Fatalf("follower did not catch up: applied %d, leader commit %d", s.cores[off].lastApplied, s.cores[leader].commitIndex)
			}
			s.dropRate = 0
			if s.installs[off] == 0 {
				t.Fatal("follower caught up without InstallSnapshot")
			}
			if got := s.appliedCommands(off); !slices.Contains(got, "x9999") || !slices.Contains(got, "x0") {
				t.Fatal("follower state is missing commands")
			}
			// And keeps replicating normally afterwards.
			s.submit(t, "after", 3, 2*time.Second)
			if _, ok := s.runUntil(time.Second, s.converged); !ok {
				t.Fatal("did not converge after catch-up")
			}
			s.checkLogMatching()
		})
	}
}

// Frequent snapshots and tiny chunks under leader crashes, restarts and
// delays: snapshots race elections, transfers are abandoned mid-way and
// restarted, followers restart mid-transfer. Safety is checked after every
// event; at the end all nodes must agree.
func TestSimSnapshotsUnderChaos(t *testing.T) {
	t.Parallel()
	forEachSimCase(t, 15, func(t *testing.T, o simOpts) {
		o.snapEvery = 5
		o.chunkSize = 16
		s := newSim(t, o)
		s.minDelay, s.maxDelay = time.Millisecond, 20*time.Millisecond
		next := 0
		for range 80 {
			for range 1 + s.rng.IntN(4) {
				if _, _, _, ok := s.propose(fmt.Sprintf("x%d", next)); ok {
					next++
				}
			}
			s.runFor(time.Duration(s.rng.IntN(60)) * time.Millisecond)
			switch r := s.rng.IntN(10); {
			case r < 2 && len(s.live()) > o.n/2+1:
				live := s.live()
				s.crash(live[s.rng.IntN(len(live))])
			case r < 5:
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
		if _, ok := s.runUntil(5*time.Second, s.converged); !ok {
			t.Fatal("did not converge")
		}
		s.checkLogMatching()
	})
}

// A snapshot can only cover what the state machine has applied.
func TestSnapshotBeyondAppliedIsRejected(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "a", []NodeID{"a"}, false)
	if err := c.takeSnapshot(1, nil); err == nil {
		t.Fatal("snapshot of an unapplied index accepted")
	}
	if err := c.takeSnapshot(0, nil); err != nil {
		t.Fatalf("snapshot at 0 (nothing): %v", err)
	}
}

// Chunk protocol on the receiver: duplicates, gaps, a foreign middle chunk
// and a restart are answered with the offset to continue from.
func TestInstallSnapshotChunkOffsets(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "b", []NodeID{"a", "b", "c"}, false)
	chunk := func(off uint64, data string, done bool) *InstallSnapshotReply {
		return c.handleInstallSnapshot(&InstallSnapshotArgs{
			Term: 1, LeaderID: "a", LastIncludedIndex: 10, LastIncludedTerm: 1,
			Offset: off, Data: []byte(data), Done: done,
		})
	}
	expect := func(r *InstallSnapshotReply, next uint64, installed bool) {
		t.Helper()
		if r.NextOffset != next || r.Installed != installed {
			t.Fatalf("reply %+v, want next %d installed %v", r, next, installed)
		}
	}
	expect(chunk(4, "efgh", false), 0, false) // middle chunk, nothing in progress
	expect(chunk(0, "abcd", false), 4, false)
	expect(chunk(0, "abcd", false), 4, false) // duplicate first chunk restarts, same result
	expect(chunk(8, "ijkl", false), 4, false) // gap
	expect(chunk(4, "efgh", false), 8, false)
	expect(chunk(4, "efgh", false), 8, false) // duplicate
	if c.lastApplied != 0 || c.snapIndex != 0 {
		t.Fatal("partial snapshot took effect")
	}
	expect(chunk(8, "ij", true), 10, true)
	if c.snapIndex != 10 || c.commitIndex != 10 || c.lastApplied != 10 || c.lastIndex() != 10 {
		t.Fatalf("after install: snap %d commit %d applied %d last %d", c.snapIndex, c.commitIndex, c.lastApplied, c.lastIndex())
	}
	a := c.takeApplies()
	if len(a) != 1 || a[0].Kind != ApplySnapshot || string(a[0].Snapshot) != "abcdefghij" {
		t.Fatalf("applies %+v", a)
	}
	st, _ := c.store.Load()
	if st.Snapshot == nil || string(st.Snapshot.Data) != "abcdefghij" {
		t.Fatal("snapshot not durable")
	}
	// A retransmitted last chunk after install: already covered.
	expect(chunk(8, "ij", true), 0, true)
	if len(c.takeApplies()) != 0 {
		t.Fatal("re-installed an already covered snapshot")
	}
}

// Fig13/InstallSnapshot.6: a follower whose log extends past the snapshot
// with a matching entry keeps the suffix.
func TestInstallSnapshotKeepsMatchingSuffix(t *testing.T) {
	t.Parallel()
	es := make([]LogEntry, 12)
	for i := range es {
		es[i] = LogEntry{Index: uint64(i + 1), Term: 1}
	}
	c := newTestCore(t, "b", []NodeID{"a", "b", "c"}, false, es...)
	r := c.handleInstallSnapshot(&InstallSnapshotArgs{Term: 1, LeaderID: "a", LastIncludedIndex: 10, LastIncludedTerm: 1, Data: []byte("s"), Done: true})
	if !r.Installed || c.snapIndex != 10 || c.lastIndex() != 12 || c.entry(11).Index != 11 {
		t.Fatalf("reply %+v: snap %d last %d", r, c.snapIndex, c.lastIndex())
	}
	st, _ := c.store.Load()
	if len(st.Entries) != 2 || st.Entries[0].Index != 11 {
		t.Fatalf("stored entries %+v", st.Entries)
	}
	// Rule 7: a conflicting term at the snapshot index discards the log.
	c2 := newTestCore(t, "b", []NodeID{"a", "b", "c"}, false, es...)
	c2.handleInstallSnapshot(&InstallSnapshotArgs{Term: 2, LeaderID: "a", LastIncludedIndex: 10, LastIncludedTerm: 2, Data: []byte("s"), Done: true})
	if c2.lastIndex() != 10 || len(c2.log) != 0 {
		t.Fatalf("conflicting log kept: last %d", c2.lastIndex())
	}
}

// deliverSnapshot runs leader's outbox against follower `to` until quiet,
// returning the LastIncludedIndex of every chunk sent.
func deliverSnapshot(leader, follower testCore, to NodeID) []uint64 {
	var sent []uint64
	for range 1000 {
		out := leader.takeOutbox()
		if len(out) == 0 {
			return sent
		}
		for _, m := range out {
			if m.to != to {
				continue
			}
			switch {
			case m.is != nil:
				sent = append(sent, m.is.LastIncludedIndex)
				leader.handleInstallSnapshotReply(to, m.is, follower.handleInstallSnapshot(m.is.Clone()))
			case m.ae != nil:
				leader.handleAppendEntriesReply(to, m.ae, follower.handleAppendEntries(m.ae.Clone()))
			}
			follower.takeOutbox()
		}
	}
	return sent
}

// A leader that compacts again while a transfer is in progress finishes
// sending the snapshot it started with (restarting would starve a follower
// whose transfer outlasts the snapshot interval), then sends the newer one.
func TestSnapshotTransferSurvivesNewerSnapshot(t *testing.T) {
	t.Parallel()
	m := newManualNet(t, three)
	if !m.elect("a", "b") {
		t.Fatal("a not elected")
	}
	a, c := m.cores["a"], m.cores["c"]
	a.cfg.SnapshotChunkSize = 4
	commit := func(n int) uint64 {
		for i := range n {
			a.propose(fmt.Appendf(nil, "x%d", i))
		}
		m.replicate("a", 0, "b")
		m.replicate("a", 0, "b")
		a.takeApplies()
		return a.lastApplied
	}
	s1 := commit(5)
	if err := a.takeSnapshot(s1, []byte("snapshot-one-0123456789")); err != nil {
		t.Fatal(err)
	}
	// c starts receiving snapshot one; deliver just two chunks.
	a.now = a.now.Add(a.cfg.RPCTimeout)
	a.sendAppend("c")
	for range 2 {
		for _, msg := range a.takeOutbox() {
			if msg.to == "c" && msg.is != nil {
				a.handleInstallSnapshotReply("c", msg.is, c.handleInstallSnapshot(msg.is.Clone()))
			}
		}
	}
	// Meanwhile a compacts again.
	s2 := commit(5)
	if err := a.takeSnapshot(s2, []byte("snapshot-two-0123456789")); err != nil {
		t.Fatal(err)
	}
	if s2 <= s1 {
		t.Fatalf("second snapshot %d not newer than %d", s2, s1)
	}
	// replicate() drained a's outbox, dropping the chunk in flight to c:
	// it is retransmitted once presumed lost.
	a.now = a.now.Add(a.cfg.RPCTimeout)
	a.sendAppend("c")
	sent := deliverSnapshot(a, c, "c")
	if len(sent) == 0 || sent[0] != s1 {
		t.Fatalf("after the new snapshot, chunks went out for %v; want the transfer of %d to continue", sent, s1)
	}
	// It finished one, then (its next entry being compacted too) got two.
	if c.snapIndex != s2 || !slices.Contains(sent, s2) {
		t.Fatalf("c ended at snapshot %d via %v, want %d after %d", c.snapIndex, sent, s2, s1)
	}
}

// Chunks from different leaders never mix into one snapshot: a new
// leader's middle chunk makes the follower ask for offset 0.
func TestInstallSnapshotChunksDoNotMixAcrossLeaders(t *testing.T) {
	t.Parallel()
	c := newTestCore(t, "b", []NodeID{"a", "b", "c"}, false)
	r := c.handleInstallSnapshot(&InstallSnapshotArgs{Term: 1, LeaderID: "a", LastIncludedIndex: 10, LastIncludedTerm: 1, Data: []byte("abcd")})
	if r.NextOffset != 4 {
		t.Fatalf("first chunk: %+v", r)
	}
	r = c.handleInstallSnapshot(&InstallSnapshotArgs{Term: 2, LeaderID: "c", LastIncludedIndex: 10, LastIncludedTerm: 1, Offset: 4, Data: []byte("efgh"), Done: true})
	if r.NextOffset != 0 || r.Installed || c.snapIndex != 0 {
		t.Fatalf("new leader's middle chunk was appended to the old leader's: %+v, snapIndex %d", r, c.snapIndex)
	}
}
