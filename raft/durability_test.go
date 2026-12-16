package raft

import "testing"

// What breaks if votedFor is not durable (Phase 3).
//
// Figure 2 lists votedFor as persistent state: "updated on stable storage
// before responding to RPCs". Suppose a node's vote can be lost in a
// crash: it replied "granted" before the vote reached disk, or it fsynced
// currentTerm but not votedFor. Then it restarts in the same term with
// votedFor = null and can vote again, for a different candidate.
//
// The script, with servers a, b, c:
//
//  1. a campaigns in term 1; b votes for a. a is leader of term 1 (a+b).
//  2. b crashes and restarts having forgotten its vote (term 1, null).
//  3. c campaigns in term 1; b votes again, for c. c is ALSO leader of
//     term 1 (c+b): Election Safety is broken.
//  4. Each leader takes a different client command at index 2, term 1,
//     and replicates it to b. b accepts a's. When c's arrives, b sees an
//     entry with the same index and term and treats it as identical
//     (Log Matching assumes one leader per term), so it says yes to c too.
//  5. a and c have each committed a DIFFERENT command at index 2:
//     State Machine Safety is broken, and nothing in the protocol can
//     ever detect it, because both entries carry the same (index, term).
//
// The control run keeps b's vote across the restart; c then cannot win.
func TestLostVoteElectsTwoLeadersInOneTerm(t *testing.T) {
	t.Parallel()
	for _, forget := range []bool{true, false} {
		name := "votedFor durable"
		if forget {
			name = "votedFor lost in crash"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			a := newTestCore(t, "a", three, false)
			b := newTestCore(t, "b", three, false)
			c := newTestCore(t, "c", three, false)
			cores := map[NodeID]testCore{"a": a, "b": b, "c": c}

			// deliver runs from's outbox against peer `to` only; with
			// votesOnly it drops AppendEntries (the election step).
			deliver := func(from testCore, to NodeID, votesOnly bool) {
				for range 10 {
					out := from.takeOutbox()
					if len(out) == 0 {
						return
					}
					for _, m := range out {
						if m.to != to || votesOnly && m.ae != nil {
							continue
						}
						peer := cores[m.to]
						switch {
						case m.rv != nil:
							from.handleRequestVoteReply(m.to, m.rv, peer.handleRequestVote(m.rv))
						case m.ae != nil:
							from.handleAppendEntriesReply(m.to, m.ae, peer.handleAppendEntries(m.ae))
						}
						peer.takeOutbox()
					}
				}
			}

			// 1. a wins term 1 with b's vote.
			a.startElection()
			deliver(a, "b", true)
			if a.role != Leader || a.currentTerm != 1 {
				t.Fatalf("a: %v@%d, want leader of term 1", a.role, a.currentTerm)
			}

			// 2. b crashes and restarts.
			st, _ := b.store.Load()
			if forget {
				st.HardState.VotedFor = None // the vote never reached disk
			}
			b = testCore{newCore(b.cfg, st, b.now), b.store}
			cores["b"] = b

			// 3. c campaigns in the same term 1 (it never heard of a).
			c.startElection()
			deliver(c, "b", true)
			if !forget {
				if c.role == Leader {
					t.Fatal("c won term 1 although b's vote for a was durable")
				}
				return
			}
			if c.role != Leader || c.currentTerm != 1 {
				t.Fatalf("c: %v@%d, expected the double vote to elect it", c.role, c.currentTerm)
			}
			t.Logf("Election Safety violated: a and c are both leaders of term %d", a.currentTerm)

			// 4–5. Each commits its own command at index 2 via b. The
			// AppendEntries dropped above are presumed lost after
			// RPCTimeout (flow control), so let that pass first.
			a.now = a.now.Add(a.cfg.RPCTimeout)
			c.now = c.now.Add(c.cfg.RPCTimeout)
			ia, _, _ := a.propose([]byte("from-a"))
			deliver(a, "b", false)
			ic, _, _ := c.propose([]byte("from-c"))
			deliver(c, "b", false)
			if ia != 2 || ic != 2 {
				t.Fatalf("proposals at %d and %d, want both at 2", ia, ic)
			}
			if a.commitIndex < 2 || c.commitIndex < 2 {
				t.Fatalf("commitIndex a=%d c=%d, want both >= 2", a.commitIndex, c.commitIndex)
			}
			ea, ec := a.entry(2), c.entry(2)
			if ea.Term != ec.Term || string(ea.Data) == string(ec.Data) {
				t.Fatalf("index 2: a has %q@%d, c has %q@%d", ea.Data, ea.Term, ec.Data, ec.Term)
			}
			t.Logf("State Machine Safety violated: index 2 term %d committed as %q by a and %q by c", ea.Term, ea.Data, ec.Data)
		})
	}
}
