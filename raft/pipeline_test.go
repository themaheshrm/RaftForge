package raft

import "testing"

// pipelined returns an elected leader "a" with a window of 3 one-entry
// messages, both followers replicating and nothing in flight.
func pipelined(t *testing.T) (m *manualNet, a, b testCore) {
	t.Helper()
	m = newManualNet(t, three)
	for _, id := range three {
		c := m.cores[id]
		c.cfg.MaxInflightAppends, c.cfg.MaxEntriesPerAppend = 3, 1
	}
	if !m.elect("a", "b", "c") {
		t.Fatal("a not elected")
	}
	a, b = m.cores["a"], m.cores["b"]
	a.now = a.now.Add(a.cfg.RPCTimeout) // the dropped first heartbeat is presumed lost
	m.replicate("a", 0, "b", "c")
	return m, a, b
}

func propose(a testCore, cmds ...string) []*AppendEntriesArgs {
	for _, c := range cmds {
		a.propose([]byte(c))
	}
	return appendsTo(a.takeOutbox(), "b")
}

func TestPipelineSendsUpToTheWindow(t *testing.T) {
	t.Parallel()
	_, a, b := pipelined(t)
	sent := propose(a, "x1", "x2", "x3", "x4", "x5")
	if len(sent) != 3 {
		t.Fatalf("sent %d messages without a reply, want the window of 3", len(sent))
	}
	for i, m := range sent {
		if want := sent[0].PrevLogIndex + uint64(i); m.PrevLogIndex != want {
			t.Fatalf("message %d starts after %d, want %d", i, m.PrevLogIndex, want)
		}
	}
	// One reply frees one slot.
	a.handleAppendEntriesReply("b", sent[0], b.handleAppendEntries(sent[0]))
	if next := appendsTo(a.takeOutbox(), "b"); len(next) != 1 || next[0].PrevLogIndex != sent[2].PrevLogIndex+1 {
		t.Fatalf("after one reply: %v, want the fourth entry", next)
	}
}

// A heartbeat probes at matchIndex, so overtaking the entries in flight
// does not get it rejected.
func TestPipelineHeartbeatProbesAtMatchIndex(t *testing.T) {
	t.Parallel()
	_, a, b := pipelined(t)
	match := a.matchIndex["b"]
	propose(a, "x1", "x2")
	a.broadcastAppend()
	hb := appendsTo(a.takeOutbox(), "b")
	if len(hb) != 1 || len(hb[0].Entries) != 0 || hb[0].PrevLogIndex != match {
		t.Fatalf("heartbeat: %+v, want empty at matchIndex %d", hb, match)
	}
	if r := b.handleAppendEntries(hb[0]); !r.Success {
		t.Fatalf("heartbeat rejected: %+v", r)
	}
}

func TestPipelineRejectionFallsBackToProbing(t *testing.T) {
	t.Parallel()
	_, a, b := pipelined(t)
	sent := propose(a, "x1", "x2", "x3")
	// The first message is lost; the second and third are rejected.
	r2, r3 := b.handleAppendEntries(sent[1]), b.handleAppendEntries(sent[2])
	a.handleAppendEntriesReply("b", sent[1], r2)
	probe := appendsTo(a.takeOutbox(), "b")
	if len(probe) != 1 || probe[0].PrevLogIndex != sent[0].PrevLogIndex {
		t.Fatalf("after a rejection: %v, want one probe from the lost entry", probe)
	}
	a.handleAppendEntriesReply("b", sent[2], r3) // an older rejection: ignored
	if extra := appendsTo(a.takeOutbox(), "b"); len(extra) != 0 {
		t.Fatalf("second rejection sent %d more messages", len(extra))
	}
	a.handleAppendEntriesReply("b", probe[0], b.handleAppendEntries(probe[0]))
	if !a.pipe["b"].replicating {
		t.Fatal("not replicating again after a successful probe")
	}
}

func TestPipelineResendsAfterRPCTimeout(t *testing.T) {
	t.Parallel()
	_, a, _ := pipelined(t)
	sent := propose(a, "x1", "x2", "x3") // all lost
	a.now = a.now.Add(a.cfg.RPCTimeout)
	a.broadcastAppend()
	retry := appendsTo(a.takeOutbox(), "b")
	if len(retry) != 1 || retry[0].PrevLogIndex != sent[0].PrevLogIndex || len(retry[0].Entries) != 1 {
		t.Fatalf("after RPCTimeout: %+v, want a resend from matchIndex+1", retry)
	}
}

// ReadIndex batching: while a round is in flight, later reads send nothing;
// they share one new round when it returns, and are not confirmed by acks
// of the round sent before they arrived.
func TestReadsShareTheNextRound(t *testing.T) {
	t.Parallel()
	_, a, b := pipelined(t)
	a.requestReads([]uint64{1})
	first := appendsTo(a.takeOutbox(), "b")
	if len(first) != 1 {
		t.Fatalf("first read sent %d messages to b", len(first))
	}
	a.requestReads([]uint64{2})
	a.requestReads([]uint64{3})
	if n := len(a.takeOutbox()); n != 0 {
		t.Fatalf("reads during a round sent %d messages", n)
	}
	a.handleAppendEntriesReply("b", first[0], b.handleAppendEntries(first[0]))
	if r := a.takeReads(); len(r) != 1 || r[0].id != 1 {
		t.Fatalf("the first round confirmed %+v, want only read 1", r)
	}
	second := appendsTo(a.takeOutbox(), "b")
	if len(second) != 1 {
		t.Fatalf("%d messages after the round returned, want one new round", len(second))
	}
	a.handleAppendEntriesReply("b", second[0], b.handleAppendEntries(second[0]))
	if r := a.takeReads(); len(r) != 2 {
		t.Fatalf("the second round confirmed %+v, want reads 2 and 3", r)
	}
}
