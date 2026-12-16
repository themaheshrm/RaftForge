package raft

import "testing"

// Flow control: at most one AppendEntries (or snapshot chunk) outstanding
// per follower outside heartbeats; proposals made meanwhile go out in one
// message when the reply arrives.

func appendsTo(out []message, to NodeID) []*AppendEntriesArgs {
	var aes []*AppendEntriesArgs
	for _, m := range out {
		if m.to == to && m.ae != nil {
			aes = append(aes, m.ae)
		}
	}
	return aes
}

func TestOneAppendOutstandingPerFollower(t *testing.T) {
	t.Parallel()
	m := newManualNet(t, three)
	if !m.elect("a", "b", "c") {
		t.Fatal("a not elected")
	}
	a, b := m.cores["a"], m.cores["b"]
	a.now = a.now.Add(a.cfg.RPCTimeout) // the dropped first heartbeat is now presumed lost

	a.propose([]byte("x1"))
	first := appendsTo(a.takeOutbox(), "b")
	if len(first) != 1 || len(first[0].Entries) != 2 { // noop + x1
		t.Fatalf("first proposal: %d messages to b, want 1 with 2 entries", len(first))
	}
	// While it is outstanding, more proposals send nothing.
	for _, cmd := range []string{"x2", "x3", "x4"} {
		a.propose([]byte(cmd))
		if n := len(appendsTo(a.takeOutbox(), "b")); n != 0 {
			t.Fatalf("proposal %s with a message outstanding sent %d more", cmd, n)
		}
	}
	// The reply releases the window: one message with everything queued.
	a.handleAppendEntriesReply("b", first[0], b.handleAppendEntries(first[0]))
	next := appendsTo(a.takeOutbox(), "b")
	if len(next) != 1 || len(next[0].Entries) != 3 || next[0].Entries[0].Index != 3 {
		t.Fatalf("after the reply: %d messages, want 1 carrying 3..5", len(next))
	}
	// A lost message: after RPCTimeout the next proposal sends again.
	a.propose([]byte("x5"))
	if n := len(appendsTo(a.takeOutbox(), "b")); n != 0 {
		t.Fatalf("sent %d while outstanding", n)
	}
	a.now = a.now.Add(a.cfg.RPCTimeout)
	a.propose([]byte("x6"))
	if retry := appendsTo(a.takeOutbox(), "b"); len(retry) != 1 || retry[0].Entries[0].Index != 3 {
		t.Fatalf("after RPCTimeout: %v, want a resend from nextIndex 3", retry)
	}
	// Heartbeats always go out, outstanding or not.
	a.broadcastAppend()
	if n := len(appendsTo(a.takeOutbox(), "b")); n != 1 {
		t.Fatalf("heartbeat sent %d messages to b, want 1", n)
	}
}
