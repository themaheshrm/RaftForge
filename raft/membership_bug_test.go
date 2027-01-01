//go:build raftbugs

package raft

import (
	"strings"
	"testing"
)

// TestMembershipBugWithoutNoopRule reproduces the post-thesis bug
// (membership.go) with the fix switched off: a committed entry is overwritten.
func TestMembershipBugWithoutNoopRule(t *testing.T) {
	if err := InjectBug(BugEarlyConfig); err != nil {
		t.Fatal(err)
	}
	defer ClearBugs()
	n := bugScenario(t)
	n.cores["s2"].takeOutbox()
	// s2 appends "remove s1" at once and commits it with {s2, s3}.
	i := n.mustChange("s2", Remove, "s1")
	n.heartbeat("s2", "s3")
	if n.cores["s2"].commitIndex < i {
		t.Fatalf("setup: removal not committed (%d < %d)", n.cores["s2"].commitIndex, i)
	}
	// s1 wins with {s1, s4, s5}, which does not intersect {s2, s3}.
	n.elect("s1", "s4", "s5") // term 2: s4 has already voted in it
	if !n.elect("s1", "s4", "s5") {
		t.Fatal("s1 not elected")
	}
	defer func() {
		r := recover()
		if msg, _ := r.(string); !strings.Contains(msg, "truncate committed entry") {
			t.Fatalf("recovered %v, want a committed entry to be truncated", r)
		}
	}()
	n.heartbeat("s1", "s2", "s3")
	n.heartbeat("s1", "s2", "s3")
	t.Fatal("s2 and s3 kept the entry: the bug did not reproduce")
}
