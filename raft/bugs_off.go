//go:build !raftbugs

package raft

const recoverAssertions = false

// InjectBug fails: this binary was built without -tags raftbugs.
func InjectBug(Bug) error { return ErrBugsDisabled }

// ClearBugs does nothing in normal builds.
func ClearBugs() {}

func bugOn(Bug) bool { return false }
