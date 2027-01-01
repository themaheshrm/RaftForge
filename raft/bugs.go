package raft

import "errors"

// Bug names a Raft rule that can be broken on purpose, to prove that the
// chaos checker (package chaos) notices when it is. Bugs exist only in
// binaries built with -tags raftbugs; in every other build the checks
// below are the constant false and compile away.
type Bug string

// The injectable bugs.
const (
	// BugCommitOldTerm drops the Figure 8 rule: the leader commits any
	// entry stored on a majority, even one from an earlier term
	// (§5.4.2 says it may count replicas only for current-term entries).
	BugCommitOldTerm Bug = "commit-old-term"
	// BugForgetVote never makes votedFor durable: SaveState stores an empty
	// vote, so a server that restarts can vote twice in one term
	// (Fig. 2: votedFor is persistent state).
	BugForgetVote Bug = "forget-vote"
	// BugEarlyConfig drops the fix for the single-server membership bug: a
	// leader may change the configuration before it has committed an entry
	// of its own term (membership.go, rule 2).
	BugEarlyConfig Bug = "early-config"
)

// Bugs lists every Bug.
var Bugs = []Bug{BugCommitOldTerm, BugForgetVote, BugEarlyConfig}

// ErrBugsDisabled is returned by InjectBug in normal builds.
var ErrBugsDisabled = errors.New("raft: bugs can only be injected in binaries built with -tags raftbugs")

// AssertionError is the fatal error of a node whose safety self-check
// failed (two leaders in one term, a committed entry truncated, ...). In
// normal builds such a failure panics and takes the process down; in
// raftbugs builds the node stops with this error instead, the way an
// assertion would crash one server, so a chaos run can restart it and
// keep checking the history.
type AssertionError struct{ Msg string }

func (e AssertionError) Error() string { return "raft: safety assertion failed: " + e.Msg }
