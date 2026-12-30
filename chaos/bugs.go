package chaos

import (
	"fmt"
	"time"

	"github.com/themaheshrm/RaftForge/raft"
	"github.com/themaheshrm/RaftForge/server"
)

// Bug names, for -bug. The first two live in raft/ and need a binary
// built with -tags raftbugs; the third is a server read mode.
const (
	BugCommitOldTerm = string(raft.BugCommitOldTerm) // leader commits earlier-term entries by counting replicas
	BugForgetVote    = string(raft.BugForgetVote)    // votedFor is never made durable
	BugFollowerReads = "follower-reads"              // any node answers Get from local state
)

// Bugs lists every injectable bug.
var Bugs = []string{BugCommitOldTerm, BugForgetVote, BugFollowerReads}

// InMemBackend runs each scenario on a fresh in-memory cluster.
type InMemBackend struct {
	Workers int
	Options InMemOptions
}

// NewInMemBackend returns a backend with bug (if any) applied. Raft bugs
// apply to the whole process.
func NewInMemBackend(workers int, bug string) (InMemBackend, error) {
	b := InMemBackend{Workers: workers}
	switch bug {
	case "":
	case BugFollowerReads:
		b.Options.Reads = server.ReadsFollowerUnsafe
	case BugCommitOldTerm, BugForgetVote:
		if err := raft.InjectBug(raft.Bug(bug)); err != nil {
			return b, fmt.Errorf("-bug %s: %w", bug, err)
		}
		if bug == BugCommitOldTerm {
			// One entry per AppendEntries, so an old-term entry can reach
			// a majority before the new leader's no-op does: the window
			// in which the Figure 8 rule is the only thing preventing a
			// premature commit. (With batching, the no-op travels in the
			// same message and the window closes.)
			b.Options.MaxEntriesPerAppend = 1
		}
	default:
		return b, fmt.Errorf("unknown bug %q (have %v)", bug, Bugs)
	}
	return b, nil
}

// Name implements Backend.
func (b InMemBackend) Name() string { return "in-memory" }

// Start implements Backend.
func (b InMemBackend) Start(sc Scenario) (Cluster, error) {
	o := b.Options
	o.Nodes, o.Seed, o.PreVote = sc.Nodes, sc.Seed, sc.PreVote
	if sc.Membership {
		o.Spares = Spares
	}
	return NewInMem(o)
}

// Release implements Backend.
func (b InMemBackend) Release(c Cluster) error { return c.Close() }

// Parallel implements Backend.
func (b InMemBackend) Parallel() int { return b.Workers }

func scale(d time.Duration, f float64) time.Duration {
	if f == 0 {
		return d
	}
	return time.Duration(float64(d) * f)
}
