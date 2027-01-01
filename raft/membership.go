package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// ---- dynamic membership: single-server changes (thesis §4.1) -----------------
//
// The configuration is replicated in the log, as EntryConfig entries that
// each hold the WHOLE new configuration. A server uses the latest
// configuration in its log from the moment the entry is appended, committed
// or not (§4.1), and goes back to the previous one if that entry is
// truncated. A snapshot carries the configuration as of its last index.
//
// Why one server at a time: any majority of a configuration and any majority
// of a configuration that differs from it by one voter share a server, so
// switching from one to the next can never produce two leaders in one term or
// two committed histories. That argument only covers ADJACENT
// configurations, which gives the two rules changeMembership enforces:
//
//  1. At most one uncommitted configuration at a time.
//  2. The leader has committed an entry of its own term first.
//
// Rule 2 is the fix for the bug Diego Ongaro reported after the thesis was
// published (raft-dev, July 2015, "bug in single-server membership
// changes"). Without it, rule 1 is judged from one log only. Voters
// {S1,S2,S3,S4}, S5 a learner:
//
//	term 1: S1 leads, appends D = "promote S5", reaches only S5.
//	term 2: S2 leads (votes S2,S3,S4; it never saw D), appends
//	        E = "remove S1", and commits it with E's majority {S2,S3}.
//	term 3: S1 leads again: under D, {S1,S4,S5} is a majority of five, and
//	        its log beats S4's. It overwrites E, which was COMMITTED.
//
// D and E each differ from the old configuration by one server, but differ
// from each other by two, and {S1,S4,S5} does not intersect {S2,S3}. With
// rule 2, S2 must first commit its term-2 no-op under the old configuration
// (three of {S1..S4}, so S4 too) before it may append E. S4's log then ends
// in term 2, so it refuses S1, whose log ends in term 1: D can never win.
// See TestMembershipNoopRule.
//
// Learners (§4.2.1) receive the log but neither vote nor count towards any
// majority, so a new server can catch up without making the cluster depend
// on it while it is still far behind.

// Member is one server of a configuration.
type Member struct {
	ID NodeID
	// Addr is where the transport reaches it. Raft only carries it.
	Addr string
	// Learner: replicated to, but not a voter.
	Learner bool
}

// Configuration is the membership of the cluster, sorted by ID. The zero
// value is "not known yet" (a server that is joining).
type Configuration struct {
	Members []Member
}

// Member returns the member with the given ID.
func (cf Configuration) Member(id NodeID) (Member, bool) {
	for _, m := range cf.Members {
		if m.ID == id {
			return m, true
		}
	}
	return Member{}, false
}

// IsVoter reports whether id is a voting member.
func (cf Configuration) IsVoter(id NodeID) bool {
	m, ok := cf.Member(id)
	return ok && !m.Learner
}

// Voters lists the voting members' IDs.
func (cf Configuration) Voters() []NodeID {
	var out []NodeID
	for _, m := range cf.Members {
		if !m.Learner {
			out = append(out, m.ID)
		}
	}
	return out
}

func (cf Configuration) clone() Configuration {
	return Configuration{Members: slices.Clone(cf.Members)}
}

// with returns cf with m added or replaced.
func (cf Configuration) with(m Member) Configuration {
	out := cf.without(m.ID)
	out.Members = append(out.Members, m)
	sortMembers(out.Members)
	return out
}

func (cf Configuration) without(id NodeID) Configuration {
	out := cf.clone()
	out.Members = slices.DeleteFunc(out.Members, func(m Member) bool { return m.ID == id })
	return out
}

func sortMembers(ms []Member) {
	slices.SortFunc(ms, func(a, b Member) int { return strings.Compare(string(a.ID), string(b.ID)) })
}

// bootstrapConfig is the configuration before any entry or snapshot says
// otherwise: every one of cfg.Peers votes. A joining server has none.
func bootstrapConfig(cfg *Config) Configuration {
	if cfg.Join {
		return Configuration{}
	}
	var cf Configuration
	for _, p := range cfg.Peers {
		cf.Members = append(cf.Members, Member{ID: p, Addr: cfg.Addrs[p]})
	}
	sortMembers(cf.Members)
	return cf
}

// ---- encoding ----

// encodeConfiguration is the Data of an EntryConfig entry and the Config of a
// snapshot: a member count, then per member id, address and a learner byte.
func encodeConfiguration(cf Configuration) []byte {
	b := binary.AppendUvarint(nil, uint64(len(cf.Members)))
	str := func(s string) {
		b = binary.AppendUvarint(b, uint64(len(s)))
		b = append(b, s...)
	}
	for _, m := range cf.Members {
		str(string(m.ID))
		str(m.Addr)
		learner := byte(0)
		if m.Learner {
			learner = 1
		}
		b = append(b, learner)
	}
	return b
}

var errBadConfiguration = errors.New("raft: malformed configuration")

// DecodeConfiguration reverses the encoding used in EntryConfig entries and
// snapshots.
func DecodeConfiguration(b []byte) (Configuration, error) {
	bad := false
	num := func() uint64 {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			bad = true
			return 0
		}
		b = b[n:]
		return v
	}
	str := func() string {
		n := num()
		if bad || n > uint64(len(b)) {
			bad = true
			return ""
		}
		s := string(b[:n])
		b = b[n:]
		return s
	}
	var cf Configuration
	for n := num(); n > 0 && !bad; n-- {
		m := Member{ID: NodeID(str()), Addr: str()}
		if bad || len(b) == 0 {
			return Configuration{}, errBadConfiguration
		}
		m.Learner, b = b[0] == 1, b[1:]
		cf.Members = append(cf.Members, m)
	}
	if bad || len(b) != 0 {
		return Configuration{}, errBadConfiguration
	}
	return cf, nil
}

func mustDecodeConfiguration(b []byte) Configuration {
	cf, err := DecodeConfiguration(b)
	if err != nil {
		panic(fatalError{err})
	}
	return cf
}

// ---- which configuration is in force ----

// configAt returns the configuration as of index i >= snapIndex, and the
// index of the entry that set it (snapIndex if none is in the log).
func (c *core) configAt(i uint64) (Configuration, uint64) {
	for j := min(i, c.lastIndex()); j > c.snapIndex; j-- {
		if e := c.entry(j); e.Type == EntryConfig {
			return mustDecodeConfiguration(e.Data), j
		}
	}
	return c.snapConf, c.snapIndex
}

// reloadConfig puts the latest configuration of the log into force. Call it
// after anything that can change which one that is.
func (c *core) reloadConfig() { c.setConfig(c.configAt(c.lastIndex())) }

// setConfig puts cf, set by the entry at index, into force.
func (c *core) setConfig(cf Configuration, index uint64) {
	c.confIndex = index
	if slices.Equal(c.conf.Members, cf.Members) {
		return
	}
	c.conf = cf.clone()
	c.confDirty = true // the driver tells the transport
	c.peers = c.peers[:0]
	for _, m := range cf.Members {
		if m.ID != c.id {
			c.peers = append(c.peers, m.ID)
		}
	}
	if c.role != Leader {
		return
	}
	// Leader: start tracking new members, forget removed ones.
	for _, p := range c.peers {
		if _, ok := c.nextIndex[p]; !ok {
			c.trackPeer(p)
		}
	}
	for p := range c.nextIndex {
		if _, ok := cf.Member(p); ok {
			continue
		}
		delete(c.nextIndex, p)
		delete(c.matchIndex, p)
		delete(c.ackedRound, p)
		delete(c.lastAck, p)
		delete(c.catchUp, p)
		delete(c.snapSend, p)
		delete(c.outstanding, p)
		delete(c.pipe, p)
	}
	// A lease earned from the old voters says nothing about the new ones.
	c.leaseUntil = time.Time{}
	c.leaseFloor = c.readRound + 1
}

// trackPeer initializes leader state for p (Fig2/State on leaders).
func (c *core) trackPeer(p NodeID) {
	c.nextIndex[p] = c.lastIndex() + 1
	c.matchIndex[p] = 0
	c.catchUp[p] = &catchUp{target: c.lastIndex(), start: c.now}
}

// mayCampaign reports whether this server should start elections. A voter
// does. So does a server that the latest configuration removed while that
// change is still uncommitted (§4.2.2): it may hold the only log that can be
// elected, for instance after removing itself as leader and crashing.
func (c *core) mayCampaign() bool {
	if c.conf.IsVoter(c.id) {
		return true
	}
	if c.confIndex <= c.commitIndex || c.confIndex == c.snapIndex {
		return false
	}
	before, _ := c.configAt(c.confIndex - 1)
	return before.IsVoter(c.id)
}

// voterCount returns how many voters there are and how many satisfy ok.
func (c *core) voterCount(ok func(NodeID) bool) (yes, total int) {
	for _, m := range c.conf.Members {
		if m.Learner {
			continue
		}
		total++
		if ok(m.ID) {
			yes++
		}
	}
	return yes, total
}

// majority reports whether the voters satisfying ok form a majority.
func (c *core) majority(ok func(NodeID) bool) bool {
	yes, total := c.voterCount(ok)
	return yes > total/2
}

// leaderActive is leaderIsAlive with evidence: a leader must also have heard
// from a majority recently, or a cut-off leader could ignore a legitimate
// candidate for ever.
func (c *core) leaderActive() bool {
	if c.role != Leader {
		return c.leaderIsAlive()
	}
	recent := func(t time.Time) bool { return c.now.Sub(t) < c.cfg.ElectionTimeoutMin }
	return recent(c.electedAt) || c.majority(func(id NodeID) bool { return id == c.id || recent(c.lastAck[id]) })
}

// ---- catching up (§4.2.1) ----

// catchUp measures whether a server keeps up with the leader, in rounds: a
// round ends when the server holds everything the leader had when the round
// began. A round shorter than an election timeout means that, as a voter, it
// would hold up commitment by less than one.
type catchUp struct {
	target   uint64    // the round ends when matchIndex reaches this
	start    time.Time // when the round began
	caughtAt time.Time // end of the last fast round; zero if the last was slow
}

// advanceCatchUp is called when p's matchIndex may have moved.
func (c *core) advanceCatchUp(p NodeID) {
	r := c.catchUp[p]
	if r == nil || c.matchIndex[p] < r.target {
		return
	}
	r.caughtAt = time.Time{}
	if c.now.Sub(r.start) < c.cfg.ElectionTimeoutMin {
		r.caughtAt = c.now
	}
	r.target, r.start = c.lastIndex(), c.now
}

func (c *core) caughtUp(p NodeID) bool {
	r := c.catchUp[p]
	return r != nil && !r.caughtAt.IsZero() && c.now.Sub(r.caughtAt) <= c.cfg.ElectionTimeoutMin
}

// ---- changing the configuration ----

// ConfOp is a kind of membership change.
type ConfOp uint8

// The changes. A voter is added in two steps, AddLearner then Promote.
const (
	AddLearner ConfOp = iota + 1
	Promote
	Remove
)

func (op ConfOp) String() string {
	switch op {
	case AddLearner:
		return "add-learner"
	case Promote:
		return "promote"
	case Remove:
		return "remove"
	default:
		return fmt.Sprintf("ConfOp(%d)", uint8(op))
	}
}

// ConfChange is one single-server membership change.
type ConfChange struct {
	Op   ConfOp
	ID   NodeID
	Addr string // AddLearner: where to reach the new server
}

// Errors returned by ChangeMembership, besides ErrNotLeader and
// ErrLeadershipLost. After all but ErrInvalidChange, retrying makes sense.
var (
	// ErrLeaderNotReady: the leader has not committed an entry of its own
	// term yet (rule 2 above).
	ErrLeaderNotReady = errors.New("raft: leader has not committed an entry in its term yet")
	// ErrConfigInProgress: the previous change is not committed yet.
	ErrConfigInProgress = errors.New("raft: a membership change is already in progress")
	// ErrNotCaughtUp: the learner is still too far behind to be promoted.
	ErrNotCaughtUp = errors.New("raft: learner has not caught up yet")
	// ErrInvalidChange: the change makes no sense for this configuration.
	ErrInvalidChange = errors.New("raft: invalid membership change")
)

// changeMembership appends the configuration that results from ch and returns
// its index. A change that is already in force returns the current
// configuration's index, so retrying after an unknown outcome is safe.
func (c *core) changeMembership(ch ConfChange) (uint64, error) {
	if c.role != Leader {
		return 0, ErrNotLeader
	}
	if !c.currentTermCommitted() && !bugOn(BugEarlyConfig) {
		return 0, ErrLeaderNotReady
	}
	if c.confIndex > c.commitIndex {
		return 0, ErrConfigInProgress
	}
	if ch.ID == None {
		return 0, fmt.Errorf("%w: empty server ID", ErrInvalidChange)
	}
	m, member := c.conf.Member(ch.ID)
	var next Configuration
	switch ch.Op {
	case AddLearner:
		if member {
			if m.Learner {
				return c.confIndex, nil
			}
			return 0, fmt.Errorf("%w: %s is already a voter", ErrInvalidChange, ch.ID)
		}
		next = c.conf.with(Member{ID: ch.ID, Addr: ch.Addr, Learner: true})
	case Promote:
		if !member {
			return 0, fmt.Errorf("%w: %s is not a member; add it as a learner first", ErrInvalidChange, ch.ID)
		}
		if !m.Learner {
			return c.confIndex, nil
		}
		if !c.caughtUp(ch.ID) {
			return 0, fmt.Errorf("%w: %s holds %d of %d entries", ErrNotCaughtUp, ch.ID, c.matchIndex[ch.ID], c.lastIndex())
		}
		m.Learner = false
		next = c.conf.with(m)
	case Remove:
		if !member {
			return c.confIndex, nil
		}
		if !m.Learner && len(c.conf.Voters()) == 1 {
			return 0, fmt.Errorf("%w: cannot remove the only voter", ErrInvalidChange)
		}
		next = c.conf.without(ch.ID)
	default:
		return 0, fmt.Errorf("%w: unknown operation %v", ErrInvalidChange, ch.Op)
	}
	index := c.lastIndex() + 1
	c.appendLocal(LogEntry{Index: index, Term: c.currentTerm, Type: EntryConfig, Data: encodeConfiguration(next)})
	for _, p := range c.peers {
		c.sendAppend(p)
	}
	c.advanceCommitIndex()
	return index, nil
}

// stepDownIfRemoved: a leader that is not a voter of its own configuration
// keeps leading until that configuration is committed, then steps down
// (§4.2.2). The last heartbeat tells the others that it committed.
func (c *core) stepDownIfRemoved() {
	if c.role != Leader || c.conf.IsVoter(c.id) || c.confIndex > c.commitIndex {
		return
	}
	c.broadcastAppend()
	c.becomeFollower(None)
}
