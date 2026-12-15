package kv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"slices"
)

// Status is the state machine's verdict on a command.
type Status uint8

const (
	// StatusOK: applied (or, for a duplicate, applied earlier; the result
	// is the one cached then).
	StatusOK Status = iota + 1
	// StatusSessionExpired: the client's session is unknown, either never
	// registered or evicted. Exactly-once cannot be guaranteed, so the
	// write is NOT applied.
	StatusSessionExpired
	// StatusStale: Seq is below the session's last applied Seq. The client
	// has already moved past this operation (it only has one outstanding
	// at a time), so this is an old duplicate; it is not applied, and its
	// result is no longer cached.
	StatusStale
)

// Result is what applying a command produced.
type Result struct {
	Status Status

	ClientID  uint64 // Register: the new session's ID
	Found     bool   // Get, CAS: the key existed (before a CAS)
	Value     []byte // Get: value; CAS: value before the operation
	Deleted   bool   // Delete: the key existed
	Succeeded bool   // CAS: the swap happened
}

func (r Result) clone() Result {
	r.Value = bytes.Clone(r.Value)
	return r
}

// session is the dedup record for one client (thesis §6.3): the highest
// Seq applied and that operation's result, so a retry gets the original
// answer instead of a second application.
type session struct {
	lastSeq    uint64
	last       Result
	lastActive uint64 // log index of the last command; drives eviction
}

// DefaultMaxSessions bounds session memory.
const DefaultMaxSessions = 10000

// StateMachine is the replicated map. It is deterministic: given the same
// commands at the same indexes, every replica reaches the same state,
// including which sessions get evicted (by log index, never by wall clock).
// It is not safe for concurrent use.
type StateMachine struct {
	data        map[string][]byte
	sessions    map[uint64]*session
	maxSessions int
	lastIndex   uint64
	stats       Stats
}

// Stats counts what the state machine did; tests use it to check that
// retried writes were deduplicated, not applied twice.
type Stats struct {
	Writes     uint64 // writes applied (each (client, seq) at most once)
	Duplicates uint64 // writes answered from the session cache
	Rejected   uint64 // writes refused: stale or unknown session
}

// NewStateMachine returns an empty state machine keeping at most
// maxSessions sessions (0 means DefaultMaxSessions).
func NewStateMachine(maxSessions int) *StateMachine {
	if maxSessions <= 0 {
		maxSessions = DefaultMaxSessions
	}
	return &StateMachine{data: map[string][]byte{}, sessions: map[uint64]*session{}, maxSessions: maxSessions}
}

// LastIndex is the index of the last command applied.
func (m *StateMachine) LastIndex() uint64 { return m.lastIndex }

// Stats returns the counters.
func (m *StateMachine) Stats() Stats { return m.stats }

// Lookup reads a key directly (not linearizable: for tests and debugging).
func (m *StateMachine) Lookup(key string) ([]byte, bool) {
	v, ok := m.data[key]
	return bytes.Clone(v), ok
}

// Apply applies the command committed at index. The returned Result is the
// caller's to keep.
func (m *StateMachine) Apply(index uint64, c Command) Result {
	if index <= m.lastIndex {
		panic(fmt.Sprintf("kv: apply index %d after %d", index, m.lastIndex))
	}
	m.lastIndex = index
	switch c.Op {
	case OpRegister:
		// The session ID is the registration's log index: unique, and the
		// same on every replica.
		m.sessions[index] = &session{lastActive: index}
		m.evict()
		return Result{Status: StatusOK, ClientID: index}
	case OpGet:
		v, ok := m.data[c.Key]
		return Result{Status: StatusOK, Found: ok, Value: bytes.Clone(v)}
	}

	s := m.sessions[c.ClientID]
	switch {
	case s == nil:
		m.stats.Rejected++
		return Result{Status: StatusSessionExpired}
	case c.Seq == s.lastSeq:
		m.stats.Duplicates++
		s.lastActive = index
		return s.last.clone()
	case c.Seq < s.lastSeq:
		m.stats.Rejected++
		return Result{Status: StatusStale}
	}
	r := m.write(c)
	m.stats.Writes++
	s.lastSeq, s.last, s.lastActive = c.Seq, r.clone(), index
	return r
}

func (m *StateMachine) write(c Command) Result {
	switch c.Op {
	case OpPut:
		m.data[c.Key] = bytes.Clone(c.Value)
		return Result{Status: StatusOK}
	case OpDelete:
		_, ok := m.data[c.Key]
		delete(m.data, c.Key)
		return Result{Status: StatusOK, Deleted: ok}
	case OpCAS:
		cur, ok := m.data[c.Key]
		r := Result{Status: StatusOK, Found: ok, Value: bytes.Clone(cur)}
		if c.ExpectAbsent && !ok || !c.ExpectAbsent && ok && bytes.Equal(cur, c.Expected) {
			m.data[c.Key] = bytes.Clone(c.Value)
			r.Succeeded = true
		}
		return r
	default:
		panic(fmt.Sprintf("kv: write with op %v", c.Op))
	}
}

// evict drops the least recently active sessions beyond the cap. Ties
// (impossible: lastActive is a unique log index) would break by ID.
func (m *StateMachine) evict() {
	for len(m.sessions) > m.maxSessions {
		var victim uint64
		oldest := ^uint64(0)
		for id, s := range m.sessions {
			if s.lastActive < oldest || s.lastActive == oldest && id < victim {
				victim, oldest = id, s.lastActive
			}
		}
		delete(m.sessions, victim)
	}
}

// ---- snapshots ----

const snapshotVersion = 1

// Snapshot serializes the whole state, sessions included: a replica
// restored from a snapshot must still recognize retries of operations
// applied before it, or exactly-once breaks across compaction. The
// encoding is deterministic (sorted keys).
func (m *StateMachine) Snapshot() []byte {
	b := []byte{snapshotVersion}
	b = binary.AppendUvarint(b, m.lastIndex)
	b = binary.AppendUvarint(b, uint64(len(m.data)))
	for _, k := range slices.Sorted(maps.Keys(m.data)) {
		b = appendBytes(b, []byte(k))
		b = appendBytes(b, m.data[k])
	}
	b = binary.AppendUvarint(b, uint64(len(m.sessions)))
	for _, id := range slices.Sorted(maps.Keys(m.sessions)) {
		s := m.sessions[id]
		b = binary.AppendUvarint(b, id)
		b = binary.AppendUvarint(b, s.lastSeq)
		b = binary.AppendUvarint(b, s.lastActive)
		b = append(b, byte(s.last.Status), flags(s.last.Found, s.last.Deleted, s.last.Succeeded))
		b = binary.AppendUvarint(b, s.last.ClientID)
		b = appendBytes(b, s.last.Value)
	}
	return b
}

func flags(bs ...bool) byte {
	var f byte
	for i, v := range bs {
		if v {
			f |= 1 << i
		}
	}
	return f
}

// Restore replaces the whole state with a Snapshot's. Stats are not part
// of the replicated state and are kept.
func (m *StateMachine) Restore(snap []byte) error {
	r := reader{b: snap}
	if v := r.byte(); v != snapshotVersion {
		return fmt.Errorf("%w: snapshot version %d", ErrBadCommand, v)
	}
	last := r.uvarint()
	data := map[string][]byte{}
	for n := r.uvarint(); n > 0 && r.err == nil; n-- {
		k := string(r.bytes())
		v := r.bytes()
		if v == nil {
			v = []byte{}
		}
		data[k] = v
	}
	sessions := map[uint64]*session{}
	for n := r.uvarint(); n > 0 && r.err == nil; n-- {
		id := r.uvarint()
		s := &session{lastSeq: r.uvarint(), lastActive: r.uvarint()}
		s.last.Status = Status(r.byte())
		f := r.byte()
		s.last.Found, s.last.Deleted, s.last.Succeeded = f&1 != 0, f&2 != 0, f&4 != 0
		s.last.ClientID = r.uvarint()
		s.last.Value = r.bytes()
		sessions[id] = s
	}
	if r.err == nil && len(r.b) != 0 {
		r.err = fmt.Errorf("%w: %d trailing snapshot bytes", ErrBadCommand, len(r.b))
	}
	if r.err != nil {
		return r.err
	}
	m.data, m.sessions, m.lastIndex = data, sessions, last
	return nil
}
