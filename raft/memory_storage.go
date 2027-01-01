package raft

import (
	"fmt"
	"sync"
)

// MemoryStorage is an in-memory Storage for tests. It survives a simulated
// crash (create a new node from the same MemoryStorage to "restart") but
// not a process exit. It is safe for concurrent use, so tests can inspect
// it while a node runs.
type MemoryStorage struct {
	mu      sync.Mutex
	hard    HardState
	snap    *Snapshot
	entries []LogEntry
	failErr error // if set, every mutating call fails with it
	saves   int   // number of successful SaveState calls
}

var _ Storage = (*MemoryStorage)(nil)

// NewMemoryStorage returns an empty store.
func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

// FailWith makes every later mutating call return err (nil to clear).
// It simulates a dead disk.
func (m *MemoryStorage) FailWith(err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failErr = err
}

// HardState returns the persisted term and vote.
func (m *MemoryStorage) HardState() HardState {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hard
}

// SaveCount returns how many times SaveState succeeded.
func (m *MemoryStorage) SaveCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.saves
}

// SaveState implements Storage.
func (m *MemoryStorage) SaveState(term uint64, votedFor NodeID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failErr != nil {
		return m.failErr
	}
	m.hard = HardState{CurrentTerm: term, VotedFor: votedFor}
	m.saves++
	return nil
}

// AppendLog implements Storage.
func (m *MemoryStorage) AppendLog(entries []LogEntry) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failErr != nil {
		return m.failErr
	}
	if len(entries) == 0 {
		return nil
	}
	if want := m.lastIndexLocked() + 1; entries[0].Index != want {
		return fmt.Errorf("raft: AppendLog: first index %d, want %d", entries[0].Index, want)
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].Index != entries[i-1].Index+1 {
			return fmt.Errorf("raft: AppendLog: non-contiguous indexes %d, %d", entries[i-1].Index, entries[i].Index)
		}
	}
	m.entries = append(m.entries, CloneEntries(entries)...)
	return nil
}

// TruncateLog implements Storage.
func (m *MemoryStorage) TruncateLog(from uint64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failErr != nil {
		return m.failErr
	}
	for i, e := range m.entries {
		if e.Index >= from {
			m.entries = m.entries[:i:i]
			break
		}
	}
	return nil
}

// SaveSnapshot implements Storage.
func (m *MemoryStorage) SaveSnapshot(snap Snapshot) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failErr != nil {
		return m.failErr
	}
	s := snap
	s.Data, s.Config = cloneBytes(snap.Data), cloneBytes(snap.Config)
	m.snap = &s
	// Fig13/InstallSnapshot.6–7: keep entries after the snapshot only if the
	// entry at LastIncludedIndex matches; otherwise discard the whole log.
	keep := []LogEntry(nil)
	for i, e := range m.entries {
		if e.Index == snap.LastIncludedIndex && e.Term == snap.LastIncludedTerm {
			keep = CloneEntries(m.entries[i+1:])
			break
		}
	}
	m.entries = keep
	return nil
}

// Load implements Storage.
func (m *MemoryStorage) Load() (PersistentState, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := PersistentState{HardState: m.hard, Entries: CloneEntries(m.entries)}
	if m.snap != nil {
		s := *m.snap
		s.Data, s.Config = cloneBytes(m.snap.Data), cloneBytes(m.snap.Config)
		st.Snapshot = &s
	}
	return st, nil
}

func (m *MemoryStorage) lastIndexLocked() uint64 {
	if n := len(m.entries); n > 0 {
		return m.entries[n-1].Index
	}
	if m.snap != nil {
		return m.snap.LastIncludedIndex
	}
	return 0
}
