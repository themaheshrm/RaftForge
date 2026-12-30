package storage

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sync"

	"github.com/themaheshrm/RaftForge/raft"
)

const (
	walName  = "wal"
	snapName = "snapshot"
	tmpExt   = ".tmp"
)

// ErrClosed is returned by every method after Close.
var ErrClosed = errors.New("storage: closed")

// Store is a durable raft.Storage: a write-ahead log plus a snapshot file
// in one directory. See the package documentation for the format and the
// recovery rules.
//
// Every mutating method writes one frame, fsyncs, and only then returns
// nil, so "returned" implies "on stable storage". After any write or fsync
// error the Store is permanently failed: a failed fsync may have dropped
// dirty pages, and retrying it can falsely report success (the 2018
// PostgreSQL "fsyncgate" lesson), so the only safe recovery is a restart,
// which re-reads what actually reached the disk.
type Store struct {
	mu  sync.Mutex
	dir string
	f   *os.File // the WAL, positioned by size (written with WriteAt)

	size      int64 // bytes of WAL known to be durable
	snapIndex uint64
	snapTerm  uint64
	lastIndex uint64 // last stored entry index, or snapIndex if none
	err       error  // sticky: once set, every mutating call returns it

	// A batch (raft.BatchStorage) collects appended entries here and writes
	// them as ONE frame, so the recovery rule "every frame is fsynced before
	// the next is written" holds with group fsync too.
	batching bool
	pending  []byte // encoded entries, not yet written
	pendingN uint64

	faults *faults // test-only fault injection; nil in production
}

var _ raft.BatchStorage = (*Store)(nil)

// Open opens (creating if needed) the store in dir and recovers it: a torn
// write at the WAL's tail is truncated away; any other damage returns an
// error wrapping ErrCorrupt.
func Open(dir string) (*Store, error) {
	return open(dir, nil)
}

func open(dir string, fl *faults) (*Store, error) {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, err
	}
	// A *.tmp file is a rewrite that crashed before its rename: the
	// original is still authoritative, so the leftover is garbage.
	for _, name := range []string{walName + tmpExt, snapName + tmpExt} {
		if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
	}
	s := &Store{dir: dir, faults: fl}
	snap, err := readSnapshot(dir)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(s.path(walName))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	created := errors.Is(err, fs.ErrNotExist)
	r, good, err := replay(data)
	if err != nil {
		return nil, err
	}
	st, err := r.withSnapshot(snap)
	if err != nil {
		return nil, err
	}

	if snap != nil && (!r.hasBase || r.base != snap.LastIncludedIndex) {
		// SaveSnapshot crashed between renaming the snapshot and rewriting
		// the WAL. withSnapshot already dropped the covered entries from
		// st, but the WAL on disk still ends below the snapshot, so appends
		// after it would leave a gap. Finish the rewrite before any write.
		buf := walImage(*snap, r.hard, r.hasState, st.Entries)
		if err := s.atomicWrite(walName, buf); err != nil {
			return nil, err
		}
		data, good, created = buf, len(buf), false
	}

	f, err := os.OpenFile(s.path(walName), os.O_RDWR|os.O_CREATE, 0o640)
	if err != nil {
		return nil, err
	}
	if good < len(data) {
		// Torn tail: those bytes were never acknowledged (the write that
		// produced them did not return), so dropping them loses nothing.
		// Truncate durably now, or a later append would sit behind garbage.
		if err := f.Truncate(int64(good)); err != nil {
			return nil, errors.Join(err, f.Close())
		}
		if err := f.Sync(); err != nil {
			return nil, errors.Join(err, f.Close())
		}
	}
	if created {
		if err := syncDir(dir); err != nil { // make the new file's name durable
			return nil, errors.Join(err, f.Close())
		}
	}
	s.f = f
	s.size = int64(good)
	if snap != nil {
		s.snapIndex, s.snapTerm = snap.LastIncludedIndex, snap.LastIncludedTerm
	}
	s.lastIndex = s.snapIndex
	if n := len(st.Entries); n > 0 {
		s.lastIndex = st.Entries[n-1].Index
	}
	return s, nil
}

// Close releases the WAL file. The Store is unusable afterwards.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if errors.Is(s.err, ErrClosed) {
		return nil
	}
	s.err = ErrClosed
	if s.f == nil {
		return nil
	}
	return s.f.Close()
}

// SaveState implements raft.Storage.
func (s *Store) SaveState(term uint64, votedFor raft.NodeID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.writeFrame(encodeState(term, votedFor))
}

// AppendLog implements raft.Storage.
func (s *Store) AppendLog(entries []raft.LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	if len(entries) == 0 {
		return nil
	}
	if want := s.lastIndex + 1; entries[0].Index != want {
		return fmt.Errorf("storage: AppendLog: first index %d, want %d", entries[0].Index, want)
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].Index != entries[i-1].Index+1 {
			return fmt.Errorf("storage: AppendLog: non-contiguous indexes %d, %d", entries[i-1].Index, entries[i].Index)
		}
	}
	if s.batching {
		for _, en := range entries {
			s.pending = appendEntry(s.pending, en)
		}
		s.pendingN += uint64(len(entries))
	} else if err := s.writeFrame(encodeEntries(entries)); err != nil {
		return err
	}
	s.lastIndex = entries[len(entries)-1].Index
	return nil
}

// BeginBatch implements raft.BatchStorage.
func (s *Store) BeginBatch() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batching = true
}

// Sync implements raft.BatchStorage.
func (s *Store) Sync() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batching = false
	return s.flush()
}

// flush writes and fsyncs any batched entries. Caller holds s.mu.
func (s *Store) flush() error {
	if s.err != nil {
		return s.err
	}
	if s.pendingN == 0 {
		return nil
	}
	payload := entriesPayload(s.pendingN, s.pending)
	s.pending, s.pendingN = s.pending[:0], 0 // before writeFrame, which flushes
	return s.writeFrame(payload)
}

// TruncateLog implements raft.Storage.
func (s *Store) TruncateLog(from uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	from = max(from, 1)
	if from > s.lastIndex || from <= s.snapIndex && s.lastIndex == s.snapIndex {
		return nil // nothing stored at or after from
	}
	if err := s.writeFrame(encodeTruncate(from)); err != nil {
		return err
	}
	s.lastIndex = max(from-1, s.snapIndex)
	return nil
}

// SaveSnapshot implements raft.Storage. It makes the snapshot durable
// first (write a temp file, fsync, rename, fsync the directory), and only
// then rewrites the WAL without the entries it covers, the same way. A
// crash between the two leaves the new snapshot beside the old WAL;
// recovery discards the covered entries itself (see withSnapshot).
func (s *Store) SaveSnapshot(snap raft.Snapshot) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.flush(); err != nil {
		return err
	}
	if err := s.saveSnapshot(snap); err != nil {
		s.fail(err)
		return s.err
	}
	return nil
}

func (s *Store) saveSnapshot(snap raft.Snapshot) error {
	if err := s.atomicWrite(snapName, appendFrame(nil, encodeSnapshot(snap))); err != nil {
		return err
	}
	if s.crash("snapshot-renamed") {
		return errCrashed
	}

	data, err := os.ReadFile(s.path(walName))
	if err != nil {
		return err
	}
	r, good, err := replay(data)
	if err != nil {
		return err
	}
	if good != len(data) {
		return fmt.Errorf("%w: live WAL has %d unreadable tail bytes", ErrCorrupt, len(data)-good)
	}
	keep := keepAfter(r.entries, snap)
	buf := walImage(snap, r.hard, r.hasState, keep)
	// Windows cannot rename over an open file, so close the WAL first. If we
	// crash right after, the old WAL is still on disk and still valid.
	if err := s.f.Close(); err != nil {
		return err
	}
	s.f = nil
	if err := s.atomicWrite(walName, buf); err != nil {
		return err
	}
	f, err := os.OpenFile(s.path(walName), os.O_RDWR, 0o640)
	if err != nil {
		return err
	}
	s.f = f
	s.size = int64(len(buf))
	s.snapIndex, s.snapTerm = snap.LastIncludedIndex, snap.LastIncludedTerm
	s.lastIndex = s.snapIndex
	if n := len(keep); n > 0 {
		s.lastIndex = keep[n-1].Index
	}
	return nil
}

// walImage is the content of a WAL that starts right after snap.
func walImage(snap raft.Snapshot, hard raft.HardState, hasState bool, entries []raft.LogEntry) []byte {
	buf := appendFrame(nil, encodeIndexTerm(recBase, snap.LastIncludedIndex, snap.LastIncludedTerm))
	if hasState {
		buf = appendFrame(buf, encodeState(hard.CurrentTerm, hard.VotedFor))
	}
	if len(entries) > 0 {
		buf = appendFrame(buf, encodeEntries(entries))
	}
	return buf
}

// Load implements raft.Storage. It reads from disk, so it reports exactly
// what a restart would recover (minus truncating a torn tail, which only
// Open does).
func (s *Store) Load() (raft.PersistentState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if errors.Is(s.err, ErrClosed) {
		return raft.PersistentState{}, ErrClosed
	}
	if s.err == nil {
		if err := s.flush(); err != nil {
			return raft.PersistentState{}, err
		}
	}
	return load(s.dir)
}

func load(dir string) (raft.PersistentState, error) {
	snap, err := readSnapshot(dir)
	if err != nil {
		return raft.PersistentState{}, err
	}
	data, err := os.ReadFile(filepath.Join(dir, walName))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return raft.PersistentState{}, err
	}
	r, _, err := replay(data)
	if err != nil {
		return raft.PersistentState{}, err
	}
	return r.withSnapshot(snap)
}

// ---- writing ----

// writeFrame appends one frame and fsyncs it, after any batched entries.
// Caller holds s.mu.
func (s *Store) writeFrame(payload []byte) error {
	if err := s.flush(); err != nil {
		return err
	}
	buf := appendFrame(nil, payload)
	if s.faults != nil && s.faults.tear != nil {
		if persisted, crash := s.faults.tear(buf); crash {
			// Power loss mid-write: only `persisted` reached the platter.
			if _, err := s.f.WriteAt(persisted, s.size); err != nil {
				s.fail(err)
			} else {
				s.fail(errCrashed)
			}
			return s.err
		}
	}
	if _, err := s.f.WriteAt(buf, s.size); err != nil {
		s.fail(fmt.Errorf("storage: write wal: %w", err))
		return s.err
	}
	if err := s.sync(); err != nil {
		s.fail(fmt.Errorf("storage: fsync wal: %w", err))
		return s.err
	}
	s.size += int64(len(buf))
	return nil
}

func (s *Store) sync() error {
	if s.faults != nil {
		if s.faults.syncErr != nil {
			if err := s.faults.syncErr(); err != nil {
				return err
			}
		}
		if s.faults.skipSync {
			return nil
		}
	}
	return s.f.Sync()
}

// atomicWrite replaces dir/name with data: write name.tmp, fsync it,
// rename over name, fsync the directory so the rename itself is durable.
func (s *Store) atomicWrite(name string, data []byte) error {
	tmp := s.path(name + tmpExt)
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		return errors.Join(err, f.Close())
	}
	if s.faults == nil || !s.faults.skipSync {
		if err := f.Sync(); err != nil {
			return errors.Join(err, f.Close())
		}
	}
	if err := f.Close(); err != nil {
		return err
	}
	if s.crash(name + "-tmp-written") {
		return errCrashed
	}
	if err := os.Rename(tmp, s.path(name)); err != nil {
		return err
	}
	return syncDir(s.dir)
}

// fail makes err sticky and releases the file. Caller holds s.mu.
func (s *Store) fail(err error) {
	if s.err == nil {
		s.err = err
	}
	if s.f != nil {
		_ = s.f.Close() // already failed; the original error is what matters
		s.f = nil
	}
}

func (s *Store) path(name string) string { return filepath.Join(s.dir, name) }

// ---- reading ----

// replayed is the WAL's content, before the snapshot file is considered.
type replayed struct {
	hard     raft.HardState
	hasState bool
	base     uint64 // entries start after base (from a recBase record)
	baseTerm uint64
	hasBase  bool
	entries  []raft.LogEntry
}

func (r *replayed) last() uint64 {
	if n := len(r.entries); n > 0 {
		return r.entries[n-1].Index
	}
	return r.base
}

// replay decodes data frame by frame. good is the length of the intact
// prefix. At the first frame that does not read back intact it decides:
//
//   - No intact frame starts anywhere after it: the damage is confined to
//     the last write, which never returned (every write is one frame,
//     fsynced before the next begins). It is a torn tail; good marks
//     where to cut.
//   - An intact frame follows it: the damaged frame was fsynced before a
//     later one was written, so this is corruption of acknowledged data.
//     Return ErrCorrupt and let an operator decide; never guess.
//
// The scan can only err towards ErrCorrupt (if a torn frame's leftover
// bytes happen to contain an intact frame image), never towards silently
// dropping acknowledged data.
func replay(data []byte) (r replayed, good int, err error) {
	off := 0
	for off < len(data) {
		p, n, ok := readFrame(data[off:])
		if !ok {
			if at := scanForFrame(data, off+1); at >= 0 {
				return r, off, fmt.Errorf("%w: WAL frame at offset %d is damaged but an intact frame follows at %d", ErrCorrupt, off, at)
			}
			return r, off, nil
		}
		if err := r.apply(p, off == 0); err != nil {
			return r, off, fmt.Errorf("WAL frame at offset %d: %w", off, err)
		}
		off += n
	}
	return r, off, nil
}

func scanForFrame(data []byte, from int) int {
	for i := from; i+frameHeaderSize <= len(data); i++ {
		if _, _, ok := readFrame(data[i:]); ok {
			return i
		}
	}
	return -1
}

func (r *replayed) apply(p []byte, first bool) error {
	d := decoder{b: p[1:]}
	switch recType(p[0]) {
	case recState:
		r.hard = raft.HardState{CurrentTerm: d.u64(), VotedFor: raft.NodeID(d.bytes())}
		r.hasState = true
	case recEntries:
		es := decodeEntries(&d)
		if d.err == nil && len(es) > 0 {
			if es[0].Index != r.last()+1 {
				return fmt.Errorf("%w: entries start at %d after %d", ErrCorrupt, es[0].Index, r.last())
			}
			for i := 1; i < len(es); i++ {
				if es[i].Index != es[i-1].Index+1 {
					return fmt.Errorf("%w: non-contiguous entries %d, %d", ErrCorrupt, es[i-1].Index, es[i].Index)
				}
			}
			r.entries = append(r.entries, es...)
		}
	case recTruncate:
		from := d.u64()
		for i, e := range r.entries {
			if e.Index >= from {
				r.entries = r.entries[:i:i]
				break
			}
		}
	case recBase:
		if !first {
			return fmt.Errorf("%w: base record not at start of WAL", ErrCorrupt)
		}
		r.base, r.baseTerm, r.hasBase = d.u64(), d.u64(), true
	default:
		return fmt.Errorf("%w: unknown record type %d", ErrCorrupt, p[0])
	}
	return d.done()
}

// withSnapshot combines the WAL with the snapshot file (nil if none).
func (r *replayed) withSnapshot(snap *raft.Snapshot) (raft.PersistentState, error) {
	st := raft.PersistentState{HardState: r.hard, Snapshot: snap}
	switch {
	case snap == nil && r.hasBase:
		return st, fmt.Errorf("%w: WAL starts after index %d but there is no snapshot", ErrCorrupt, r.base)
	case snap == nil:
		st.Entries = r.entries
	case r.hasBase && snap.LastIncludedIndex == r.base:
		if snap.LastIncludedTerm != r.baseTerm {
			return st, fmt.Errorf("%w: snapshot term %d, WAL base term %d at index %d", ErrCorrupt, snap.LastIncludedTerm, r.baseTerm, r.base)
		}
		st.Entries = r.entries
	case r.hasBase && snap.LastIncludedIndex < r.base:
		return st, fmt.Errorf("%w: snapshot at %d is older than WAL base %d", ErrCorrupt, snap.LastIncludedIndex, r.base)
	default:
		// The snapshot is newer than the WAL: SaveSnapshot crashed after
		// renaming the snapshot but before rewriting the WAL. Finish the
		// job in memory, with the same rule SaveSnapshot applies.
		st.Entries = keepAfter(r.entries, *snap)
	}
	return st, nil
}

// keepAfter applies Fig13/InstallSnapshot.6–7: keep the entries after the
// snapshot only if the entry at LastIncludedIndex has LastIncludedTerm
// (the log agrees with the snapshot); otherwise discard them all.
func keepAfter(entries []raft.LogEntry, snap raft.Snapshot) []raft.LogEntry {
	for i, e := range entries {
		if e.Index == snap.LastIncludedIndex && e.Term == snap.LastIncludedTerm {
			return entries[i+1:]
		}
	}
	return nil
}

func readSnapshot(dir string) (*raft.Snapshot, error) {
	data, err := os.ReadFile(filepath.Join(dir, snapName))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	// Written by atomicWrite, so it is never torn: any damage is corruption.
	p, n, ok := readFrame(data)
	if !ok || n != len(data) || recType(p[0]) != recSnapshot {
		return nil, fmt.Errorf("%w: snapshot file", ErrCorrupt)
	}
	d := decoder{b: p[1:]}
	s := &raft.Snapshot{LastIncludedIndex: d.u64(), LastIncludedTerm: d.u64(), Data: d.bytes()}
	if d.err == nil && len(d.b) > 0 {
		s.Config = d.bytes()
	}
	if err := d.done(); err != nil {
		return nil, fmt.Errorf("snapshot file: %w", err)
	}
	return s, nil
}
