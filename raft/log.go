package raft

import "fmt"

// ---- the in-memory log and its index arithmetic ----------------------------
//
// After a snapshot, the log no longer starts at index 1. The core keeps
//
//	snapIndex, snapTerm   LastIncludedIndex/Term of the latest snapshot (0, 0 if none)
//	log[k]                the entry with Index == snapIndex+1+k
//
// so for any index i:
//
//	i <  snapIndex          compacted: only the snapshot knows about it
//	i == snapIndex          the snapshot's last entry: its term is snapTerm,
//	                        but there is no LogEntry for it
//	firstIndex <= i <= lastIndex   in the log, at position pos(i)
//	i >  lastIndex          not (yet) in the log
//
// Every conversion between an index and a slice position goes through the
// helpers below, which check the range and panic with both numbers on a
// mistake: an off-by-one here silently serves the wrong entry, which is
// far worse than a crash. log_test.go covers each one at its boundaries.

// entryOverhead approximates a LogEntry's fixed in-memory cost (Index,
// Term, Type and the slice header), so tiny entries still count.
const entryOverhead = 40

func entrySize(e LogEntry) uint64 { return entryOverhead + uint64(len(e.Data)) }

// firstIndex is the index of log[0] (whether or not the log is empty).
func (c *core) firstIndex() uint64 { return c.snapIndex + 1 }

// lastIndex is the index of the last entry, or snapIndex if the log is empty.
func (c *core) lastIndex() uint64 { return c.snapIndex + uint64(len(c.log)) }

func (c *core) lastLog() (index, term uint64) {
	i := c.lastIndex()
	return i, c.termAt(i)
}

// inLog reports whether entry i is held in c.log.
func (c *core) inLog(i uint64) bool { return i >= c.firstIndex() && i <= c.lastIndex() }

// pos converts index i to its position in c.log. i must be in the log.
func (c *core) pos(i uint64) int {
	if !c.inLog(i) {
		panic(fmt.Sprintf("raft: %s: index %d not in log [%d, %d]", c.id, i, c.firstIndex(), c.lastIndex()))
	}
	return int(i - c.snapIndex - 1)
}

// termAt returns the term of entry i, for i in [snapIndex, lastIndex]
// (index 0 has term 0). Compacted indexes panic: callers must check
// i >= snapIndex first, because the answer is gone.
func (c *core) termAt(i uint64) uint64 {
	if i == c.snapIndex {
		return c.snapTerm
	}
	return c.log[c.pos(i)].Term
}

// entry returns entry i, for i in [firstIndex, lastIndex].
func (c *core) entry(i uint64) LogEntry { return c.log[c.pos(i)] }

// slice returns entries [from, to] (inclusive), sharing c.log's memory.
// from > to yields nil; otherwise both ends must be in the log.
func (c *core) slice(from, to uint64) []LogEntry {
	if from > to {
		return nil
	}
	return c.log[c.pos(from) : c.pos(to)+1]
}

func (c *core) lastIndexOfTerm(term uint64) (uint64, bool) {
	for i := c.lastIndex(); i > c.snapIndex; i-- {
		switch t := c.termAt(i); {
		case t == term:
			return i, true
		case t < term:
			return 0, false
		}
	}
	return 0, false
}

// appendLocal appends entries to the log, durably first.
func (c *core) appendLocal(entries ...LogEntry) {
	if len(entries) == 0 {
		return
	}
	if err := c.store.AppendLog(entries); err != nil {
		panic(fatalError{err})
	}
	c.log = append(c.log, entries...)
	configs := false
	for _, e := range entries {
		c.logBytes += entrySize(e)
		configs = configs || e.Type == EntryConfig
	}
	if configs {
		c.reloadConfig() // in force from now, committed or not (§4.1)
	}
}

// truncateFrom deletes entries with Index >= from, durably first.
func (c *core) truncateFrom(from uint64) {
	if from <= c.commitIndex {
		// Leader Completeness (§5.4) guarantees a leader's log contains every
		// committed entry, so a conflict can never reach one. If it does,
		// safety is already lost: stop rather than un-commit.
		panic(fmt.Sprintf("raft: %s asked to truncate committed entry %d (commitIndex %d)", c.id, from, c.commitIndex))
	}
	if err := c.store.TruncateLog(from); err != nil {
		panic(fatalError{err})
	}
	p := c.pos(from)
	for _, e := range c.log[p:] {
		c.logBytes -= entrySize(e)
	}
	clear(c.log[p:]) // drop references to the removed entries' data
	c.log = c.log[:p]
	if c.confIndex >= from {
		c.reloadConfig() // back to the previous configuration
	}
}

// entriesAfterSnapshot applies Fig13/InstallSnapshot.6–7 to the in-memory
// log for a snapshot ending at (index, term): if the log has an entry at
// index with that term, the entries after it are kept; otherwise the
// whole log goes (it conflicts with, or is entirely covered by, the
// snapshot). The result is a fresh slice, so the compacted prefix's
// memory can be freed.
func (c *core) entriesAfterSnapshot(index, term uint64) []LogEntry {
	if !c.inLog(index) || c.termAt(index) != term {
		return nil
	}
	return append([]LogEntry(nil), c.log[c.pos(index)+1:]...)
}

// resetLog makes (index, term) the new snapshot point with the given
// entries after it (which must start at index+1).
func (c *core) resetLog(index, term uint64, after []LogEntry) {
	if len(after) > 0 && after[0].Index != index+1 {
		panic(fmt.Sprintf("raft: %s: entries after snapshot %d start at %d", c.id, index, after[0].Index))
	}
	c.snapIndex, c.snapTerm = index, term
	c.log = after
	c.logBytes = 0
	for _, e := range after {
		c.logBytes += entrySize(e)
	}
}
