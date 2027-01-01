package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"

	"github.com/themaheshrm/RaftForge/raft"
)

// ---- frames ----------------------------------------------------------------
//
// A frame is the unit of writing and of checksumming:
//
//	offset  size  field
//	0       4     payload length, little-endian (> 0)
//	4       4     CRC-32C of the payload
//	8       4     CRC-32C of bytes 0..7 (the header checksum)
//	12      len   payload
//
// The header has its own checksum so a reader can trust the length before
// reading the payload: a corrupted length is detected, not followed. That
// also makes "is there a valid frame at offset X?" cheap to ask, which
// recovery uses to tell a torn tail from corruption (see recover in wal.go).

const (
	frameHeaderSize = 12
	maxPayload      = 1<<31 - 1
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt reports damage that is not a torn tail write: bytes that were
// fsynced (and so acknowledged) no longer read back correctly. Recovery
// refuses to continue rather than silently drop acknowledged state.
var ErrCorrupt = errors.New("storage: corrupt")

func appendFrame(dst, payload []byte) []byte {
	if len(payload) == 0 || len(payload) > maxPayload {
		panic(fmt.Sprintf("storage: payload size %d out of range", len(payload)))
	}
	var h [frameHeaderSize]byte
	binary.LittleEndian.PutUint32(h[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(h[4:8], crc32.Checksum(payload, castagnoli))
	binary.LittleEndian.PutUint32(h[8:12], crc32.Checksum(h[0:8], castagnoli))
	dst = append(dst, h[:]...)
	return append(dst, payload...)
}

// readFrame decodes the frame at the start of b. ok is false if b does not
// start with a complete, intact frame (short, bad header, bad payload CRC).
func readFrame(b []byte) (payload []byte, size int, ok bool) {
	if len(b) < frameHeaderSize {
		return nil, 0, false
	}
	if crc32.Checksum(b[0:8], castagnoli) != binary.LittleEndian.Uint32(b[8:12]) {
		return nil, 0, false
	}
	n := binary.LittleEndian.Uint32(b[0:4])
	if n == 0 || n > maxPayload || uint64(n) > uint64(len(b)-frameHeaderSize) {
		return nil, 0, false
	}
	p := b[frameHeaderSize : frameHeaderSize+int(n)]
	if crc32.Checksum(p, castagnoli) != binary.LittleEndian.Uint32(b[4:8]) {
		return nil, 0, false
	}
	return p, frameHeaderSize + int(n), true
}

// ---- records ---------------------------------------------------------------
//
// A WAL frame's payload is one record: a type byte, then uvarint fields.

type recType byte

const (
	// recState: currentTerm, votedFor. The latest one wins.
	recState recType = iota + 1
	// recEntries: count, then per entry index, term, type, len(data), data.
	recEntries
	// recTruncate: from. Deletes stored entries with Index >= from.
	recTruncate
	// recBase: index, term. Written first in a WAL rewritten by
	// SaveSnapshot: the entries that follow start at index+1.
	recBase
	// recSnapshot: index, term, len(data), data. Only in the snapshot file.
	recSnapshot
)

type encoder struct{ b []byte }

func (e *encoder) u64(v uint64)   { e.b = binary.AppendUvarint(e.b, v) }
func (e *encoder) bytes(v []byte) { e.u64(uint64(len(v))); e.b = append(e.b, v...) }

func encodeState(term uint64, votedFor raft.NodeID) []byte {
	e := encoder{b: []byte{byte(recState)}}
	e.u64(term)
	e.bytes([]byte(votedFor))
	return e.b
}

func encodeEntries(entries []raft.LogEntry) []byte {
	size := 1 + binary.MaxVarintLen64
	for _, en := range entries {
		size += 4*binary.MaxVarintLen64 + len(en.Data)
	}
	body := make([]byte, 0, size)
	for _, en := range entries {
		body = appendEntry(body, en)
	}
	return entriesPayload(uint64(len(entries)), body)
}

// appendEntry appends one entry of a recEntries record to dst.
func appendEntry(dst []byte, en raft.LogEntry) []byte {
	e := encoder{b: dst}
	e.u64(en.Index)
	e.u64(en.Term)
	e.u64(uint64(en.Type))
	e.bytes(en.Data)
	return e.b
}

// entriesPayload is a recEntries record of count encoded entries.
func entriesPayload(count uint64, body []byte) []byte {
	e := encoder{b: make([]byte, 0, 1+binary.MaxVarintLen64+len(body))}
	e.b = append(e.b, byte(recEntries))
	e.u64(count)
	return append(e.b, body...)
}

func encodeIndexTerm(t recType, index, term uint64) []byte {
	e := encoder{b: []byte{byte(t)}}
	e.u64(index)
	e.u64(term)
	return e.b
}

func encodeTruncate(from uint64) []byte {
	e := encoder{b: []byte{byte(recTruncate)}}
	e.u64(from)
	return e.b
}

func encodeSnapshot(s raft.Snapshot) []byte {
	e := encoder{b: make([]byte, 0, 1+3*binary.MaxVarintLen64+len(s.Data))}
	e.b = append(e.b, byte(recSnapshot))
	e.u64(s.LastIncludedIndex)
	e.u64(s.LastIncludedTerm)
	e.bytes(s.Data)
	if len(s.Config) > 0 { // optional trailing field; absent in older files
		e.bytes(s.Config)
	}
	return e.b
}

// decoder reads uvarint fields; the first error sticks.
type decoder struct {
	b   []byte
	err error
}

func (d *decoder) u64() uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.err = fmt.Errorf("%w: bad varint", ErrCorrupt)
		return 0
	}
	d.b = d.b[n:]
	return v
}

// bytes returns a copy, so decoded records never alias the read buffer.
func (d *decoder) bytes() []byte {
	n := d.u64()
	if d.err != nil {
		return nil
	}
	if n > uint64(len(d.b)) {
		d.err = fmt.Errorf("%w: field length %d exceeds record", ErrCorrupt, n)
		return nil
	}
	var out []byte
	if n > 0 {
		out = append([]byte(nil), d.b[:n]...)
	}
	d.b = d.b[n:]
	return out
}

func (d *decoder) done() error {
	if d.err == nil && len(d.b) != 0 {
		d.err = fmt.Errorf("%w: %d trailing bytes in record", ErrCorrupt, len(d.b))
	}
	return d.err
}

func decodeEntries(d *decoder) []raft.LogEntry {
	n := d.u64()
	if d.err != nil {
		return nil
	}
	if n > uint64(len(d.b)) { // every entry takes at least one byte
		d.err = fmt.Errorf("%w: entry count %d exceeds record", ErrCorrupt, n)
		return nil
	}
	out := make([]raft.LogEntry, 0, n)
	for range n {
		e := raft.LogEntry{Index: d.u64(), Term: d.u64()}
		e.Type = raft.EntryType(d.u64())
		e.Data = d.bytes()
		if d.err != nil {
			return nil
		}
		out = append(out, e)
	}
	return out
}
