package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Op is a state-machine operation.
type Op uint8

// Operations. Register creates a session; Get reads (through the log, so
// it is linearizable); the rest are deduplicated writes.
const (
	OpRegister Op = iota + 1
	OpGet
	OpPut
	OpDelete
	OpCAS
)

func (o Op) String() string {
	switch o {
	case OpRegister:
		return "Register"
	case OpGet:
		return "Get"
	case OpPut:
		return "Put"
	case OpDelete:
		return "Delete"
	case OpCAS:
		return "CAS"
	default:
		return fmt.Sprintf("Op(%d)", uint8(o))
	}
}

// IsWrite reports whether o changes state and so needs a session.
func (o Op) IsWrite() bool { return o == OpPut || o == OpDelete || o == OpCAS }

// Command is one log entry's payload.
type Command struct {
	Op Op
	// Session of a write: (ClientID, Seq) identifies the operation, and a
	// retry carries the same pair.
	ClientID uint64
	Seq      uint64

	Key          string
	Value        []byte // Put value; CAS new value
	Expected     []byte // CAS: expected current value
	ExpectAbsent bool   // CAS: succeed only if the key does not exist

	// Nonce identifies the proposal (not the operation) so the replica that
	// proposed it can find the waiting caller. A client retry is a new
	// proposal with a new nonce. The state machine ignores it.
	Nonce uint64
}

const commandVersion = 1

// Encode serializes c.
func (c Command) Encode() []byte {
	b := make([]byte, 0, 32+len(c.Key)+len(c.Value)+len(c.Expected))
	b = append(b, commandVersion, byte(c.Op))
	b = binary.AppendUvarint(b, c.ClientID)
	b = binary.AppendUvarint(b, c.Seq)
	b = binary.AppendUvarint(b, c.Nonce)
	b = appendBytes(b, []byte(c.Key))
	b = appendBytes(b, c.Value)
	b = appendBytes(b, c.Expected)
	if c.ExpectAbsent {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	return b
}

// ErrBadCommand reports an undecodable command.
var ErrBadCommand = errors.New("kv: bad command encoding")

// DecodeCommand parses an encoded Command. The result does not alias b.
func DecodeCommand(b []byte) (Command, error) {
	d := reader{b: b}
	if v := d.byte(); v != commandVersion {
		return Command{}, fmt.Errorf("%w: version %d", ErrBadCommand, v)
	}
	c := Command{Op: Op(d.byte())}
	c.ClientID, c.Seq, c.Nonce = d.uvarint(), d.uvarint(), d.uvarint()
	c.Key = string(d.bytes())
	c.Value, c.Expected = d.bytes(), d.bytes()
	c.ExpectAbsent = d.byte() == 1
	if d.err == nil && len(d.b) != 0 {
		d.err = fmt.Errorf("%w: %d trailing bytes", ErrBadCommand, len(d.b))
	}
	if d.err == nil && (c.Op < OpRegister || c.Op > OpCAS) {
		d.err = fmt.Errorf("%w: unknown op %d", ErrBadCommand, c.Op)
	}
	return c, d.err
}

func appendBytes(b, v []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(v)))
	return append(b, v...)
}

// reader decodes the formats in this package; the first error sticks.
type reader struct {
	b   []byte
	err error
}

func (r *reader) fail(what string) {
	if r.err == nil {
		r.err = fmt.Errorf("%w: truncated %s", ErrBadCommand, what)
	}
}

func (r *reader) byte() byte {
	if r.err != nil || len(r.b) == 0 {
		r.fail("byte")
		return 0
	}
	v := r.b[0]
	r.b = r.b[1:]
	return v
}

func (r *reader) uvarint() uint64 {
	if r.err != nil {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.fail("varint")
		return 0
	}
	r.b = r.b[n:]
	return v
}

// bytes returns a copy (nil for length 0).
func (r *reader) bytes() []byte {
	n := r.uvarint()
	if r.err != nil {
		return nil
	}
	if n > uint64(len(r.b)) {
		r.fail("bytes")
		return nil
	}
	var out []byte
	if n > 0 {
		out = append([]byte(nil), r.b[:n]...)
	}
	r.b = r.b[n:]
	return out
}
