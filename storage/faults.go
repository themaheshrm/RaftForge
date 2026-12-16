package storage

import "errors"

// errCrashed is what a Store returns after a simulated crash.
var errCrashed = errors.New("storage: simulated crash")

// faults injects failures for tests. A nil *faults (production) injects
// nothing.
type faults struct {
	// tear, if set, sees every WAL frame before it is written. Returning
	// crash=true simulates power loss during that write: only `persisted`
	// (any byte string: a prefix, a prefix padded with zeros, ...) is
	// written, and the Store then fails as if the process had died.
	tear func(frame []byte) (persisted []byte, crash bool)
	// crashAt, if set, is asked at named points inside SaveSnapshot;
	// returning true stops there as if the process had died.
	crashAt func(point string) bool
	// syncErr, if set, runs before each WAL fsync; a non-nil result fails it.
	syncErr func() error
	// skipSync turns WAL fsyncs into no-ops. Crash tests simulate power
	// loss by choosing what bytes "persisted" (tear), which does not
	// depend on fsync, so they skip its cost to run thousands of calls.
	skipSync bool
}

func (s *Store) crash(point string) bool {
	return s.faults != nil && s.faults.crashAt != nil && s.faults.crashAt(point)
}
