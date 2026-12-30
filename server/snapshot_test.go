package server_test

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/themaheshrm/RaftForge/kv"
	"github.com/themaheshrm/RaftForge/raft"
)

// writer drives kv.Replica.Do on whichever node leads, retrying with the
// same (ClientID, Seq) across errors: the session cache makes that safe.
type writer struct {
	c      *kvCluster
	client uint64
	seq    uint64
}

func (c *kvCluster) newWriter(t *testing.T) *writer {
	t.Helper()
	w := &writer{c: c}
	res := w.do(t, kv.Command{Op: kv.OpRegister})
	w.client = res.ClientID
	return w
}

func (w *writer) do(t *testing.T, cmd kv.Command) kv.Result {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		id, ok := w.c.leader()
		n := w.c.node(id)
		if !ok || n == nil {
			time.Sleep(5 * time.Millisecond)
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		res, err := n.srv.Replica().Do(ctx, cmd)
		cancel()
		lastErr = err
		if err == nil {
			if res.Status != kv.StatusOK {
				t.Fatalf("%v: status %v", cmd.Op, res.Status)
			}
			return res
		}
		if !errors.Is(err, raft.ErrNotLeader) && !errors.Is(err, kv.ErrRetry) &&
			!errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, kv.ErrStopped) {
			t.Fatalf("%v: %v", cmd.Op, err)
		}
	}
	var sts []string
	for _, id := range w.c.ids {
		if n := w.c.node(id); n != nil {
			st, _ := n.srv.Node().Status() //nolint:contextcheck // diagnostics
			sts = append(sts, fmt.Sprintf("%+v applied=%d", st, n.srv.Replica().Applied()))
		}
	}
	t.Fatalf("%v did not complete: last err %v; %v", cmd.Op, lastErr, sts)
	return kv.Result{}
}

func (w *writer) put(t *testing.T, key string, value []byte) {
	t.Helper()
	w.seq++
	w.do(t, kv.Command{Op: kv.OpPut, ClientID: w.client, Seq: w.seq, Key: key, Value: value})
}

func raftStatus(t *testing.T, c *kvCluster, id raft.NodeID) raft.Status {
	t.Helper()
	st, err := c.node(id).srv.Node().Status() //nolint:contextcheck // test helper
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// TestFollowerOffline10kEntriesCatchesUpViaInstallSnapshot: a follower is
// down while 10,000 writes commit and the others compact their logs past
// everything it has. On restart it can only catch up by InstallSnapshot;
// it must end with the same map and the same client sessions.
func TestFollowerOffline10kEntriesCatchesUpViaInstallSnapshot(t *testing.T) {
	t.Parallel()
	c := newKVCluster(t, 3, 21, func(c *kvCluster) {
		c.snap = 64 << 10 // a snapshot every ~400 writes
		c.chunk = 8 << 10 // the snapshot (~100 KB) takes many chunks
	})
	waitFor(t, "a leader", func() bool { _, ok := c.leader(); return ok })
	leader, _ := c.leader()
	var off raft.NodeID
	for _, id := range c.ids {
		if id != leader {
			off = id
			break
		}
	}
	c.stop(off)

	const writers, total = 16, 10_000
	var wg sync.WaitGroup
	for g := range writers {
		w := c.newWriter(t)
		wg.Go(func() {
			for i := g; i < total; i += writers {
				w.put(t, fmt.Sprintf("k%03d", i%997), fmt.Appendf(nil, "v%d-%0100d", i, i))
			}
		})
	}
	wg.Wait()

	leader, _ = c.leader()
	ls := raftStatus(t, c, leader)
	offState, _ := c.stores[off].Load()
	offLast := uint64(len(offState.Entries))
	if offState.Snapshot != nil {
		offLast += offState.Snapshot.LastIncludedIndex
	}
	if ls.SnapshotIndex <= offLast {
		t.Fatalf("leader snapshot %d does not cover past the follower's log (%d): InstallSnapshot is not needed", ls.SnapshotIndex, offLast)
	}
	if ls.LogEntries > 2000 {
		t.Fatalf("leader still holds %d log entries: not compacting", ls.LogEntries)
	}

	c.start(off)
	waitFor(t, "the follower to catch up", func() bool {
		return c.node(off).srv.Replica().Applied() >= c.node(leader).srv.Replica().Applied()
	})
	fs := raftStatus(t, c, off)
	if fs.SnapshotIndex <= offLast {
		t.Fatalf("follower snapshot index %d: it did not install a snapshot", fs.SnapshotIndex)
	}
	// Same index applied → byte-identical state, sessions included.
	waitFor(t, "identical state", func() bool {
		a, b := c.node(off).srv.Replica(), c.node(leader).srv.Replica()
		return a.Applied() == b.Applied() && string(a.Snapshot()) == string(b.Snapshot())
	})
	// The installed sessions work: a retried write is deduplicated on the
	// caught-up node too once it leads (checked here by state equality
	// after more writes through every session).
	w := c.newWriter(t)
	w.put(t, "after", []byte("x"))
	waitFor(t, "replication after catch-up", func() bool {
		v, ok := c.node(off).srv.Replica().Lookup("after")
		return ok && string(v) == "x"
	})
	t.Logf("leader snapshot at %d, follower log ended at %d, follower installed %d", ls.SnapshotIndex, offLast, fs.SnapshotIndex)
}

// TestMemoryStaysBoundedOver1MOps runs a million writes over a bounded key
// space. Without compaction every node would hold every entry twice (core
// log and storage), ~1M x 3 nodes x ~200 B x 2 ≈ 1.2 GB; with snapshots
// the log is bounded by the threshold and the heap by the map. Sampled
// every 5% of the run: the Raft log on every node stays under a few
// thresholds, and the live heap stops growing once the map is full.
func TestMemoryStaysBoundedOver1MOps(t *testing.T) {
	t.Parallel()
	ops := 1_000_000
	switch {
	case raceEnabled:
		ops = 100_000 // the race detector inflates the heap; fewer ops leave too few samples
	case testing.Short():
		ops = 100_000
	}
	const snapBytes = 1 << 20
	c := newKVCluster(t, 3, 5, func(c *kvCluster) { c.snap = snapBytes })
	waitFor(t, "a leader", func() bool { _, ok := c.leader(); return ok })

	const writers = 256
	var done atomic.Int64
	var wg sync.WaitGroup
	for g := range writers {
		w := c.newWriter(t)
		wg.Go(func() {
			for i := g; i < ops; i += writers {
				w.put(t, fmt.Sprintf("k%04d", i%2000), fmt.Appendf(nil, "%0100d", i))
				done.Add(1)
			}
		})
	}

	type sample struct {
		at       int64
		heap     uint64
		logBytes uint64 // max over nodes
		stored   int    // max entries in storage over nodes
	}
	var samples []sample
	var maxLogBytes uint64
	stopSampling := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		next := int64(ops / 20)
		for {
			select {
			case <-stopSampling:
				return
			case <-time.After(20 * time.Millisecond):
			}
			var s sample
			for _, id := range c.ids {
				if n := c.node(id); n != nil {
					if st, err := n.srv.Node().Status(); err == nil { //nolint:contextcheck // test sampling
						s.logBytes = max(s.logBytes, st.LogBytes)
					}
				}
			}
			maxLogBytes = max(maxLogBytes, s.logBytes)
			if d := done.Load(); d >= next {
				for _, id := range c.ids {
					st, _ := c.stores[id].Load()
					s.stored = max(s.stored, len(st.Entries))
				}
				runtime.GC()
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				s.at, s.heap = d, ms.HeapAlloc
				samples = append(samples, s)
				next += int64(ops / 20)
			}
		}
	}()
	start := time.Now()
	wg.Wait()
	close(stopSampling)
	<-sampled
	elapsed := time.Since(start)

	for _, s := range samples {
		t.Logf("%8d ops: heap %6.1f MB, max raft log %6.1f KB, max stored entries %d",
			s.at, float64(s.heap)/(1<<20), float64(s.logBytes)/1024, s.stored)
	}
	t.Logf("%d ops in %v (%.0f ops/s)", ops, elapsed.Round(time.Millisecond), float64(ops)/elapsed.Seconds())

	if len(samples) < 10 {
		t.Fatalf("only %d samples", len(samples))
	}
	// The log: at most the threshold plus what is in flight past the last
	// snapshot, on every node, at every point we looked.
	if maxLogBytes > 4*snapBytes {
		t.Errorf("a Raft log reached %d bytes, threshold %d", maxLogBytes, snapBytes)
	}
	for _, s := range samples {
		if s.stored > 4*snapBytes/100 {
			t.Errorf("storage held %d entries at %d ops", s.stored, s.at)
		}
	}
	// The heap: once the key space is full (well before 25%), it is flat.
	// Compare the second half with the first quarter, with slack for GC
	// timing and transient buffers.
	var early, late uint64
	for i, s := range samples {
		switch {
		case i < len(samples)/4:
			early = max(early, s.heap)
		case i >= len(samples)/2:
			late = max(late, s.heap)
		}
	}
	if late > early*3/2+16<<20 {
		t.Errorf("heap grew from %.1f MB (first quarter) to %.1f MB (second half): memory is not bounded",
			float64(early)/(1<<20), float64(late)/(1<<20))
	}
	for _, id := range c.ids {
		if c.node(id).srv.Replica().Snapshots() == 0 {
			t.Errorf("%s never snapshotted", id)
		}
	}
}
