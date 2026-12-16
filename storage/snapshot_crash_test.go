package storage

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/themaheshrm/RaftForge/kv"
	"github.com/themaheshrm/RaftForge/raft"
	"github.com/themaheshrm/RaftForge/transport/inmem"
)

// TestCrashDuringSnapshotWriteRecoversConsistentState runs the real stack
// (raft.Node + kv.Replica on a WAL Store) with snapshots every few KB, and
// crashes the process inside the Nth SaveSnapshot at each step of its
// write sequence, including a half-written temporary snapshot file. After
// recovery from the directory alone:
//
//   - every acknowledged write is there, with exactly its value (the one
//     write in flight at the crash may or may not have landed);
//   - client sessions survived, from the snapshot or the log: re-sending
//     the last applied request is answered from the session cache, not
//     applied a second time;
//   - the node keeps working, and keeps snapshotting.
func TestCrashDuringSnapshotWriteRecoversConsistentState(t *testing.T) {
	t.Parallel()
	for _, point := range []string{"snapshot-tmp-written", "snapshot-tmp-torn", "snapshot-renamed", "wal-tmp-written"} {
		for _, nth := range []int{1, 4} { // the first snapshot, or one replacing an older one
			t.Run(fmt.Sprintf("%s/snapshot#%d", point, nth), func(t *testing.T) {
				t.Parallel()
				crashDuringSnapshot(t, point, nth)
			})
		}
	}
}

type snapNode struct {
	node    *raft.Node
	replica *kv.Replica
	net     *inmem.Network
	store   *Store
}

func startSnapNode(t *testing.T, dir string, f *faults) *snapNode {
	t.Helper()
	store, err := open(dir, f)
	if err != nil {
		t.Fatalf("recover: %v", err)
	}
	net := inmem.New(inmem.Options{Seed: 1})
	node, err := raft.NewNode(raft.Config{
		ID: "n1", Peers: []raft.NodeID{"n1"},
		ElectionTimeoutMin: electMin, ElectionTimeoutMax: electMax, HeartbeatInterval: heartbeat,
		Clock: raft.RealClock(), Rand: rand.New(rand.NewPCG(1, 2)),
		Transport: net.Endpoint("n1"), Storage: store,
	})
	if err != nil {
		t.Fatal(err)
	}
	net.Register("n1", node)
	sn := &snapNode{node: node, replica: kv.NewReplica(node, kv.ReplicaConfig{SnapshotBytes: 4 << 10}), net: net, store: store}
	deadline := time.Now().Add(5 * time.Second)
	for {
		if st, err := node.Status(); err == nil && st.Role == raft.Leader { //nolint:contextcheck // test polling
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no leader")
		}
		time.Sleep(5 * time.Millisecond)
	}
	return sn
}

func (sn *snapNode) stop() error {
	err := sn.node.Stop()
	<-sn.replica.Done()
	sn.net.Close()
	_ = sn.store.Close() // the crashed store's error is already sticky
	return err
}

func (sn *snapNode) do(c kv.Command) (kv.Result, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return sn.replica.Do(ctx, c)
}

func crashDuringSnapshot(t *testing.T, point string, nth int) {
	dir := t.TempDir()
	hookPoint := point
	if point == "snapshot-tmp-torn" {
		hookPoint = "snapshot-tmp-written" // crash there, then tear the file
	}
	snapshots, fired := 0, false
	f := &faults{skipSync: true, crashAt: func(p string) bool {
		if p == "snapshot-tmp-written" {
			snapshots++ // the first step of every SaveSnapshot
		}
		if p == hookPoint && snapshots == nth && !fired {
			fired = true
			return true
		}
		return false
	}}

	sn := startSnapNode(t, dir, f)
	reg, err := sn.do(kv.Command{Op: kv.OpRegister})
	if err != nil {
		t.Fatal(err)
	}
	client := reg.ClientID
	key := func(seq uint64) string { return fmt.Sprintf("k%02d", seq%37) }
	val := func(seq uint64) []byte { return fmt.Appendf(nil, "v%d-%s", seq, make([]byte, 64)) }

	acked := map[string]string{}
	var lastAcked, seq uint64
	for seq = 1; ; seq++ {
		if seq > 20_000 {
			t.Fatal("never reached the crash point")
		}
		res, err := sn.do(kv.Command{Op: kv.OpPut, ClientID: client, Seq: seq, Key: key(seq), Value: val(seq)})
		if err != nil {
			select {
			case <-sn.node.Done():
			default:
				t.Fatalf("write %d failed without a crash: %v", seq, err)
			}
			break
		}
		if res.Status != kv.StatusOK {
			t.Fatalf("write %d: status %v", seq, res.Status)
		}
		acked[key(seq)] = string(val(seq))
		lastAcked = seq
	}
	inflight := seq
	if err := sn.stop(); err == nil {
		t.Fatal("node stopped without the storage failure")
	}
	if !fired {
		t.Fatal("crash hook did not fire")
	}
	if point == "snapshot-tmp-torn" {
		tmp := filepath.Join(dir, snapName+tmpExt)
		fi, err := os.Stat(tmp)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(tmp, fi.Size()/2); err != nil {
			t.Fatal(err)
		}
	}

	// Recover from the directory alone.
	sn = startSnapNode(t, dir, &faults{skipSync: true})
	defer func() { _ = sn.stop() }()
	// A new registration commits behind everything recovered: once it is
	// applied, so is the whole log.
	if _, err := sn.do(kv.Command{Op: kv.OpRegister}); err != nil {
		t.Fatal(err)
	}
	landed := false
	for seq := uint64(0); seq < 37; seq++ {
		k := key(seq)
		got, ok := sn.replica.Lookup(k)
		want, wantOK := acked[k]
		switch {
		case k == key(inflight) && string(got) == string(val(inflight)):
			landed = true
		case ok != wantOK || string(got) != want:
			t.Fatalf("%s = %q (found %v) after recovery, want acknowledged %q (found %v)", k, got, ok, want, wantOK)
		}
	}
	// The session survived: re-sending the last applied request is a
	// duplicate, answered from the cache, and changes nothing.
	resend := lastAcked
	if landed {
		resend = inflight
	}
	before := sn.replica.Stats()
	res, err := sn.do(kv.Command{Op: kv.OpPut, ClientID: client, Seq: resend, Key: key(resend), Value: []byte("DUPLICATE")})
	if err != nil {
		t.Fatal(err)
	}
	after := sn.replica.Stats()
	if res.Status != kv.StatusOK || after.Duplicates != before.Duplicates+1 || after.Writes != before.Writes {
		t.Fatalf("re-sent seq %d: status %v, stats %+v -> %+v: the session was lost and the write re-applied", resend, res.Status, before, after)
	}
	if got, _ := sn.replica.Lookup(key(resend)); string(got) == "DUPLICATE" {
		t.Fatal("duplicate request was applied")
	}
	// Still working, and still compacting.
	start := sn.replica.Snapshots()
	for s := resend + 1; sn.replica.Snapshots() == start; s++ {
		if s > resend+5000 {
			t.Fatal("no snapshot after recovery")
		}
		if res, err := sn.do(kv.Command{Op: kv.OpPut, ClientID: client, Seq: s, Key: key(s), Value: val(s)}); err != nil || res.Status != kv.StatusOK {
			t.Fatalf("write after recovery: %v %v", res.Status, err)
		}
	}
	t.Logf("crashed in snapshot #%d after %d acked writes (in-flight landed: %v)", nth, lastAcked, landed)
}
