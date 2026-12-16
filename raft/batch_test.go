package raft_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/themaheshrm/RaftForge/raft"
	"github.com/themaheshrm/RaftForge/transport/inmem"
)

// slowStorage makes every AppendLog take a while, like an fsync, and
// counts the calls.
type slowStorage struct {
	*raft.MemoryStorage
	delay   time.Duration
	appends atomic.Int64
}

func (s *slowStorage) AppendLog(es []raft.LogEntry) error {
	time.Sleep(s.delay)
	s.appends.Add(1)
	return s.MemoryStorage.AppendLog(es)
}

// TestProposalsAreGroupCommitted: proposals that queue up while the leader
// is inside one slow AppendLog are appended together by the next one. Each
// still gets its own consecutive index; MaxProposalBatch=1 turns it off.
func TestProposalsAreGroupCommitted(t *testing.T) {
	t.Parallel()
	const proposers = 64
	for _, batch := range []int{1, 0} {
		t.Run(fmt.Sprint("MaxProposalBatch=", batch), func(t *testing.T) {
			t.Parallel()
			net := inmem.New(inmem.Options{Seed: 1})
			defer net.Close()
			store := &slowStorage{MemoryStorage: raft.NewMemoryStorage(), delay: 2 * time.Millisecond}
			node, err := raft.NewNode(raft.Config{
				ID: "n1", Peers: []raft.NodeID{"n1"},
				ElectionTimeoutMin: electMin, ElectionTimeoutMax: electMax, HeartbeatInterval: heartbeat,
				MaxProposalBatch: batch,
				Clock:            raft.RealClock(), Rand: rand.New(rand.NewPCG(1, 2)),
				Transport: net.Endpoint("n1"), Storage: store,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = node.Stop() }()
			go func() { // drain applies so the apply buffer never matters
				for range node.ApplyCh() {
				}
			}()
			deadline := time.Now().Add(2 * time.Second)
			for {
				if s, _ := node.Status(); s.Role == raft.Leader {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("single node did not elect itself")
				}
				time.Sleep(5 * time.Millisecond)
			}
			before := store.appends.Load() // the leader's no-op

			var wg sync.WaitGroup
			idx := make([]uint64, proposers)
			for i := range proposers {
				wg.Go(func() {
					ix, _, err := node.Propose(context.Background(), fmt.Appendf(nil, "cmd-%d", i))
					if err != nil {
						t.Errorf("propose %d: %v", i, err)
					}
					idx[i] = ix
				})
			}
			wg.Wait()
			calls := store.appends.Load() - before

			slices.Sort(idx)
			for i := 1; i < len(idx); i++ {
				if idx[i] != idx[i-1]+1 {
					t.Fatalf("indexes not consecutive and distinct: %v", idx)
				}
			}
			t.Logf("%d proposals took %d AppendLog calls", proposers, calls)
			if batch == 1 && calls != proposers {
				t.Fatalf("batching disabled: %d AppendLog calls for %d proposals, want one each", calls, proposers)
			}
			if batch == 0 && calls > proposers/4 {
				t.Fatalf("group commit: %d AppendLog calls for %d concurrent proposals, want far fewer", calls, proposers)
			}
		})
	}
}
