package raft_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/themaheshrm/RaftForge/raft"
	"github.com/themaheshrm/RaftForge/transport/inmem"
)

// lazyStorage is a BatchStorage that remembers how far its log is durable:
// inside a batch, appended entries are not until Sync.
type lazyStorage struct {
	*raft.MemoryStorage
	batching      bool
	last, durable atomic.Uint64
	lazyAppends   atomic.Int64
}

func (s *lazyStorage) BeginBatch() { s.batching = true }

func (s *lazyStorage) AppendLog(es []raft.LogEntry) error {
	time.Sleep(200 * time.Microsecond) // let inputs queue up
	if err := s.MemoryStorage.AppendLog(es); err != nil {
		return err
	}
	s.last.Store(es[len(es)-1].Index)
	if s.batching {
		s.lazyAppends.Add(1)
	} else {
		s.durable.Store(s.last.Load())
	}
	return nil
}

func (s *lazyStorage) Sync() error {
	s.batching = false
	time.Sleep(200 * time.Microsecond) // the window in which an early reply would be caught
	s.durable.Store(s.last.Load())
	return nil
}

// checkedHandler fails the test if a follower acknowledges entries that
// are not yet durable.
type checkedHandler struct {
	raft.Handler
	t *testing.T
	s *lazyStorage
}

func (h checkedHandler) HandleAppendEntries(ctx context.Context, a *raft.AppendEntriesArgs) (*raft.AppendEntriesReply, error) {
	r, err := h.Handler.HandleAppendEntries(ctx, a)
	if err == nil && r.Success {
		if want := a.PrevLogIndex + uint64(len(a.Entries)); h.s.durable.Load() < want {
			h.t.Errorf("acknowledged entry %d with only %d durable", want, h.s.durable.Load())
		}
	}
	return r, err
}

// With GroupSync, several inputs share one fsync, and still nothing is
// acknowledged before it: not a follower's reply, not a Propose, not an
// applied entry.
func TestGroupSyncReleasesNothingBeforeFsync(t *testing.T) {
	t.Parallel()
	net := inmem.New(inmem.Options{Seed: 1})
	defer net.Close()
	ids := []raft.NodeID{"n1", "n2", "n3"}
	nodes := map[raft.NodeID]*raft.Node{}
	stores := map[raft.NodeID]*lazyStorage{}
	for i, id := range ids {
		s := &lazyStorage{MemoryStorage: raft.NewMemoryStorage()}
		n, err := raft.NewNode(raft.Config{
			ID: id, Peers: ids,
			ElectionTimeoutMin: 500 * time.Millisecond, ElectionTimeoutMax: time.Second, HeartbeatInterval: 50 * time.Millisecond,
			GroupSync: true, MaxInflightAppends: 4, MaxEntriesPerAppend: 2,
			Clock: raft.RealClock(), Rand: rand.New(rand.NewPCG(uint64(i), 7)),
			Transport: net.Endpoint(id), Storage: s,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = n.Stop() }()
		nodes[id], stores[id] = n, s
		net.Register(id, checkedHandler{Handler: n, t: t, s: s})
		go func() {
			for m := range n.ApplyCh() {
				if s.durable.Load() < m.Index {
					t.Errorf("%s applied %d with only %d durable", id, m.Index, s.durable.Load())
				}
			}
		}()
	}
	var leader raft.NodeID
	for deadline := time.Now().Add(5 * time.Second); leader == ""; time.Sleep(10 * time.Millisecond) {
		for id, n := range nodes {
			if s, _ := n.Status(); s.Role == raft.Leader {
				leader = id
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("no leader")
		}
	}
	var wg sync.WaitGroup
	for c := range 32 {
		wg.Go(func() {
			for i := range 20 {
				idx, _, err := nodes[leader].Propose(context.Background(), fmt.Appendf(nil, "%d-%d", c, i))
				if err != nil {
					t.Errorf("propose: %v", err)
					return
				}
				if stores[leader].durable.Load() < idx {
					t.Errorf("Propose returned %d with only %d durable", idx, stores[leader].durable.Load())
				}
			}
		})
	}
	wg.Wait()
	var lazy int64
	for _, s := range stores {
		lazy += s.lazyAppends.Load()
	}
	if lazy == 0 {
		t.Fatal("no append was ever batched: the test exercised nothing")
	}
}
