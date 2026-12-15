package storage

import (
	"context"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/themaheshrm/RaftForge/raft"
	"github.com/themaheshrm/RaftForge/transport/inmem"
)

// Run with: go test -run '^$' -bench . -benchtime 2000x ./storage/
//
// ns/op is per ENTRY in both benchmarks, so the rows compare directly.

const benchEntrySize = 128

// BenchmarkWALAppend: the raw cost of durability. Every AppendLog is one
// write and one fsync, so the per-entry cost is fsync latency divided by
// entries per call: batching is the only lever.
func BenchmarkWALAppend(b *testing.B) {
	for _, per := range []int{1, 8, 64, 256} {
		b.Run(fmt.Sprintf("entries-per-fsync=%d", per), func(b *testing.B) {
			s, err := Open(b.TempDir())
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = s.Close() }()
			data := make([]byte, benchEntrySize)
			batch := make([]raft.LogEntry, per)
			next := uint64(1)
			fsyncs := 0
			b.SetBytes(benchEntrySize)
			b.ResetTimer()
			for done := 0; done < b.N; done += per {
				n := min(per, b.N-done)
				for i := range n {
					batch[i] = raft.LogEntry{Index: next, Term: 1, Data: data}
					next++
				}
				if err := s.AppendLog(batch[:n]); err != nil {
					b.Fatal(err)
				}
				fsyncs++
			}
			b.StopTimer()
			sec := b.Elapsed().Seconds()
			b.ReportMetric(float64(b.N)/sec, "entries/s")
			b.ReportMetric(float64(fsyncs)/sec, "fsyncs/s")
		})
	}
}

// BenchmarkClusterCommit: end-to-end commit throughput of a 3-node cluster
// on real WAL stores (fsync on every node), with 64 concurrent clients that
// each wait for their entry to be applied on the leader before sending the
// next. MaxProposalBatch=1 is the no-group-commit baseline.
func BenchmarkClusterCommit(b *testing.B) {
	for _, batch := range []int{1, 256} {
		b.Run(fmt.Sprintf("MaxProposalBatch=%d", batch), func(b *testing.B) {
			benchCluster(b, batch, 64)
		})
	}
}

func benchCluster(b *testing.B, batch, clients int) {
	net := inmem.New(inmem.Options{Seed: 1})
	defer net.Close()
	ids := []raft.NodeID{"n1", "n2", "n3"}
	root := b.TempDir()
	nodes := map[raft.NodeID]*raft.Node{}
	var applied sync.WaitGroup
	// The leader's applied index, and a cond to wait on it.
	var mu sync.Mutex
	cond := sync.NewCond(&mu)
	appliedIdx := map[raft.NodeID]uint64{}
	for i, id := range ids {
		s, err := Open(filepath.Join(root, string(id)))
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		n, err := raft.NewNode(raft.Config{
			ID: id, Peers: ids,
			// Generous timeouts: fsync latency must not cause elections.
			ElectionTimeoutMin: 500 * time.Millisecond, ElectionTimeoutMax: time.Second, HeartbeatInterval: 50 * time.Millisecond,
			MaxProposalBatch: batch, MaxEntriesPerAppend: 256,
			Clock: raft.RealClock(), Rand: rand.New(rand.NewPCG(uint64(i), 1)),
			Transport: net.Endpoint(id), Storage: s,
		})
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = n.Stop() }()
		nodes[id] = n
		net.Register(id, n)
		applied.Go(func() {
			for m := range n.ApplyCh() {
				mu.Lock()
				appliedIdx[id] = m.Index
				cond.Broadcast()
				mu.Unlock()
			}
		})
	}
	defer applied.Wait()

	var leader *raft.Node
	var leaderID raft.NodeID
	for deadline := time.Now().Add(5 * time.Second); leader == nil; {
		for id, n := range nodes {
			if s, _ := n.Status(); s.Role == raft.Leader {
				leader, leaderID = n, id
			}
		}
		if time.Now().After(deadline) {
			b.Fatal("no leader")
		}
		time.Sleep(10 * time.Millisecond)
	}

	data := make([]byte, benchEntrySize)
	var issued atomic.Int64
	var wg sync.WaitGroup
	b.SetBytes(benchEntrySize)
	b.ResetTimer()
	for range clients {
		wg.Go(func() {
			for issued.Add(1) <= int64(b.N) {
				idx, _, err := leader.Propose(context.Background(), data)
				if err != nil {
					b.Error(err)
					return
				}
				mu.Lock()
				for appliedIdx[leaderID] < idx {
					cond.Wait()
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	b.StopTimer()
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "commits/s")
	for _, n := range nodes {
		_ = n.Stop() // close ApplyChs so the appliers finish
	}
}
