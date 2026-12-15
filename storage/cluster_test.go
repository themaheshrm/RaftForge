package storage

import (
	"context"
	"errors"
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

// TestClusterCrashRestartNeverLosesCommittedEntries runs a real 3-node
// cluster on WAL stores, keeps proposing, and repeatedly crashes a random
// node: either mid-write (a torn frame, the store fails, the node stops on
// the fatal storage error) or abruptly between events. Each crashed node
// restarts from its directory, recovering whatever reached disk.
//
// Checked throughout: an index is never applied with two different
// commands (on any node, in any incarnation). Checked at the end, after
// every node is back and has applied a final command: every command that
// was ever applied anywhere is applied at the same index by every node,
// and is on every node's disk. Committed means never lost.
func TestClusterCrashRestartNeverLosesCommittedEntries(t *testing.T) {
	t.Parallel()
	for seed := range uint64(2) {
		t.Run(fmt.Sprint("seed=", seed), func(t *testing.T) {
			t.Parallel()
			runCrashCluster(t, seed)
		})
	}
}

const (
	electMin  = 100 * time.Millisecond
	electMax  = 200 * time.Millisecond
	heartbeat = 20 * time.Millisecond
)

type crashNode struct {
	dir   string
	store *Store
	node  *raft.Node
	tear  *atomic.Bool // armed: the next WAL write is torn
	gen   int
}

type crashCluster struct {
	t   *testing.T
	net *inmem.Network
	ids []raft.NodeID
	r   *rand.Rand // test goroutine only

	mu        sync.Mutex
	nodes     map[raft.NodeID]*crashNode
	applied   map[raft.NodeID]map[uint64]string // current incarnation
	committed map[uint64]string                 // across all nodes and incarnations
	appliers  sync.WaitGroup
	starts    int
}

func runCrashCluster(t *testing.T, seed uint64) {
	c := &crashCluster{
		t: t, net: inmem.New(inmem.Options{Seed: seed}), r: rand.New(rand.NewPCG(seed, 3)),
		nodes: map[raft.NodeID]*crashNode{}, applied: map[raft.NodeID]map[uint64]string{},
		committed: map[uint64]string{},
	}
	root := t.TempDir()
	for i := range 3 {
		id := raft.NodeID(fmt.Sprintf("n%d", i+1))
		c.ids = append(c.ids, id)
		c.nodes[id] = &crashNode{dir: filepath.Join(root, string(id))}
	}
	for _, id := range c.ids {
		c.start(id)
	}
	defer func() {
		for _, id := range c.ids {
			c.kill(id)
		}
		c.net.Close()
		c.appliers.Wait()
	}()

	// Clients: propose to whoever is leader, as fast as it goes.
	ctx, stop := context.WithCancel(context.Background())
	var clients sync.WaitGroup
	var seq atomic.Int64
	for range 4 {
		clients.Go(func() {
			for ctx.Err() == nil {
				for _, id := range c.ids {
					if n := c.node(id); n != nil {
						pctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
						_, _, _ = n.Propose(pctx, fmt.Appendf(nil, "c%d", seq.Add(1)))
						cancel()
					}
				}
				time.Sleep(time.Millisecond)
			}
		})
	}

	// Chaos: one node down at a time (a majority stays up and makes
	// progress), down for a random while, crashed in a random way.
	crashes, torn := 0, 0
	end := time.Now().Add(1500 * time.Millisecond)
	for time.Now().Before(end) {
		time.Sleep(time.Duration(50+c.r.IntN(150)) * time.Millisecond)
		id := c.ids[c.r.IntN(len(c.ids))]
		c.mu.Lock()
		cn := c.nodes[id]
		c.mu.Unlock()
		if c.r.IntN(2) == 0 {
			cn.tear.Store(true) // dies on its next write, mid-frame
			select {
			case <-cn.node.Done():
				torn++
			case <-time.After(300 * time.Millisecond):
				cn.tear.Store(false) // idle follower: crash it abruptly instead
			}
		}
		c.kill(id)
		crashes++
		time.Sleep(time.Duration(c.r.IntN(150)) * time.Millisecond)
		c.start(id)
	}
	stop()
	clients.Wait()
	t.Logf("%d crashes (%d torn mid-write), %d starts, %d commands committed", crashes, torn, c.starts, len(c.committedCopy()))

	// Liveness and convergence: a final command reaches every node, which
	// also carries the final commitIndex to the followers.
	c.commitOnAll("final", 10*time.Second)
	committed := c.committedCopy()
	if len(committed) < 2 {
		t.Fatalf("only %d commands committed; the workload did not run", len(committed))
	}
	for _, id := range c.ids {
		got := c.appliedCopy(id)
		for idx, cmd := range committed {
			if got[idx] != cmd {
				t.Fatalf("%s: index %d is %q, but %q was committed there: a committed entry was lost", id, idx, got[idx], cmd)
			}
		}
		st, err := load(c.nodes[id].dir)
		if err != nil {
			t.Fatal(err)
		}
		onDisk := map[uint64]string{}
		for _, e := range st.Entries {
			onDisk[e.Index] = string(e.Data)
		}
		for idx, cmd := range committed {
			if onDisk[idx] != cmd {
				t.Fatalf("%s's WAL has %q at index %d, want committed %q", id, onDisk[idx], idx, cmd)
			}
		}
	}
}

func (c *crashCluster) start(id raft.NodeID) {
	c.t.Helper()
	c.mu.Lock()
	cn := c.nodes[id]
	c.starts++
	seed := uint64(c.starts)
	c.mu.Unlock()

	tear := &atomic.Bool{}
	r := rand.New(rand.NewPCG(seed, 9)) // used only by tear, on the node's loop
	store, err := open(cn.dir, &faults{tear: func(f []byte) ([]byte, bool) {
		if !tear.CompareAndSwap(true, false) {
			return nil, false
		}
		return f[:r.IntN(len(f))], true
	}})
	if err != nil {
		c.t.Fatalf("recover %s: %v", id, err)
	}
	node, err := raft.NewNode(raft.Config{
		ID: id, Peers: c.ids,
		ElectionTimeoutMin: electMin, ElectionTimeoutMax: electMax, HeartbeatInterval: heartbeat,
		PreVote: true,
		Clock:   raft.RealClock(), Rand: rand.New(rand.NewPCG(seed, 5)),
		Transport: c.net.Endpoint(id), Storage: store,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	c.mu.Lock()
	cn.store, cn.node, cn.tear = store, node, tear
	cn.gen++
	gen := cn.gen
	c.applied[id] = map[uint64]string{}
	c.mu.Unlock()
	c.appliers.Add(1)
	go c.consume(id, gen, node.ApplyCh())
	c.net.Register(id, node)
}

// kill stops the node (it may already have died of a torn write) and
// closes its store, leaving on disk exactly what was written.
func (c *crashCluster) kill(id raft.NodeID) {
	c.mu.Lock()
	cn := c.nodes[id]
	node, store := cn.node, cn.store
	cn.node, cn.store = nil, nil
	c.mu.Unlock()
	if node == nil {
		return
	}
	c.net.Unregister(id)
	if err := node.Stop(); err != nil && !errors.Is(err, errCrashed) {
		c.t.Errorf("%s stopped with %v", id, err)
	}
	if err := store.Close(); err != nil {
		c.t.Errorf("close %s: %v", id, err)
	}
}

func (c *crashCluster) consume(id raft.NodeID, gen int, ch <-chan raft.ApplyMsg) {
	defer c.appliers.Done()
	last := uint64(0)
	for m := range ch {
		c.mu.Lock()
		if c.nodes[id].gen == gen {
			if m.Index <= last {
				c.t.Errorf("%s applied index %d after %d", id, m.Index, last)
			}
			last = m.Index
			cmd := string(m.Command)
			if prev, ok := c.committed[m.Index]; ok && prev != cmd {
				c.t.Errorf("index %d applied as %q on %s but %q elsewhere", m.Index, cmd, id, prev)
			}
			c.committed[m.Index] = cmd
			c.applied[id][m.Index] = cmd
		}
		c.mu.Unlock()
	}
}

func (c *crashCluster) node(id raft.NodeID) *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id].node
}

func (c *crashCluster) committedCopy() map[uint64]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[uint64]string, len(c.committed))
	for k, v := range c.committed {
		out[k] = v
	}
	return out
}

func (c *crashCluster) appliedCopy(id raft.NodeID) map[uint64]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[uint64]string, len(c.applied[id]))
	for k, v := range c.applied[id] {
		out[k] = v
	}
	return out
}

// commitOnAll proposes cmd until every node has applied it; returns its index.
func (c *crashCluster) commitOnAll(cmd string, within time.Duration) uint64 {
	c.t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		for _, id := range c.ids {
			n := c.node(id)
			if n == nil {
				continue
			}
			idx, _, err := n.Propose(context.Background(), []byte(cmd))
			if err != nil {
				continue
			}
			wait := time.Now().Add(2 * time.Second)
			for time.Now().Before(wait) {
				all := true
				for _, other := range c.ids {
					if c.appliedCopy(other)[idx] != cmd {
						all = false
					}
				}
				if all {
					return idx
				}
				time.Sleep(10 * time.Millisecond)
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	for _, id := range c.ids {
		s, _ := c.node(id).Status()
		c.t.Logf("%s: %+v", id, s)
	}
	c.t.Fatalf("%q not applied on every node within %v", cmd, within)
	return 0
}
