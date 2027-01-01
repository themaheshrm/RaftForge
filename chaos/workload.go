package chaos

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"

	"github.com/themaheshrm/RaftForge/client"
	"github.com/themaheshrm/RaftForge/proto/kvpb"
)

// Workload configures the clients of one scenario.
type Workload struct {
	Clients   int           // concurrent clients
	Keys      int           // size of the key set (small, so operations conflict)
	Prefix    string        // key prefix, unique per scenario
	OpTimeout time.Duration // a client gives up on an operation after this
	// AttemptTimeout bounds each try within an operation (0: OpTimeout/3).
	// Long attempts keep a client waiting on one leader, so it can be told
	// "OK" by a leader that commits late.
	AttemptTimeout time.Duration
}

// keyNames lists every key the scenario's clients may touch.
func (w Workload) keyNames() []string {
	keys := make([]string, w.Keys)
	for i := range keys {
		keys[i] = fmt.Sprintf("%sk%d", w.Prefix, i)
	}
	return keys
}

// runWorkload runs w.Clients clients until ctx is done, recording every
// operation in h. Client i draws its operations from a generator seeded
// with (seed, i), so the sequence of choices is reproducible; their
// timing and results depend on the run.
func runWorkload(ctx context.Context, c Cluster, h *History, w Workload, seed uint64) error {
	eps := c.Endpoints()
	ids := slices.Sorted(maps.Keys(eps))
	stubs := map[string]kvpb.KVClient{}
	for _, id := range ids {
		cc, err := grpc.NewClient(eps[id], c.DialOptions()...)
		if err != nil {
			return err
		}
		defer func() { _ = cc.Close() }()
		stubs[id] = kvpb.NewKVClient(cc)
	}
	keys := w.keyNames()
	var procs atomic.Int64
	var wg sync.WaitGroup
	for i := range w.Clients {
		wg.Go(func() {
			cl := &worker{
				c: c, h: h, w: w, keys: keys, ids: ids, stubs: stubs, procs: &procs,
				rnd: rand.New(rand.NewPCG(seed, uint64(i)+1)), seen: map[string]string{},
			}
			cl.run(ctx)
		})
	}
	wg.Wait()
	return nil
}

type worker struct {
	c     Cluster
	h     *History
	w     Workload
	keys  []string
	ids   []string
	stubs map[string]kvpb.KVClient
	procs *atomic.Int64
	rnd   *rand.Rand

	process int
	kv      *client.Client // nil: open a new session first
	seen    map[string]string
	n       int
}

func (wk *worker) run(ctx context.Context) {
	defer wk.closeSession()
	for ctx.Err() == nil {
		key := wk.keys[wk.rnd.IntN(len(wk.keys))]
		switch r := wk.rnd.IntN(4); {
		case r < 2:
			wk.get(ctx, key)
		case r == 2:
			wk.write(ctx, Op{Kind: OpPut, Key: key})
		default:
			exp, ok := wk.seen[key]
			if !ok {
				wk.write(ctx, Op{Kind: OpPut, Key: key})
				continue
			}
			wk.write(ctx, Op{Kind: OpCAS, Key: key, Expected: exp})
		}
	}
}

// newProcess starts a new logical client: after an operation with an
// unknown outcome, this one may still be "in flight" forever.
func (wk *worker) newProcess() { wk.process = int(wk.procs.Add(1)) }

func (wk *worker) closeSession() {
	if wk.kv != nil {
		_ = wk.kv.Close()
		wk.kv = nil
	}
}

func (wk *worker) session(ctx context.Context) bool {
	if wk.kv != nil {
		return true
	}
	sctx, cancel := context.WithTimeout(ctx, 2*wk.w.OpTimeout)
	defer cancel()
	kv, err := client.New(sctx, client.Config{
		Servers: wk.c.Endpoints(), DialOptions: wk.c.DialOptions(),
		AttemptTimeout: cmp.Or(wk.w.AttemptTimeout, wk.w.OpTimeout/3), MinBackoff: 5 * time.Millisecond, MaxBackoff: 100 * time.Millisecond,
	})
	if err != nil {
		return false
	}
	wk.kv = kv
	wk.newProcess()
	return true
}

func (wk *worker) write(ctx context.Context, op Op) {
	if !wk.session(ctx) {
		return
	}
	wk.n++
	op.Process = wk.process
	op.Value = fmt.Sprintf("p%d.%d", wk.process, wk.n) // unique: tells writes apart
	octx, cancel := context.WithTimeout(ctx, wk.w.OpTimeout)
	defer cancel()
	op.Call = wk.h.Now()
	var err error
	switch op.Kind {
	case OpPut:
		err = wk.kv.Put(octx, op.Key, []byte(op.Value))
	case OpCAS:
		var r client.CASResult
		r, err = wk.kv.CompareAndSwap(octx, op.Key, []byte(op.Expected), []byte(op.Value))
		op.OK, op.Found, op.Result = r.Succeeded, r.Found, string(r.Value)
	}
	op.Return = wk.h.Now()
	switch {
	case err == nil:
		wk.h.Add(op)
		switch {
		case op.Kind == OpPut || op.OK:
			wk.seen[op.Key] = op.Value
		case op.Found:
			wk.seen[op.Key] = op.Result
		default:
			delete(wk.seen, op.Key)
		}
	case errors.Is(err, client.ErrSessionExpired):
		// Refused, so not applied: nothing to record.
		wk.closeSession()
	default:
		// Timed out or cut off mid-flight: it may still be applied.
		op.Pending, op.OK, op.Found, op.Result = true, false, false, ""
		wk.h.Add(op)
		wk.closeSession()
	}
}

// get reads key from a random node, following NOT_LEADER hints, the way a
// client spreading reads across replicas would. With a correct server only
// the leader answers; with -bug follower-reads, any node does.
func (wk *worker) get(ctx context.Context, key string) {
	if wk.process == 0 {
		wk.newProcess()
	}
	octx, cancel := context.WithTimeout(ctx, wk.w.OpTimeout)
	defer cancel()
	op := Op{Process: wk.process, Kind: OpGet, Key: key, Call: wk.h.Now()}
	node := wk.ids[wk.rnd.IntN(len(wk.ids))]
	for octx.Err() == nil {
		actx, acancel := context.WithTimeout(octx, wk.w.OpTimeout/3)
		r, err := wk.stubs[node].Get(actx, &kvpb.GetRequest{Key: key})
		acancel()
		if err == nil && r.GetHeader().GetStatus() == kvpb.Status_STATUS_OK {
			op.Return = wk.h.Now()
			op.Found, op.Result = r.GetFound(), string(r.GetValue())
			wk.h.Add(op)
			if op.Found {
				wk.seen[key] = op.Result
			} else {
				delete(wk.seen, key)
			}
			return
		}
		if hint := r.GetHeader().GetLeaderHint(); err == nil && hint != "" && wk.stubs[hint] != nil && hint != node {
			node = hint
			continue
		}
		node = wk.ids[wk.rnd.IntN(len(wk.ids))]
		sleep(octx, 10*time.Millisecond)
	}
	// Never answered: a read has no effect, so it is left out.
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}
