package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/themaheshrm/RaftForge/client"
	"github.com/themaheshrm/RaftForge/proto/adminpb"
)

// learnerDwell keeps a new learner on screen before promoting it.
const learnerDwell = 2 * time.Second

// app is the gateway: it polls the cluster and runs the demo controls.
type app struct {
	demo bool
	be   backend // nil when only monitoring
	tl   *timeline

	// endpoints lists the nodes to poll.
	endpoints func() map[string]string

	ops sync.Mutex // one cluster-changing control at a time

	mu       sync.Mutex // guards the fields below
	frame    State
	minority []string
	gen      context.Context // cancelled by reset and shutdown
	cancel   context.CancelFunc
	loadStop context.CancelFunc
	kv       *client.Client // interactive PUT/GET
	resync   bool           // the watcher must forget what it saw
}

func newApp(demo bool, be backend, endpoints func() map[string]string) *app {
	a := &app{demo: demo, be: be, tl: newTimeline(), endpoints: endpoints}
	a.gen, a.cancel = context.WithCancel(context.Background())
	return a
}

// run polls until ctx is done.
func (a *app) run(ctx context.Context, every time.Duration) {
	p, w := newPoller(), &watcher{}
	defer p.close()
	t := time.NewTicker(every)
	defer t.Stop()
	prev := map[string]NodeState{}
	for {
		a.mu.Lock()
		if a.resync {
			a.resync, w, prev = false, &watcher{}, map[string]NodeState{}
			p.close() // new cluster, new ports
		}
		a.mu.Unlock()

		nodes, views := p.poll(ctx, a.endpoints(), prev)
		var ages map[string]time.Duration
		if a.be != nil {
			hctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
			ages = a.be.Heartbeats(hctx)
			cancel()
		}
		leader, term := w.observe(nodes, views, a.tl.add)
		prev = w.prev

		a.mu.Lock()
		for i := range nodes {
			n := &nodes[i]
			if age, ok := ages[n.ID]; ok && n.Up && n.Role != "leader" {
				n.HBAgeMS = age.Milliseconds()
			}
			n.Isolated = slices.Contains(a.minority, n.ID)
		}
		a.frame = State{
			Nodes: nodes, Leader: leader, Term: term, Minority: slices.Clone(a.minority),
			Load: a.loadStop != nil, Demo: a.demo, Resize: a.demo && a.be.CanResize(),
		}
		frame := a.frame
		a.mu.Unlock()
		a.tl.publish(frame)

		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (a *app) snapshot() State {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.frame
}

func (a *app) generation() context.Context {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.gen
}

// shutdown stops background work.
func (a *app) shutdown() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.cancel()
	if a.kv != nil {
		_ = a.kv.Close()
		a.kv = nil
	}
}

// Request is the body of POST /api/control.
type Request struct {
	Action string `json:"action"`
	Node   string `json:"node"`
	Key    string `json:"key"`
	Value  string `json:"value"`
}

// do runs one control action and records it on the timeline.
func (a *app) do(ctx context.Context, r Request) error {
	var err error
	switch r.Action {
	case "put":
		err = a.put(ctx, r.Key, r.Value)
	case "get":
		err = a.get(ctx, r.Key)
	case "load":
		a.toggleLoad()
	default:
		a.ops.Lock()
		defer a.ops.Unlock()
		switch r.Action {
		case "kill-leader":
			err = a.killLeader()
		case "kill-random":
			err = a.killRandom()
		case "kill":
			err = a.kill(r.Node, "kill")
		case "restart":
			err = a.restart(r.Node)
		case "partition-leader":
			err = a.partitionLeader(ctx)
		case "heal":
			err = a.heal()
		case "add-node":
			err = a.addNode(ctx)
		case "remove-node":
			err = a.removeNode(ctx, r.Node)
		case "reset":
			err = a.reset()
		default:
			err = fmt.Errorf("unknown action %q", r.Action)
		}
	}
	if err != nil {
		a.tl.add("error", "%s failed: %v", r.Action, err)
	}
	return err
}

func (a *app) node(id string) (NodeState, bool) {
	for _, n := range a.snapshot().Nodes {
		if n.ID == id {
			return n, true
		}
	}
	return NodeState{}, false
}

func (a *app) kill(id, what string) error {
	if _, ok := a.node(id); !ok {
		return fmt.Errorf("no node %q", id)
	}
	a.tl.add("control", "%s: %s (SIGKILL)", what, name(id))
	return a.be.Kill(id)
}

func (a *app) killLeader() error {
	s := a.snapshot()
	if s.Leader == "" {
		return errors.New("there is no leader right now")
	}
	return a.kill(s.Leader, "kill leader")
}

func (a *app) killRandom() error {
	var up []string
	for _, n := range a.snapshot().Nodes {
		if n.Up {
			up = append(up, n.ID)
		}
	}
	if len(up) == 0 {
		return errors.New("every node is already down")
	}
	return a.kill(up[rand.IntN(len(up))], "kill random") //nolint:gosec // demo
}

// restart brings back id, or every node that is down.
func (a *app) restart(id string) error {
	var down []string
	for _, n := range a.snapshot().Nodes {
		if !n.Up && (id == "" || n.ID == id) {
			down = append(down, n.ID)
		}
	}
	if len(down) == 0 {
		return errors.New("nothing to restart")
	}
	a.tl.add("control", "restart: %s", names(down))
	var errs []error
	for _, id := range down {
		errs = append(errs, a.be.Restart(id))
	}
	return errors.Join(errs...)
}

// splitLeader picks the sides of a partition: the leader and, in a cluster
// of five or more, one follower, against everyone else.
func splitLeader(s State) (minority, majority []string, err error) {
	if s.Leader == "" {
		return nil, nil, errors.New("there is no leader right now")
	}
	minority = []string{s.Leader}
	for _, n := range s.Nodes {
		if n.ID == s.Leader {
			continue
		}
		if len(s.Nodes) >= 5 && len(minority) < 2 && n.Up && !n.Learner {
			minority = append(minority, n.ID)
			continue
		}
		majority = append(majority, n.ID)
	}
	return minority, majority, nil
}

func (a *app) partitionLeader(ctx context.Context) error {
	s := a.snapshot()
	if len(s.Minority) > 0 {
		return errors.New("already partitioned; heal first")
	}
	minority, majority, err := splitLeader(s)
	if err != nil {
		return err
	}
	// The probe's session must be registered while the leader has a majority.
	probe, err := a.newClient(ctx, map[string]string{s.Leader: a.endpoints()[s.Leader]})
	if err != nil {
		return fmt.Errorf("probe session: %w", err)
	}
	var links [][2]string
	for _, x := range minority {
		for _, y := range majority {
			links = append(links, [2]string{x, y})
		}
	}
	if err := a.be.Block(links); err != nil {
		_ = probe.Close()
		return errors.Join(err, a.be.Heal())
	}
	a.mu.Lock()
	a.minority = minority
	a.mu.Unlock()
	a.tl.add("partition", "partition: {%s} cut off from {%s}", names(minority), names(majority))

	gen := a.generation()
	go a.probe(gen, probe, s.Leader)
	return nil
}

// probe writes to the cut-off leader, which must not be able to commit.
func (a *app) probe(gen context.Context, c *client.Client, leader string) {
	defer func() { _ = c.Close() }()
	a.tl.add("kv", "probe write sent to isolated %s", name(leader))
	ctx, cancel := context.WithTimeout(gen, 3*time.Second)
	defer cancel()
	err := c.Put(ctx, "probe", []byte("minority"))
	switch {
	case gen.Err() != nil:
	case err == nil:
		a.tl.add("error", "probe write to %s was acknowledged: the partition was healed or did not hold", name(leader))
	default:
		a.tl.add("partition", "probe write to %s NOT committed (no majority)", name(leader))
	}
}

func (a *app) heal() error {
	a.tl.add("control", "heal all partitions")
	if err := a.be.Heal(); err != nil {
		return err
	}
	a.mu.Lock()
	a.minority = nil
	a.mu.Unlock()
	return nil
}

// change retries a membership change until it is committed.
func (a *app) change(ctx context.Context, req *adminpb.ChangeMembershipRequest) error {
	var last error = errors.New("no leader")
	for {
		if l := a.snapshot().Leader; l != "" {
			cc, err := grpc.NewClient(a.endpoints()[l], grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				return err
			}
			actx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, err = adminpb.NewAdminClient(cc).ChangeMembership(actx, req)
			cancel()
			_ = cc.Close()
			switch status.Code(err) {
			case codes.OK:
				return nil
			case codes.InvalidArgument:
				return err
			}
			last = err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("gave up: %w", last)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// addNode starts a server, adds it as a learner and, in the background,
// promotes it once it has caught up.
func (a *app) addNode(ctx context.Context) error {
	if !a.be.CanResize() {
		return errors.New("this cluster cannot be resized")
	}
	if a.snapshot().Leader == "" {
		return errors.New("there is no leader to add a node")
	}
	id, addr, err := a.be.Add()
	if err != nil {
		return err
	}
	a.tl.add("control", "add node: started %s, adding it as a learner", name(id))
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err = a.change(cctx, &adminpb.ChangeMembershipRequest{Op: adminpb.MembershipOp_MEMBERSHIP_OP_ADD_LEARNER, Id: id, Addr: addr})
	if err != nil {
		return errors.Join(err, a.be.Forget(id))
	}
	a.dropClient()
	gen := a.generation()
	go func() {
		select {
		case <-gen.Done():
			return
		case <-time.After(learnerDwell):
		}
		pctx, cancel := context.WithTimeout(gen, 30*time.Second)
		defer cancel()
		err := a.change(pctx, &adminpb.ChangeMembershipRequest{Op: adminpb.MembershipOp_MEMBERSHIP_OP_PROMOTE, Id: id})
		if err != nil && gen.Err() == nil {
			a.tl.add("error", "promote %s: %v", name(id), err)
		}
	}()
	return nil
}

// removable picks the node "remove node" takes by default: the highest
// numbered one that is not the leader.
func removable(s State) (string, error) {
	for _, n := range slices.Backward(s.Nodes) {
		if n.ID != s.Leader {
			return n.ID, nil
		}
	}
	return "", errors.New("no node to remove")
}

func (a *app) removeNode(ctx context.Context, id string) error {
	if !a.be.CanResize() {
		return errors.New("this cluster cannot be resized")
	}
	s := a.snapshot()
	if id == "" {
		var err error
		if id, err = removable(s); err != nil {
			return err
		}
	}
	n, ok := a.node(id)
	if !ok {
		return fmt.Errorf("no node %q", id)
	}
	voters := 0
	for _, m := range s.Nodes {
		if m.Member && !m.Learner {
			voters++
		}
	}
	if !n.Learner && voters <= 3 {
		return errors.New("keeping at least 3 voters")
	}
	a.tl.add("control", "remove node: %s", name(id))
	cctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := a.change(cctx, &adminpb.ChangeMembershipRequest{Op: adminpb.MembershipOp_MEMBERSHIP_OP_REMOVE, Id: id}); err != nil {
		return err
	}
	a.dropClient()
	return a.be.Forget(id)
}

func (a *app) reset() error {
	a.mu.Lock()
	a.cancel()
	a.gen, a.cancel = context.WithCancel(context.Background())
	a.loadStop, a.minority = nil, nil
	if a.kv != nil {
		_ = a.kv.Close()
		a.kv = nil
	}
	a.mu.Unlock()
	a.tl.add("control", "reset: rebuilding the cluster")
	err := a.be.Reset()
	a.mu.Lock()
	a.resync, a.frame = true, State{}
	a.mu.Unlock()
	return err
}

// ---- KV ----

func (a *app) newClient(ctx context.Context, servers map[string]string) (*client.Client, error) {
	cctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	return client.New(cctx, client.Config{Servers: maps.Clone(servers)})
}

// dropClient discards the interactive client after a membership change,
// because a client only follows leader hints to servers it was built with.
func (a *app) dropClient() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.kv != nil {
		_ = a.kv.Close()
		a.kv = nil
	}
}

func (a *app) client(ctx context.Context) (*client.Client, error) {
	a.mu.Lock()
	c := a.kv
	a.mu.Unlock()
	if c != nil {
		return c, nil
	}
	c, err := a.newClient(ctx, a.endpoints())
	if err != nil {
		return nil, fmt.Errorf("no session (is there a majority?): %w", err)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.kv != nil {
		_ = c.Close()
		return a.kv, nil
	}
	a.kv = c
	return c, nil
}

func (a *app) put(ctx context.Context, key, value string) error {
	if key == "" {
		return errors.New("PUT needs a key")
	}
	c, err := a.client(ctx)
	if err != nil {
		return err
	}
	pctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	if err := c.Put(pctx, key, []byte(value)); err != nil {
		return err
	}
	if i, ok := a.be.IndexOf(c.ClientID(), key, value); ok {
		a.tl.add("kv", "PUT %s=%s committed at index %d", key, value, i)
		return nil
	}
	var commit uint64
	for _, n := range a.snapshot().Nodes {
		commit = max(commit, n.Commit)
	}
	a.tl.add("kv", "PUT %s=%s committed (commit index about %d)", key, value, commit)
	return nil
}

func (a *app) get(ctx context.Context, key string) error {
	if key == "" {
		return errors.New("GET needs a key")
	}
	c, err := a.client(ctx)
	if err != nil {
		return err
	}
	gctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	v, found, err := c.Get(gctx, key)
	switch {
	case err != nil:
		return err
	case !found:
		a.tl.add("kv", "GET %s: not found", key)
	default:
		a.tl.add("kv", "GET %s → %s", key, v)
	}
	return nil
}

// toggleLoad starts or stops a small background write load.
func (a *app) toggleLoad() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.loadStop != nil {
		a.loadStop()
		a.loadStop = nil
		a.tl.add("control", "load off")
		return
	}
	ctx, cancel := context.WithCancel(a.gen)
	a.loadStop = cancel
	a.tl.add("control", "load on (about 5 writes/s)")
	go a.load(ctx)
}

func (a *app) load(ctx context.Context) {
	var c *client.Client
	defer func() {
		if c != nil {
			_ = c.Close()
		}
	}()
	t := time.NewTicker(200 * time.Millisecond)
	defer t.Stop()
	var built map[string]string
	for i := 0; ; i++ {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if eps := a.endpoints(); c == nil || !maps.Equal(eps, built) {
			if c != nil {
				_ = c.Close()
			}
			var err error
			if c, err = a.newClient(ctx, eps); err != nil {
				c = nil
				continue
			}
			built = eps
		}
		wctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		err := c.Put(wctx, fmt.Sprintf("load/%d", i%20), fmt.Appendf(nil, "%d", i))
		cancel()
		if errors.Is(err, client.ErrSessionExpired) {
			_ = c.Close()
			c = nil
		}
	}
}
