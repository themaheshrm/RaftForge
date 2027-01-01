package main

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/themaheshrm/RaftForge/proto/adminpb"
)

// NodeState is one node as the browser sees it. The log fields of a node
// that is down are the last ones it reported.
type NodeState struct {
	ID         string `json:"id"`
	Up         bool   `json:"up"`
	Role       string `json:"role"` // follower, pre-candidate, candidate, leader
	Term       uint64 `json:"term"`
	Leader     string `json:"leader"`
	Commit     uint64 `json:"commit"`
	Applied    uint64 `json:"applied"`
	LastIndex  uint64 `json:"lastIndex"`
	LogEntries uint64 `json:"logEntries"`
	Member     bool   `json:"member"`
	Learner    bool   `json:"learner"`
	HBAgeMS    int64  `json:"hbAgeMs"` // -1: none known
	Isolated   bool   `json:"isolated"`
}

// State is one frame of the stream.
type State struct {
	Nodes  []NodeState `json:"nodes"`
	Leader string      `json:"leader"` // leader of the newest term
	Term   uint64      `json:"term"`
	// Minority lists the nodes cut off from the rest, if partitioned.
	Minority []string `json:"minority"`
	Load     bool     `json:"load"`
	Demo     bool     `json:"demo"`
	Resize   bool     `json:"resize"`
}

// Event is one timeline line.
type Event struct {
	Seq  int    `json:"seq"`
	Time string `json:"time"`
	Kind string `json:"kind"` // control, leader, down, up, member, kv, partition, error
	Text string `json:"text"`
}

const keptEvents = 200

// timeline keeps recent events and wakes subscribers on news.
type timeline struct {
	mu     sync.Mutex
	seq    int
	events []Event
	frame  State
	news   chan struct{} // closed and replaced on every change
}

func newTimeline() *timeline { return &timeline{news: make(chan struct{})} }

func (t *timeline) wakeLocked() {
	close(t.news)
	t.news = make(chan struct{})
}

func (t *timeline) add(kind, format string, args ...any) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.seq++
	t.events = append(t.events, Event{Seq: t.seq, Time: time.Now().Format("15:04:05"), Kind: kind, Text: fmt.Sprintf(format, args...)})
	if len(t.events) > keptEvents {
		t.events = t.events[len(t.events)-keptEvents:]
	}
	t.wakeLocked()
}

func (t *timeline) publish(s State) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.frame = s
	t.wakeLocked()
}

// since returns the newest frame, the events after seq, and a channel
// closed at the next change.
func (t *timeline) since(seq int) (State, []Event, <-chan struct{}) {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []Event
	for _, e := range t.events {
		if e.Seq > seq {
			out = append(out, e)
		}
	}
	return t.frame, out, t.news
}

func name(id string) string { return strings.ToUpper(id) }

func names(ids []string) string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = name(id)
	}
	return strings.Join(out, ", ")
}

func compareID(a, b string) int {
	x, _ := strconv.Atoi(strings.TrimPrefix(a, "n"))
	y, _ := strconv.Atoi(strings.TrimPrefix(b, "n"))
	return cmp.Or(cmp.Compare(x, y), strings.Compare(a, b))
}

// watcher turns successive polls into timeline events.
type watcher struct {
	prev    map[string]NodeState
	members map[string]bool // id -> learner, as the newest leader sees it
	led     uint64          // newest term whose leader was announced
}

// observe compares nodes with the previous poll, fills in membership and
// returns the frame's leader and term.
func (w *watcher) observe(nodes []NodeState, views map[string][]*adminpb.Member, log func(kind, format string, args ...any)) (leader string, term uint64) {
	for _, n := range nodes {
		term = max(term, n.Term)
		if n.Up && n.Role == "leader" {
			if lt := w.termOf(nodes, leader); leader == "" || n.Term > lt {
				leader = n.ID
			}
		}
	}
	for _, n := range nodes {
		p, known := w.prev[n.ID]
		if !known {
			continue
		}
		switch {
		case p.Up && !n.Up:
			log("down", "%s down", name(n.ID))
		case !p.Up && n.Up:
			log("up", "%s up", name(n.ID))
		case p.Up && p.Role == "leader" && n.Role != "leader":
			log("leader", "term %d: %s stepped down, now %s", n.Term, name(n.ID), n.Role)
		}
	}
	if leader != "" {
		if lt := w.termOf(nodes, leader); lt > w.led {
			w.led = lt
			log("leader", "term %d: %s elected leader", lt, name(leader))
		}
		w.membership(views[leader], log)
	}
	w.prev = make(map[string]NodeState, len(nodes))
	for i := range nodes {
		n := &nodes[i]
		if w.members == nil {
			n.Member = true
		} else {
			n.Learner, n.Member = w.members[n.ID]
		}
		w.prev[n.ID] = *n
	}
	return leader, term
}

func (w *watcher) termOf(nodes []NodeState, id string) uint64 {
	for _, n := range nodes {
		if n.ID == id {
			return n.Term
		}
	}
	return 0
}

func (w *watcher) membership(view []*adminpb.Member, log func(kind, format string, args ...any)) {
	if len(view) == 0 {
		return
	}
	now := make(map[string]bool, len(view))
	for _, m := range view {
		now[m.GetId()] = m.GetLearner()
	}
	if w.members != nil {
		for _, id := range slices.SortedFunc(maps.Keys(now), compareID) {
			was, had := w.members[id]
			switch {
			case !had && now[id]:
				log("member", "%s added as learner", name(id))
			case !had:
				log("member", "%s added as voter", name(id))
			case was && !now[id]:
				log("member", "%s promoted to voter", name(id))
			}
		}
		for _, id := range slices.SortedFunc(maps.Keys(w.members), compareID) {
			if _, ok := now[id]; !ok {
				log("member", "%s removed from the cluster", name(id))
			}
		}
	}
	w.members = now
}

// poller asks every node for its status.
type poller struct {
	conns map[string]*grpc.ClientConn // by address
}

func newPoller() *poller { return &poller{conns: map[string]*grpc.ClientConn{}} }

func (p *poller) conn(addr string) (*grpc.ClientConn, error) {
	if cc := p.conns[addr]; cc != nil {
		return cc, nil
	}
	cc, err := grpc.NewClient(addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, MaxDelay: 300 * time.Millisecond},
			MinConnectTimeout: 500 * time.Millisecond,
		}))
	if err != nil {
		return nil, err
	}
	p.conns[addr] = cc
	return cc, nil
}

func (p *poller) close() {
	for _, cc := range p.conns {
		_ = cc.Close()
	}
	clear(p.conns)
}

// poll returns the nodes in ID order and each node's member list.
func (p *poller) poll(ctx context.Context, endpoints map[string]string, prev map[string]NodeState) ([]NodeState, map[string][]*adminpb.Member) {
	ids := slices.SortedFunc(maps.Keys(endpoints), compareID)
	nodes := make([]NodeState, len(ids))
	views := make([][]*adminpb.Member, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		n := prev[id] // a node that does not answer keeps its last numbers
		n.ID, n.Up, n.Role, n.Leader, n.HBAgeMS, n.Isolated = id, false, "down", "", -1, false
		nodes[i] = n
		cc, err := p.conn(endpoints[id])
		if err != nil {
			continue
		}
		wg.Go(func() {
			sctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
			defer cancel()
			s, err := adminpb.NewAdminClient(cc).Status(sctx, &adminpb.StatusRequest{})
			if err != nil {
				return
			}
			n := &nodes[i]
			n.Up, n.Role = true, strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(s.GetRole().String(), "ROLE_"), "_", "-"))
			n.Term, n.Leader = s.GetTerm(), s.GetLeaderId()
			n.Commit, n.Applied = s.GetCommitIndex(), s.GetAppliedIndex()
			n.LastIndex, n.LogEntries = s.GetLastIndex(), s.GetLogEntries()
			views[i] = s.GetMembers()
		})
	}
	wg.Wait()
	byID := make(map[string][]*adminpb.Member, len(ids))
	for i, id := range ids {
		byID[id] = views[i]
	}
	return nodes, byID
}
