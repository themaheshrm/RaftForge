package client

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
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/themaheshrm/RaftForge/proto/kvpb"
)

// ErrSessionExpired: the cluster evicted this client's session (or never
// had it), so exactly-once can no longer be guaranteed. The operation
// that returned it was not applied. Create a new Client.
var ErrSessionExpired = errors.New("client: session expired")

// Config configures a Client.
type Config struct {
	// Servers maps each server's Raft node ID to its gRPC address. The IDs
	// let the client follow NOT_LEADER leader hints.
	Servers map[string]string
	// DialOptions are added to every connection (default: insecure
	// transport credentials).
	DialOptions []grpc.DialOption
	// AttemptTimeout bounds each RPC attempt (default 1s). The whole
	// operation is bounded by the caller's context.
	AttemptTimeout time.Duration
	// MinBackoff and MaxBackoff bound the pause between retries when no
	// leader is known (defaults 10ms and 500ms). It grows exponentially,
	// with full jitter, and resets after a success.
	MinBackoff, MaxBackoff time.Duration
}

// Client is a session with the KV cluster. Its writes are exactly-once:
// each gets the next seq, every retry of it reuses that seq, and the
// servers answer a retry from their session cache.
//
// A session has at most one operation in flight (that is what lets the
// servers keep just one cached response per client), so a Client runs its
// operations one at a time. Use several Clients for concurrency.
type Client struct {
	cfg   Config
	ids   []string
	conns map[string]*grpc.ClientConn
	stubs map[string]kvpb.KVClient

	mu       sync.Mutex // serializes operations; guards the fields below
	clientID uint64
	seq      uint64
	leader   string // best guess; "" if unknown
	rr       int    // round-robin position when no leader is known
	backoff  time.Duration
	rnd      *rand.Rand
}

// New connects (lazily) to the servers and registers a session, retrying
// until ctx is done.
func New(ctx context.Context, cfg Config) (*Client, error) {
	if len(cfg.Servers) == 0 {
		return nil, errors.New("client: no servers")
	}
	if cfg.AttemptTimeout <= 0 {
		cfg.AttemptTimeout = time.Second
	}
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = 10 * time.Millisecond
	}
	if cfg.MaxBackoff < cfg.MinBackoff {
		cfg.MaxBackoff = max(500*time.Millisecond, cfg.MinBackoff)
	}
	opts := append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		// gRPC's default reconnect backoff starts at 1s and grows to 2min:
		// far too slow to notice a crashed server coming back. Failover
		// needs quick reconnects.
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: time.Second},
			MinConnectTimeout: time.Second,
		}),
	}, cfg.DialOptions...)
	c := &Client{
		cfg: cfg, ids: slices.Sorted(maps.Keys(cfg.Servers)),
		conns: map[string]*grpc.ClientConn{}, stubs: map[string]kvpb.KVClient{},
		rnd: rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
	}
	c.rr = c.rnd.IntN(len(c.ids))
	for _, id := range c.ids {
		cc, err := grpc.NewClient(cfg.Servers[id], opts...)
		if err != nil {
			_ = c.Close()
			return nil, fmt.Errorf("client: %s: %w", id, err)
		}
		c.conns[id], c.stubs[id] = cc, kvpb.NewKVClient(cc)
	}
	var id uint64
	err := c.run(ctx, func(ctx context.Context, kc kvpb.KVClient) (*kvpb.ResponseHeader, error) {
		r, err := kc.RegisterSession(ctx, &kvpb.RegisterSessionRequest{})
		id = r.GetClientId()
		return r.GetHeader(), err
	})
	if err != nil {
		_ = c.Close()
		return nil, err
	}
	c.clientID = id
	return c, nil
}

// Close closes the connections.
func (c *Client) Close() error {
	var errs []error
	for _, cc := range c.conns {
		errs = append(errs, cc.Close())
	}
	return errors.Join(errs...)
}

// ClientID is the session's ID.
func (c *Client) ClientID() uint64 { return c.clientID }

// Get returns the value of key and whether it exists (linearizable).
func (c *Client) Get(ctx context.Context, key string) (value []byte, found bool, err error) {
	err = c.run(ctx, func(ctx context.Context, kc kvpb.KVClient) (*kvpb.ResponseHeader, error) {
		r, err := kc.Get(ctx, &kvpb.GetRequest{Key: key})
		value, found = r.GetValue(), r.GetFound()
		return r.GetHeader(), err
	})
	return value, found, err
}

// Put sets key to value.
func (c *Client) Put(ctx context.Context, key string, value []byte) error {
	return c.write(ctx, func(ctx context.Context, kc kvpb.KVClient, s *kvpb.Session) (*kvpb.ResponseHeader, error) {
		r, err := kc.Put(ctx, &kvpb.PutRequest{Session: s, Key: key, Value: value})
		return r.GetHeader(), err
	})
}

// Delete removes key and reports whether it existed.
func (c *Client) Delete(ctx context.Context, key string) (deleted bool, err error) {
	err = c.write(ctx, func(ctx context.Context, kc kvpb.KVClient, s *kvpb.Session) (*kvpb.ResponseHeader, error) {
		r, err := kc.Delete(ctx, &kvpb.DeleteRequest{Session: s, Key: key})
		deleted = r.GetDeleted()
		return r.GetHeader(), err
	})
	return deleted, err
}

// CASResult is the outcome of a compare-and-swap.
type CASResult struct {
	Succeeded bool
	// The key's state before the operation (useful when it failed).
	Found bool
	Value []byte
}

// CompareAndSwap sets key to newValue iff it exists and equals expected.
func (c *Client) CompareAndSwap(ctx context.Context, key string, expected, newValue []byte) (CASResult, error) {
	return c.cas(ctx, &kvpb.CompareAndSwapRequest{Key: key, ExpectedValue: expected, NewValue: newValue})
}

// CreateIfAbsent sets key to value iff it does not exist.
func (c *Client) CreateIfAbsent(ctx context.Context, key string, value []byte) (CASResult, error) {
	return c.cas(ctx, &kvpb.CompareAndSwapRequest{Key: key, ExpectAbsent: true, NewValue: value})
}

func (c *Client) cas(ctx context.Context, req *kvpb.CompareAndSwapRequest) (CASResult, error) {
	var res CASResult
	err := c.write(ctx, func(ctx context.Context, kc kvpb.KVClient, s *kvpb.Session) (*kvpb.ResponseHeader, error) {
		req.Session = s
		r, err := kc.CompareAndSwap(ctx, req)
		res = CASResult{Succeeded: r.GetSucceeded(), Found: r.GetFound(), Value: r.GetCurrentValue()}
		return r.GetHeader(), err
	})
	return res, err
}

// write runs one deduplicated write: a new seq, reused by every retry.
// If it returns a context error the outcome is unknown; the seq is not
// reused, so a later write cannot be mistaken for this one.
func (c *Client) write(ctx context.Context, call func(context.Context, kvpb.KVClient, *kvpb.Session) (*kvpb.ResponseHeader, error)) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.seq++
	s := &kvpb.Session{ClientId: c.clientID, Seq: c.seq}
	return c.runLocked(ctx, func(ctx context.Context, kc kvpb.KVClient) (*kvpb.ResponseHeader, error) {
		return call(ctx, kc, s)
	})
}

func (c *Client) run(ctx context.Context, call func(context.Context, kvpb.KVClient) (*kvpb.ResponseHeader, error)) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.runLocked(ctx, call)
}

// runLocked retries call until a server answers OK (or SESSION_EXPIRED),
// or ctx ends:
//   - NOT_LEADER with a hint: go straight to the hinted leader;
//   - NOT_LEADER without one, RETRY, or a transport error/timeout: forget
//     the leader, back off, try the next server.
func (c *Client) runLocked(ctx context.Context, call func(context.Context, kvpb.KVClient) (*kvpb.ResponseHeader, error)) error {
	redirects := 0
	for {
		target := c.leader
		if target == "" {
			target = c.ids[c.rr%len(c.ids)]
			c.rr++
		}
		actx, cancel := context.WithTimeout(ctx, c.cfg.AttemptTimeout)
		h, err := call(actx, c.stubs[target])
		cancel()
		if ctx.Err() != nil {
			return fmt.Errorf("client: outcome unknown: %w", ctx.Err())
		}
		switch {
		case err == nil && h.GetStatus() == kvpb.Status_STATUS_OK:
			c.leader, c.backoff = target, 0
			return nil
		case err == nil && h.GetStatus() == kvpb.Status_STATUS_SESSION_EXPIRED:
			return ErrSessionExpired
		case err == nil && h.GetStatus() == kvpb.Status_STATUS_NOT_LEADER && h.GetLeaderHint() != "" &&
			h.GetLeaderHint() != target && c.stubs[h.GetLeaderHint()] != nil && redirects < len(c.ids):
			// Follow the hint without sleeping, but not forever: hints can
			// be stale and point in circles during an election.
			c.leader = h.GetLeaderHint()
			redirects++
			continue
		}
		c.leader, redirects = "", 0
		if err := c.sleep(ctx); err != nil {
			return fmt.Errorf("client: outcome unknown: %w", err)
		}
	}
}

// sleep waits a jittered, exponentially growing backoff.
func (c *Client) sleep(ctx context.Context) error {
	c.backoff = min(max(2*c.backoff, c.cfg.MinBackoff), c.cfg.MaxBackoff)
	d := time.Duration(c.rnd.Int64N(int64(c.backoff)) + 1) // full jitter
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
