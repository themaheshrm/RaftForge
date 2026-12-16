package server

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/themaheshrm/RaftForge/kv"
	"github.com/themaheshrm/RaftForge/proto/kvpb"
	"github.com/themaheshrm/RaftForge/raft"
)

// Config configures one KV server.
type Config struct {
	// Raft configures the node (ID, peers, transport, storage, timers).
	Raft raft.Config
	// MaxSessions caps client sessions (0: kv.DefaultMaxSessions).
	MaxSessions int
	// ProposeTimeout bounds how long a request waits for its entry to
	// commit before answering RETRY (0: 2s). It is also capped by the
	// request's own deadline.
	ProposeTimeout time.Duration
}

// Server is one replica of the KV service: a Raft node, the state machine
// it drives, and the gRPC KV API in front of them.
type Server struct {
	kvpb.UnimplementedKVServer
	node    *raft.Node
	replica *kv.Replica
	timeout time.Duration
}

// New starts the Raft node and the state machine. Register the server on a
// grpc.Server (Register) and hand Node() to the Raft transport.
func New(cfg Config) (*Server, error) {
	node, err := raft.NewNode(cfg.Raft)
	if err != nil {
		return nil, err
	}
	if cfg.ProposeTimeout <= 0 {
		cfg.ProposeTimeout = 2 * time.Second
	}
	return &Server{node: node, replica: kv.NewReplica(node, cfg.MaxSessions), timeout: cfg.ProposeTimeout}, nil
}

// Register adds the KV service to a gRPC server.
func (s *Server) Register(r grpc.ServiceRegistrar) { kvpb.RegisterKVServer(r, s) }

// Node is the Raft node, for wiring its transport handler.
func (s *Server) Node() *raft.Node { return s.node }

// Replica is the state machine runner (for tests and introspection).
func (s *Server) Replica() *kv.Replica { return s.replica }

// Stop stops the Raft node and waits for the state machine to finish.
// In-flight requests answer RETRY (their outcome is unknown).
func (s *Server) Stop() error {
	err := s.node.Stop()
	<-s.replica.Done()
	return err
}

// ---- RPCs ----

// RegisterSession implements kvpb.KVServer.
func (s *Server) RegisterSession(ctx context.Context, _ *kvpb.RegisterSessionRequest) (*kvpb.RegisterSessionResponse, error) {
	res, h, err := s.do(ctx, kv.Command{Op: kv.OpRegister})
	if err != nil {
		return nil, err
	}
	return &kvpb.RegisterSessionResponse{Header: h, ClientId: res.ClientID}, nil
}

// Get implements kvpb.KVServer. Reads go through the log like writes, so
// a deposed leader that does not know it yet cannot serve a stale value:
// its entry never commits. (ReadIndex, thesis §6.4, would skip the log
// write; it is a later optimization.)
func (s *Server) Get(ctx context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	res, h, err := s.do(ctx, kv.Command{Op: kv.OpGet, Key: req.GetKey()})
	if err != nil {
		return nil, err
	}
	return &kvpb.GetResponse{Header: h, Found: res.Found, Value: res.Value}, nil
}

// Put implements kvpb.KVServer.
func (s *Server) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	c, err := write(kv.OpPut, req.GetSession(), req.GetKey())
	if err != nil {
		return nil, err
	}
	c.Value = req.GetValue()
	_, h, err := s.do(ctx, c)
	if err != nil {
		return nil, err
	}
	return &kvpb.PutResponse{Header: h}, nil
}

// Delete implements kvpb.KVServer.
func (s *Server) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	c, err := write(kv.OpDelete, req.GetSession(), req.GetKey())
	if err != nil {
		return nil, err
	}
	res, h, err := s.do(ctx, c)
	if err != nil {
		return nil, err
	}
	return &kvpb.DeleteResponse{Header: h, Deleted: res.Deleted}, nil
}

// CompareAndSwap implements kvpb.KVServer.
func (s *Server) CompareAndSwap(ctx context.Context, req *kvpb.CompareAndSwapRequest) (*kvpb.CompareAndSwapResponse, error) {
	c, err := write(kv.OpCAS, req.GetSession(), req.GetKey())
	if err != nil {
		return nil, err
	}
	c.Value, c.Expected, c.ExpectAbsent = req.GetNewValue(), req.GetExpectedValue(), req.GetExpectAbsent()
	res, h, err := s.do(ctx, c)
	if err != nil {
		return nil, err
	}
	return &kvpb.CompareAndSwapResponse{Header: h, Succeeded: res.Succeeded, Found: res.Found, CurrentValue: res.Value}, nil
}

func write(op kv.Op, sess *kvpb.Session, key string) (kv.Command, error) {
	if sess.GetClientId() == 0 || sess.GetSeq() == 0 {
		return kv.Command{}, status.Error(codes.InvalidArgument, "writes need a session with client_id and seq > 0")
	}
	return kv.Command{Op: op, ClientID: sess.GetClientId(), Seq: sess.GetSeq(), Key: key}, nil
}

// do runs c through Raft and maps the outcome to a response header. A
// non-nil error is returned only when the caller's own context ended
// (the client gave up, so no header is useful).
func (s *Server) do(ctx context.Context, c kv.Command) (kv.Result, *kvpb.ResponseHeader, error) {
	pctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	res, err := s.replica.Do(pctx, c)
	switch {
	case err == nil && res.Status == kv.StatusOK:
		return res, &kvpb.ResponseHeader{Status: kvpb.Status_STATUS_OK}, nil
	case err == nil:
		// Unknown/evicted session, or a stale seq (a client protocol bug):
		// either way exactly-once cannot be promised for this session.
		return res, &kvpb.ResponseHeader{Status: kvpb.Status_STATUS_SESSION_EXPIRED}, nil
	case errors.Is(err, raft.ErrNotLeader):
		return res, &kvpb.ResponseHeader{Status: kvpb.Status_STATUS_NOT_LEADER, LeaderHint: s.leaderHint()}, nil //nolint:contextcheck // see leaderHint
	case ctx.Err() != nil:
		return res, nil, status.FromContextError(ctx.Err()).Err()
	default:
		// ErrRetry, our own ProposeTimeout, or the node stopping: proposed
		// but outcome unknown. Same (client_id, seq) is safe to retry.
		return res, &kvpb.ResponseHeader{Status: kvpb.Status_STATUS_RETRY, LeaderHint: s.leaderHint()}, nil //nolint:contextcheck // see leaderHint
	}
}

func (s *Server) leaderHint() string {
	st, err := s.node.Status() //nolint:contextcheck // a short query on the local event loop; no network
	if err != nil || st.Leader == s.node.ID() {
		return ""
	}
	return string(st.Leader)
}
