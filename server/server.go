package server

import (
	"context"
	"errors"
	"maps"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/themaheshrm/RaftForge/kv"
	"github.com/themaheshrm/RaftForge/proto/adminpb"
	"github.com/themaheshrm/RaftForge/proto/kvpb"
	"github.com/themaheshrm/RaftForge/raft"
)

// ReadMode selects how Get is served.
type ReadMode int

const (
	// ReadIndex (the default): the leader confirms leadership with a
	// heartbeat round (or a lease, if Raft.LeaseReads), waits until its
	// state machine has applied the commit index, and reads locally.
	// Linearizable, no log write (thesis §6.4).
	ReadIndex ReadMode = iota
	// ReadsThroughLog: every Get is a log entry. Linearizable, but costs a
	// replicated, fsynced write per read.
	ReadsThroughLog
	// ReadsLocalUnsafe: a node that believes it is the leader reads its
	// local state with no confirmation. NOT linearizable: a deposed leader
	// that has not noticed yet serves stale data. Exists to demonstrate
	// that (server.TestLocalReadsAreStale); never use it.
	ReadsLocalUnsafe
	// ReadsFollowerUnsafe: every node, follower or leader, answers Get from
	// its own state machine, as a "scale reads across replicas" shortcut
	// would. NOT linearizable: followers lag the leader. It is one of the
	// bugs the chaos checker must catch (cmd/chaos -bug follower-reads);
	// never use it.
	ReadsFollowerUnsafe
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
	// Reads selects how Get is served (default ReadIndex).
	Reads ReadMode
	// SnapshotBytes: snapshot the state machine and compact the Raft log
	// once this many bytes of log have been applied since the last
	// snapshot (0: DefaultSnapshotBytes; negative: never).
	SnapshotBytes int64
	// Members maps node IDs to the addresses clients use, for the Admin
	// API's leader address and member list (optional).
	Members map[raft.NodeID]string
}

// DefaultSnapshotBytes is the log size that triggers a snapshot by default.
const DefaultSnapshotBytes = 8 << 20

// Server is one replica of the KV service: a Raft node, the state machine
// it drives, and the gRPC KV API in front of them.
type Server struct {
	kvpb.UnimplementedKVServer
	node    *raft.Node
	replica *kv.Replica
	timeout time.Duration
	reads   ReadMode
	members map[raft.NodeID]string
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
	var snapBytes uint64
	switch {
	case cfg.SnapshotBytes == 0:
		snapBytes = DefaultSnapshotBytes
	case cfg.SnapshotBytes > 0:
		snapBytes = uint64(cfg.SnapshotBytes)
	}
	replica := kv.NewReplica(node, kv.ReplicaConfig{MaxSessions: cfg.MaxSessions, SnapshotBytes: snapBytes})
	return &Server{
		node: node, replica: replica, timeout: cfg.ProposeTimeout, reads: cfg.Reads,
		members: maps.Clone(cfg.Members),
	}, nil
}

// Register adds the KV and Admin services to a gRPC server.
func (s *Server) Register(r grpc.ServiceRegistrar) {
	kvpb.RegisterKVServer(r, s)
	adminpb.RegisterAdminServer(r, admin{s: s})
}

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

// Get implements kvpb.KVServer. See ReadMode for how it is served.
func (s *Server) Get(ctx context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	var res kv.Result
	var h *kvpb.ResponseHeader
	var err error
	switch s.reads {
	case ReadsThroughLog:
		res, h, err = s.do(ctx, kv.Command{Op: kv.OpGet, Key: req.GetKey()})
	case ReadsFollowerUnsafe:
		res, h = s.replica.ReadLocal(req.GetKey()), &kvpb.ResponseHeader{Status: kvpb.Status_STATUS_OK}
	case ReadsLocalUnsafe:
		if st, serr := s.node.Status(); serr != nil || st.Role != raft.Leader { //nolint:contextcheck // local status query
			h = &kvpb.ResponseHeader{Status: kvpb.Status_STATUS_NOT_LEADER, LeaderHint: s.leaderHint()} //nolint:contextcheck // see leaderHint
		} else {
			res, h = s.replica.ReadLocal(req.GetKey()), &kvpb.ResponseHeader{Status: kvpb.Status_STATUS_OK}
		}
	default:
		res, h, err = s.read(ctx, req.GetKey())
	}
	if err != nil {
		return nil, err
	}
	return &kvpb.GetResponse{Header: h, Found: res.Found, Value: res.Value}, nil
}

// read serves a ReadIndex read. Every failure means the read was not
// served, so any status the client retries on is safe.
func (s *Server) read(ctx context.Context, key string) (kv.Result, *kvpb.ResponseHeader, error) {
	rctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	res, err := s.replica.Read(rctx, key)
	switch {
	case err == nil:
		return res, &kvpb.ResponseHeader{Status: kvpb.Status_STATUS_OK}, nil
	case errors.Is(err, raft.ErrNotLeader):
		return res, &kvpb.ResponseHeader{Status: kvpb.Status_STATUS_NOT_LEADER, LeaderHint: s.leaderHint()}, nil //nolint:contextcheck // see leaderHint
	case ctx.Err() != nil:
		return res, nil, status.FromContextError(ctx.Err()).Err()
	default: // lost leadership, no majority in time, or stopping
		return res, &kvpb.ResponseHeader{Status: kvpb.Status_STATUS_RETRY, LeaderHint: s.leaderHint()}, nil //nolint:contextcheck // see leaderHint
	}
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
