// Package metrics exports a raftkv node's state to Prometheus.
//
// Raft state (term, role, indexes, lags, election counters) and transport
// queues are read when Prometheus scrapes, from raft.Node.Status and
// grpctransport.Transport.Stats, so raft/ stays free of instrumentation and
// a scrape always sees current values. RPC and KV request latencies are
// recorded as they happen, through grpctransport.Observer and a gRPC
// interceptor.
//
// Lags are counted in log entries:
//
//	raft_commit_lag_entries         last_index - commit_index: entries in this
//	                                node's log not yet known to be committed
//	raft_apply_lag_entries          commit_index - applied_index: committed but
//	                                not yet applied by the KV state machine
//	raft_follower_lag_entries{peer} (leader only) last_index - matchIndex[peer]:
//	                                how far each follower's log trails
package metrics

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/themaheshrm/RaftForge/proto/kvpb"
	"github.com/themaheshrm/RaftForge/raft"
	grpctransport "github.com/themaheshrm/RaftForge/transport/grpc"
)

// Metrics owns a Prometheus registry with the Go runtime and process
// collectors, the latency histograms, and (after Watch) the Raft collector.
type Metrics struct {
	reg       *prometheus.Registry
	rpcSend   *prometheus.HistogramVec
	rpcHandle *prometheus.HistogramVec
	kvReq     *prometheus.HistogramVec
}

var _ grpctransport.Observer = (*Metrics)(nil)

// New creates the registry and the latency histograms.
func New() *Metrics {
	m := &Metrics{
		reg: prometheus.NewRegistry(),
		rpcSend: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "raft_rpc_duration_seconds",
			Help: "Outbound Raft RPC latency, from leaving the send queue to the reply, by peer, method and outcome.",
			// 100µs .. ~3.3s
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16),
		}, []string{"peer", "method", "outcome"}),
		rpcHandle: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "raft_rpc_handle_duration_seconds",
			Help:    "Inbound Raft RPC handling time (event loop plus fsync), by method and outcome.",
			Buckets: prometheus.ExponentialBuckets(0.0001, 2, 16),
		}, []string{"method", "outcome"}),
		kvReq: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "raftkv_request_duration_seconds",
			Help: "Client-facing gRPC request latency (KV and Admin APIs), by method and status.",
			// 500µs .. ~4s
			Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14),
		}, []string{"method", "status"}),
	}
	m.reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		m.rpcSend, m.rpcHandle, m.kvReq,
	)
	return m
}

// Registry is the underlying registry, to register more collectors.
func (m *Metrics) Registry() *prometheus.Registry { return m.reg }

// Handler serves the registry in the Prometheus exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{Registry: m.reg})
}

// ObserveSend implements grpctransport.Observer.
func (m *Metrics) ObserveSend(peer raft.NodeID, method string, d time.Duration, err error) {
	m.rpcSend.WithLabelValues(string(peer), method, Outcome(err)).Observe(d.Seconds())
}

// ObserveHandle implements grpctransport.Observer.
func (m *Metrics) ObserveHandle(method string, d time.Duration, err error) {
	m.rpcHandle.WithLabelValues(method, Outcome(err)).Observe(d.Seconds())
}

// Outcome classifies an RPC error for the outcome label: ok, timeout,
// canceled, unavailable or error.
func Outcome(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}
	switch status.Code(err) {
	case codes.DeadlineExceeded:
		return "timeout"
	case codes.Canceled:
		return "canceled"
	case codes.Unavailable:
		return "unavailable"
	default:
		return "error"
	}
}

// raftService is the Raft service's gRPC name prefix; its RPCs have their
// own histograms (ObserveHandle), so the interceptor skips them.
const raftService = "/raftkv.raft.v1.Raft/"

// UnaryServerInterceptor records raftkv_request_duration_seconds for every
// unary RPC except the Raft service's. The status label is the KV
// response header's status (ok, not_leader, retry, session_expired) or,
// when the RPC failed, the gRPC code (e.g. deadline_exceeded).
func (m *Metrics) UnaryServerInterceptor() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		if strings.HasPrefix(info.FullMethod, raftService) {
			return h(ctx, req)
		}
		start := time.Now()
		resp, err := h(ctx, req)
		m.kvReq.WithLabelValues(methodName(info.FullMethod), requestStatus(resp, err)).Observe(time.Since(start).Seconds())
		return resp, err
	}
}

func methodName(full string) string {
	if i := strings.LastIndexByte(full, '/'); i >= 0 {
		return full[i+1:]
	}
	return full
}

func requestStatus(resp any, err error) string {
	if err != nil {
		return toSnake(status.Code(err).String())
	}
	if h, ok := resp.(interface{ GetHeader() *kvpb.ResponseHeader }); ok {
		s := h.GetHeader().GetStatus()
		return strings.ToLower(strings.TrimPrefix(s.String(), "STATUS_"))
	}
	return "ok"
}

// toSnake turns a gRPC code name (DeadlineExceeded) into deadline_exceeded.
func toSnake(s string) string {
	var b strings.Builder
	for i, r := range s {
		if r >= 'A' && r <= 'Z' {
			if i > 0 {
				b.WriteByte('_')
			}
			r += 'a' - 'A'
		}
		b.WriteRune(r)
	}
	return b.String()
}
