// Package daemon assembles a complete raftkv node: WAL storage, the gRPC
// Raft transport, the Raft node and KV server, one gRPC server for the
// Raft, KV and Admin APIs, and an HTTP server for Prometheus metrics,
// health checks and pprof. cmd/raftkv is a thin flag parser over it.
package daemon

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/pprof"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/themaheshrm/RaftForge/metrics"
	"github.com/themaheshrm/RaftForge/raft"
	"github.com/themaheshrm/RaftForge/server"
	"github.com/themaheshrm/RaftForge/skewclock"
	"github.com/themaheshrm/RaftForge/storage"
	grpctransport "github.com/themaheshrm/RaftForge/transport/grpc"
)

// Daemon is a running node.
type Daemon struct {
	cfg     Config
	log     *slog.Logger
	store   *storage.Store
	tr      *grpctransport.Transport
	srv     *server.Server
	metrics *metrics.Metrics
	gs      *grpc.Server
	lis     net.Listener
	hs      *http.Server
	hlis    net.Listener

	clock    *skewclock.Clock // with DebugClock
	serveErr chan error       // first error from a Serve loop
	stopOnce sync.Once
	stopErr  error
}

// Start validates cfg, recovers storage from cfg.DataDir and starts
// serving. Peers may start in any order: connections are retried in the
// background.
func Start(cfg Config, log *slog.Logger) (d *Daemon, err error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if log == nil {
		log = slog.Default()
	}
	log = log.With("node", cfg.ID)
	reads, _ := cfg.readMode() // validated above

	d = &Daemon{cfg: cfg, log: log, metrics: metrics.New(), serveErr: make(chan error, 2)}
	// Undo whatever was started if a later step fails.
	defer func() {
		if err != nil {
			_ = d.closeAll() // the start error is the one worth reporting
			d = nil
		}
	}()

	if d.store, err = storage.Open(cfg.DataDir); err != nil {
		return nil, fmt.Errorf("storage %s: %w", cfg.DataDir, err)
	}
	peers := map[raft.NodeID]string{}
	for id, addr := range cfg.Peers {
		peers[raft.NodeID(id)] = addr
	}
	d.tr, err = grpctransport.New(grpctransport.Config{
		ID: raft.NodeID(cfg.ID), Peers: peers,
		ConnsPerPeer: cfg.PeerConns, QueueDepth: cfg.PeerQueue, Workers: cfg.PeerWorkers, MaxMsgSize: cfg.MaxMsgSize,
		Observer: d.metrics,
	})
	if err != nil {
		return nil, err
	}

	rc := cfg.raftConfig(d.tr, d.store)
	rc.Clock = raft.RealClock()
	if cfg.DebugClock {
		d.clock = skewclock.New()
		rc.Clock = d.clock
	}
	rc.Rand = rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())) //nolint:gosec // election jitter, not cryptography
	d.srv, err = server.New(server.Config{
		Raft: rc, MaxSessions: cfg.MaxSessions, ProposeTimeout: time.Duration(cfg.ProposeTimeout),
		Reads: reads, SnapshotBytes: cfg.SnapshotBytes, Members: peers,
	})
	if err != nil {
		return nil, err
	}
	d.metrics.Watch(metrics.Source{Node: d.srv.Node(), Applied: d.srv.Replica().Applied, Transport: d.tr})

	d.lis = cfg.GRPCListener
	if d.lis == nil {
		if d.lis, err = net.Listen("tcp", cfg.Listen); err != nil {
			return nil, err
		}
	}
	d.gs = grpc.NewServer(append(grpctransport.ServerOptions(cfg.MaxMsgSize),
		grpc.ChainUnaryInterceptor(d.metrics.UnaryServerInterceptor()))...)
	d.srv.Register(d.gs)
	grpctransport.Register(d.gs, d.srv.Node(), d.metrics)

	d.hlis = cfg.HTTPListener
	if d.hlis == nil && cfg.HTTPListen != "" {
		if d.hlis, err = net.Listen("tcp", cfg.HTTPListen); err != nil {
			return nil, err
		}
	}
	if d.hlis != nil {
		d.hs = &http.Server{Handler: d.httpMux(), ReadHeaderTimeout: 10 * time.Second}
		go func() {
			if err := d.hs.Serve(d.hlis); err != nil && !errors.Is(err, http.ErrServerClosed) {
				d.serveErr <- fmt.Errorf("http: %w", err)
			}
		}()
	}
	go func() {
		if err := d.gs.Serve(d.lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			d.serveErr <- fmt.Errorf("grpc: %w", err)
		}
	}()

	attrs := []any{"grpc", d.lis.Addr().String(), "peers", cfg.Peers.String(), "data_dir", cfg.DataDir}
	if d.hlis != nil {
		attrs = append(attrs, "http", d.hlis.Addr().String())
	}
	log.Info("raftkv started", attrs...)
	return d, nil
}

func (d *Daemon) httpMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", d.metrics.Handler())
	// Live: the Raft node is running (it stops on a fatal storage error).
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		if _, err := d.srv.Node().Status(); err != nil { //nolint:contextcheck // local event-loop query, no I/O
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	// Ready: this node knows a leader for its current term, so it can
	// serve (or redirect) clients.
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		st, err := d.srv.Node().Status() //nolint:contextcheck // local event-loop query, no I/O
		switch {
		case err != nil:
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
		case st.Leader == raft.None:
			http.Error(w, "no leader", http.StatusServiceUnavailable)
		default:
			_, _ = fmt.Fprintf(w, "ok: leader %s, term %d\n", st.Leader, st.Term)
		}
	})
	if d.clock != nil {
		mux.HandleFunc("POST /debug/clock", func(w http.ResponseWriter, r *http.Request) {
			rate, err := strconv.ParseFloat(r.FormValue("rate"), 64)
			if err != nil || rate <= 0 {
				http.Error(w, "want rate=<float > 0>", http.StatusBadRequest)
				return
			}
			d.clock.SetRate(rate)
			d.log.Warn("clock rate changed", "rate", rate)
			_, _ = fmt.Fprintf(w, "rate %g\n", rate)
		})
	}
	// pprof on our own mux rather than http.DefaultServeMux, so nothing
	// else registered there is exposed by accident.
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

// Addr is the gRPC listen address.
func (d *Daemon) Addr() net.Addr { return d.lis.Addr() }

// HTTPAddr is the metrics/pprof address, or nil if disabled.
func (d *Daemon) HTTPAddr() net.Addr {
	if d.hlis == nil {
		return nil
	}
	return d.hlis.Addr()
}

// Server is the KV server (for tests).
func (d *Daemon) Server() *server.Server { return d.srv }

// Transport is the Raft transport (for tests).
func (d *Daemon) Transport() *grpctransport.Transport { return d.tr }

// Wait blocks until ctx is done (normal shutdown: returns nil), the Raft
// node stops on its own (a fatal error), or a server fails.
func (d *Daemon) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return nil
	case <-d.srv.Node().Done():
		return fmt.Errorf("raft node stopped: %w", d.srv.Stop())
	case err := <-d.serveErr:
		return err
	}
}

// Stop shuts down in dependency order: stop taking requests and let
// in-flight ones finish (up to ShutdownTimeout), then stop Raft, the
// transport, and finally storage. Idempotent.
func (d *Daemon) Stop() error {
	d.stopOnce.Do(func() {
		if d.hs != nil {
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			_ = d.hs.Shutdown(ctx)
			cancel()
		}
		done := make(chan struct{})
		go func() { d.gs.GracefulStop(); close(done) }()
		select {
		case <-done:
		case <-time.After(time.Duration(d.cfg.ShutdownTimeout)):
			d.log.Warn("graceful stop timed out; closing connections")
			d.gs.Stop()
			<-done
		}
		d.stopErr = d.closeAll()
		d.log.Info("raftkv stopped")
	})
	return d.stopErr
}

// closeAll releases everything Start created, in reverse order.
func (d *Daemon) closeAll() error {
	var errs []error
	if d.gs != nil {
		d.gs.Stop()
	} else if d.lis != nil {
		_ = d.lis.Close()
	}
	if d.hs != nil {
		_ = d.hs.Close()
	} else if d.hlis != nil {
		_ = d.hlis.Close()
	}
	if d.srv != nil {
		errs = append(errs, d.srv.Stop())
	}
	if d.tr != nil {
		errs = append(errs, d.tr.Close())
	}
	if d.store != nil {
		errs = append(errs, d.store.Close())
	}
	return errors.Join(errs...)
}
