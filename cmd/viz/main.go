// Command viz shows a raftkv cluster in the browser, for demos.
//
//	viz --demo                       start a 5-node local cluster and control it
//	viz --demo --compose deploy/docker-compose.5.yml
//	                                 control a running compose cluster
//	viz --endpoints localhost:7001,localhost:7002,localhost:7003
//	                                 watch a cluster, read-only
//
// The page is fed by polling every node's Admin.Status. Controls exist only
// with --demo, which refuses to listen on anything but loopback.
package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
)

//go:embed static
var static embed.FS

const pollEvery = 200 * time.Millisecond

func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		_, _ = fmt.Fprintln(os.Stderr, "viz:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	fl := flag.NewFlagSet("viz", flag.ContinueOnError)
	listen := fl.String("listen", "127.0.0.1:8080", "address of the web page")
	demo := fl.Bool("demo", false, "enable cluster controls (loopback only)")
	compose := fl.String("compose", "", "control the running cluster of this compose file instead of starting one")
	endpoints := fl.String("endpoints", "", "watch these nodes, read-only: host:port,...")
	var o localOptions
	fl.StringVar(&o.Binary, "raftkv", "", "raftkv binary for the local cluster (default: next to viz)")
	fl.IntVar(&o.Nodes, "nodes", 5, "size of the local cluster")
	fl.DurationVar(&o.ElectMin, "election-min", time.Second, "local cluster: minimum election timeout (slow enough to watch)")
	fl.DurationVar(&o.ElectMax, "election-max", 2*time.Second, "local cluster: maximum election timeout")
	fl.DurationVar(&o.Heartbeat, "heartbeat", 200*time.Millisecond, "local cluster: heartbeat interval")
	if err := fl.Parse(args); err != nil {
		return err
	}
	if *demo && !loopback(*listen) {
		return fmt.Errorf("--demo controls can kill nodes: --listen must be a loopback address, not %q", *listen)
	}
	if *demo == (*endpoints != "") {
		return errors.New("use either --demo or --endpoints")
	}

	ctx, stopSignals := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stopSignals()

	// Take the port first, so a second copy fails before starting nodes.
	lis, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer func() { _ = lis.Close() }()

	var be backend
	var eps func() map[string]string
	switch {
	case !*demo:
		fixed := map[string]string{}
		for i, addr := range strings.Split(*endpoints, ",") {
			fixed[fmt.Sprintf("n%d", i+1)] = strings.TrimSpace(addr)
		}
		eps = func() map[string]string { return fixed }
	case *compose != "":
		if be, err = newDocker(*compose); err != nil {
			return err
		}
		eps = be.Endpoints
	default:
		if o.Binary == "" {
			exe, err := os.Executable()
			if err != nil {
				return err
			}
			o.Binary = filepath.Join(filepath.Dir(exe), "raftkv"+filepath.Ext(exe))
		}
		if be, err = newLocal(o); err != nil {
			return err
		}
		eps = be.Endpoints
	}

	a := newApp(*demo, be, eps)
	polled := make(chan struct{})
	go func() { a.run(ctx, pollEvery); close(polled) }()
	srv := &http.Server{
		Handler: a.handler(), ReadHeaderTimeout: 10 * time.Second,
		// Ends the event streams on shutdown.
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	served := make(chan error, 1)
	go func() { served <- srv.Serve(lis) }()
	_, _ = fmt.Printf("visualizer: http://localhost:%d  (Ctrl+C to stop)\n", lis.Addr().(*net.TCPAddr).Port)

	select {
	case <-ctx.Done():
	case err = <-served:
	}
	stopSignals()
	sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = srv.Shutdown(sctx)
	<-polled
	a.shutdown()
	if be != nil {
		a.ops.Lock() // let a running control finish
		defer a.ops.Unlock()
		err = errors.Join(err, be.Close())
		_, _ = fmt.Println("visualizer: cluster stopped")
	}
	return err
}

func loopback(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	ip := net.ParseIP(host)
	return host == "localhost" || (ip != nil && ip.IsLoopback())
}

func (a *app) handler() http.Handler {
	// Windows takes MIME types from the registry, which may be wrong.
	_ = mime.AddExtensionType(".js", "text/javascript; charset=utf-8")
	pages, err := fs.Sub(static, "static")
	if err != nil {
		panic(err) // the directory is embedded
	}
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(pages))
	mux.HandleFunc("GET /events", a.events)
	if a.demo {
		mux.HandleFunc("POST /api/control", a.control)
	}
	return localOnly(a.demo, mux)
}

// localOnly rejects requests addressed to another name (DNS rebinding) or
// sent by another site's page while the controls are enabled.
func localOnly(demo bool, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if demo {
			local := []string{"localhost", "127.0.0.1", "::1"}
			host := (&url.URL{Host: r.Host}).Hostname()
			origin := r.Header.Get("Origin")
			if !slices.Contains(local, host) || (origin != "" && origin != "http://"+r.Host) {
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

// events streams "state" frames and "log" timeline events (SSE).
func (a *app) events(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-store")
	send := func(event string, v any) bool {
		b, err := json.Marshal(v)
		if err != nil {
			return false
		}
		_, err = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, b)
		return err == nil
	}
	seen := 0
	for {
		frame, events, news := a.tl.since(seen)
		for _, e := range events {
			if !send("log", e) {
				return
			}
			seen = e.Seq
		}
		if !send("state", frame) {
			return
		}
		flusher.Flush()
		select {
		case <-r.Context().Done():
			return
		case <-news:
		}
	}
}

func (a *app) control(w http.ResponseWriter, r *http.Request) {
	// A JSON content type cannot be sent cross-site without a preflight.
	if ct, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); ct != "application/json" {
		http.Error(w, "want application/json", http.StatusUnsupportedMediaType)
		return
	}
	var req Request
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := a.do(r.Context(), req); err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
