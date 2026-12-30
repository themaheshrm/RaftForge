// Command raftkv runs one node of a raftkv cluster.
//
//	raftkv --id n1 --peers n1=10.0.0.1:7000,n2=10.0.0.2:7000,n3=10.0.0.3:7000 --data-dir /var/lib/raftkv
//
// Settings come from, lowest precedence first: built-in defaults, a JSON
// config file (--config or RAFTKV_CONFIG), environment variables
// (RAFTKV_ plus the flag name in upper case with - as _, e.g.
// RAFTKV_DATA_DIR), and flags. Run raftkv --help for the full list.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/themaheshrm/RaftForge/daemon"
)

// version is set at build time: -ldflags "-X main.version=..."
var version = "dev"

func main() {
	os.Exit(run(os.Args[1:], os.Getenv, os.Stderr))
}

func run(args []string, getenv func(string) string, stderr io.Writer) int {
	cfg, opts, err := loadConfig(args, getenv, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "raftkv:", err)
		return 2
	}
	if opts.version {
		_, _ = fmt.Fprintln(stderr, "raftkv", version)
		return 0
	}
	if err := cfg.Validate(); err != nil {
		_, _ = fmt.Fprintf(stderr, "raftkv: invalid configuration:\n%v\n", err)
		return 2
	}
	log, err := newLogger(stderr, opts.logLevel, opts.logFormat)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "raftkv:", err)
		return 2
	}
	d, err := daemon.Start(cfg, log)
	if err != nil {
		log.Error("start failed", "err", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	waitErr := d.Wait(ctx)
	if waitErr != nil {
		log.Error("node failed", "err", waitErr)
	} else {
		log.Info("shutting down")
	}
	if err := errors.Join(waitErr, d.Stop()); err != nil {
		return 1
	}
	return 0
}

type options struct {
	config    string
	logLevel  string
	logFormat string
	version   bool
}

// loadConfig applies defaults, then the config file, then RAFTKV_*
// variables, then flags. Flags and variables share names, so every
// setting can be given any of the three ways.
func loadConfig(args []string, getenv func(string) string, out io.Writer) (daemon.Config, options, error) {
	cfg := daemon.Defaults()
	opts := options{logLevel: "info", logFormat: "text"}
	fs := flag.NewFlagSet("raftkv", flag.ContinueOnError)
	fs.SetOutput(out)
	fs.Usage = func() {
		_, _ = fmt.Fprintf(out, "Usage: raftkv [flags]\n\nEvery flag can also be set as RAFTKV_<NAME> (e.g. RAFTKV_DATA_DIR) or in the --config JSON file.\n\n")
		fs.PrintDefaults()
	}

	fs.StringVar(&opts.config, "config", "", "JSON config file (keys as in daemon.Config, e.g. \"data_dir\")")
	fs.StringVar(&cfg.ID, "id", cfg.ID, "this node's ID (must appear in --peers)")
	fs.Var(&cfg.Peers, "peers", "all members, this node included: id=host:port,id=host:port,...")
	fs.BoolVar(&cfg.Join, "join", cfg.Join, "join a running cluster: wait to be added with raftctl member add")
	fs.StringVar(&cfg.Listen, "listen", cfg.Listen, "gRPC listen address (Raft, KV and Admin APIs)")
	fs.StringVar(&cfg.HTTPListen, "http", cfg.HTTPListen, "HTTP listen address for /metrics, /healthz, /readyz, /debug/pprof/ (empty: off)")
	fs.StringVar(&cfg.DataDir, "data-dir", cfg.DataDir, "directory for the WAL and snapshots")
	fs.Var(&cfg.ElectionTimeoutMin, "election-min", "minimum election timeout")
	fs.Var(&cfg.ElectionTimeoutMax, "election-max", "maximum election timeout")
	fs.Var(&cfg.HeartbeatInterval, "heartbeat", "leader heartbeat interval")
	fs.Var(&cfg.RPCTimeout, "rpc-timeout", "deadline of each Raft RPC (0: 2 × heartbeat)")
	fs.BoolVar(&cfg.PreVote, "prevote", cfg.PreVote, "run a pre-vote before each election (thesis §9.6)")
	fs.BoolVar(&cfg.LeaseReads, "lease-reads", cfg.LeaseReads, "serve reads under a leader lease (assumes bounded clock drift; same on every node)")
	fs.StringVar(&cfg.Reads, "reads", cfg.Reads, "how Get is served: readindex or log")
	fs.Int64Var(&cfg.SnapshotBytes, "snapshot-bytes", cfg.SnapshotBytes, "snapshot after this many bytes of applied log (negative: never)")
	fs.IntVar(&cfg.SnapshotChunkSize, "snapshot-chunk", cfg.SnapshotChunkSize, "bytes per InstallSnapshot chunk")
	fs.IntVar(&cfg.MaxSessions, "max-sessions", cfg.MaxSessions, "client session table size (0: default)")
	fs.Var(&cfg.ProposeTimeout, "propose-timeout", "how long a write waits to commit before answering RETRY")
	fs.IntVar(&cfg.MaxAppendEntries, "max-append-entries", cfg.MaxAppendEntries, "most log entries per AppendEntries (1: no batching)")
	fs.IntVar(&cfg.MaxInflightAppends, "max-inflight-appends", cfg.MaxInflightAppends, "unacknowledged AppendEntries per follower (1: no pipelining)")
	fs.IntVar(&cfg.MaxProposalBatch, "max-proposal-batch", cfg.MaxProposalBatch, "most proposals appended with one fsync (1: no group commit)")
	fs.IntVar(&cfg.MaxReadBatch, "max-read-batch", cfg.MaxReadBatch, "most reads confirmed by one heartbeat round (1: no batching)")
	fs.BoolVar(&cfg.GroupSync, "group-sync", cfg.GroupSync, "fsync once for all queued inputs before answering any")
	fs.IntVar(&cfg.PeerConns, "peer-conns", cfg.PeerConns, "gRPC connections per peer (1 lane each for control, the rest for data)")
	fs.IntVar(&cfg.PeerQueue, "peer-queue", cfg.PeerQueue, "send queue depth per peer and lane; a full queue sheds RPCs")
	fs.IntVar(&cfg.PeerWorkers, "peer-workers", cfg.PeerWorkers, "concurrent RPCs per peer and lane")
	fs.IntVar(&cfg.MaxMsgSize, "max-msg-size", cfg.MaxMsgSize, "largest gRPC message, bytes")
	fs.Var(&cfg.ShutdownTimeout, "shutdown-timeout", "how long shutdown waits for in-flight RPCs")
	fs.BoolVar(&cfg.DebugClock, "debug-clock", cfg.DebugClock, "testing only: skewable Raft clock, set with POST /debug/clock?rate=R on the HTTP port")
	fs.StringVar(&opts.logLevel, "log-level", opts.logLevel, "debug, info, warn or error")
	fs.StringVar(&opts.logFormat, "log-format", opts.logFormat, "text or json")
	fs.BoolVar(&opts.version, "version", false, "print the version and exit")

	// The config file must be read before variables and flags are
	// applied, and it is named by one of them, so find it first.
	path := getenv(envName("config"))
	for i, a := range args {
		name, val, hasVal := strings.Cut(strings.TrimLeft(a, "-"), "=")
		if !strings.HasPrefix(a, "-") || name != "config" {
			continue
		}
		if hasVal {
			path = val
		} else if i+1 < len(args) {
			path = args[i+1]
		}
	}
	if path != "" {
		if err := readConfigFile(path, &cfg); err != nil {
			return cfg, opts, err
		}
	}

	var errs []error
	fs.VisitAll(func(f *flag.Flag) {
		if f.Name == "config" {
			return
		}
		if v := getenv(envName(f.Name)); v != "" {
			if err := fs.Set(f.Name, v); err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", envName(f.Name), err))
			}
		}
	})
	if err := errors.Join(errs...); err != nil {
		return cfg, opts, err
	}
	if err := fs.Parse(args); err != nil {
		return cfg, opts, err
	}
	if fs.NArg() > 0 {
		return cfg, opts, fmt.Errorf("unexpected arguments: %q", fs.Args())
	}
	return cfg, opts, nil
}

func envName(flagName string) string {
	return "RAFTKV_" + strings.ToUpper(strings.ReplaceAll(flagName, "-", "_"))
}

func readConfigFile(path string, cfg *daemon.Config) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields() // a typo should fail loudly, not be ignored
	if err := dec.Decode(cfg); err != nil {
		return fmt.Errorf("config %s: %w", path, err)
	}
	return nil
}

func newLogger(w io.Writer, level, format string) (*slog.Logger, error) {
	var lv slog.Level
	if err := lv.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("log-level: %w", err)
	}
	o := &slog.HandlerOptions{Level: lv}
	switch format {
	case "text":
		return slog.New(slog.NewTextHandler(w, o)), nil
	case "json":
		return slog.New(slog.NewJSONHandler(w, o)), nil
	default:
		return nil, fmt.Errorf("log-format must be text or json, got %q", format)
	}
}
