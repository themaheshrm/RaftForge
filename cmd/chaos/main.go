// Command chaos runs Jepsen-style scenarios against raftkv and checks every
// history for linearizability with Porcupine.
//
//	go run ./cmd/chaos -scenarios 1000                 # in-memory, all faults
//	go run -tags raftbugs ./cmd/chaos -bug forget-vote # prove the checker catches a bug
//	go run ./cmd/chaos -backend docker -compose deploy/docker-compose.yml -scenarios 5
//
// Each scenario runs concurrent clients doing Get/Put/CAS on a few keys
// while a nemesis kills, restarts, partitions, pauses, slows and skews
// nodes. Failed scenarios leave their seed, history, fault log and an HTML
// visualization under -out. The exit status is 0 when the result is the
// expected one: no violation without -bug, at least one with it.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"time"

	"github.com/themaheshrm/RaftForge/chaos"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

// config is what the command line asks for.
type config struct {
	backend, compose string
	parallel         int
	quiet            bool
	options          chaos.Options
}

// parseFlags turns the command line into a config.
func parseFlags(args []string, stderr io.Writer) (config, error) {
	fs := flag.NewFlagSet("chaos", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var (
		backend  = fs.String("backend", "inmem", "inmem or docker")
		n        = fs.Int("scenarios", 100, "number of scenarios")
		seed     = fs.Uint64("seed", 1, "seed of the first scenario (scenario i uses seed+i)")
		parallel = fs.Int("parallel", runtime.NumCPU(), "in-memory scenarios run at once")
		nodes    = fs.Int("nodes", 0, "cluster size (0: 3 or 5, chosen per scenario; docker: the compose cluster's)")
		preVote  = fs.String("prevote", "", "on, off, or empty: chosen per scenario (in-memory)")
		duration = fs.Duration("duration", 0, "length of each scenario (default 3s in-memory, 30s docker)")
		clients  = fs.Int("clients", 8, "concurrent clients")
		keys     = fs.Int("keys", 4, "keys per scenario (few keys = many conflicts)")
		faults   = fs.String("faults", "all", "comma-separated faults to inject, or all")
		bug      = fs.String("bug", "", fmt.Sprintf("inject a bug: one of %v (raft bugs need -tags raftbugs)", chaos.Bugs))
		out      = fs.String("out", "chaos-out", "directory for failed scenarios' artifacts")
		checkTO  = fs.Duration("check-timeout", time.Minute, "Porcupine time limit per history")
		compose  = fs.String("compose", "deploy/docker-compose.yml", "docker: compose file of the running cluster")
		member   = fs.Bool("membership", false, "add and remove servers during each scenario (in-memory)")
		quiet    = fs.Bool("q", false, "no per-scenario progress lines")
	)
	if err := fs.Parse(args); err != nil {
		return config{}, err
	}
	if *preVote != "" && *preVote != "on" && *preVote != "off" {
		return config{}, errors.New("-prevote must be on or off")
	}
	fl, err := chaos.ParseFaults(*faults)
	if err != nil {
		return config{}, err
	}
	// The flags a rerun must repeat: those that were set, except the ones
	// that pick the scenarios or where the output goes.
	var rerun []string
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "seed", "scenarios", "parallel", "out", "q":
		default:
			rerun = append(rerun, "-"+f.Name+"="+f.Value.String())
		}
	})
	return config{
		backend: *backend, compose: *compose, parallel: *parallel, quiet: *quiet,
		options: chaos.Options{
			Scenarios: *n, Seed: *seed, Nodes: *nodes, PreVote: *preVote, Duration: *duration, Clients: *clients, Keys: *keys,
			Faults: fl, Bug: *bug, Membership: *member, OutDir: *out, CheckTimeout: *checkTO, Args: rerun,
		},
	}, nil
}

// forBackend fills in the settings that depend on the backend; nodes is
// the size of the compose cluster (docker only).
func forBackend(o chaos.Options, backend string, nodes int) chaos.Options {
	switch backend {
	case "inmem":
		if o.Duration == 0 {
			o.Duration = 3 * time.Second
		}
	case "docker":
		if o.Duration == 0 {
			o.Duration = 30 * time.Second
		}
		o.Nodes, o.Pace = nodes, 10
	}
	return o
}

func run(args []string, stdout, stderr io.Writer) int {
	cfg, err := parseFlags(args, stderr)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "chaos:", err)
		return 2
	}
	o := cfg.options
	bug, out := &o.Bug, &o.OutDir
	if !cfg.quiet {
		o.Progress = stderr
	}

	var b chaos.Backend
	switch cfg.backend {
	case "inmem":
		o = forBackend(o, cfg.backend, 0)
		ib, err := chaos.NewInMemBackend(cfg.parallel, *bug)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, "chaos:", err)
			return 2
		}
		b = ib
	case "docker":
		if o.Membership {
			_, _ = fmt.Fprintln(stderr, "chaos: -membership is in-memory only")
			return 2
		}
		if *bug != "" {
			_, _ = fmt.Fprintln(stderr, "chaos: -bug is in-memory only (the image is built without -tags raftbugs)")
			return 2
		}
		d, err := chaos.NewDocker(chaos.DockerOptions{ComposeFile: cfg.compose})
		if err != nil {
			_, _ = fmt.Fprintln(stderr, "chaos:", err)
			return 2
		}
		defer func() { _ = d.Close() }()
		o = forBackend(o, cfg.backend, len(d.Nodes()))
		b = chaos.DockerBackend{C: d}
	default:
		_, _ = fmt.Fprintf(stderr, "chaos: unknown backend %q\n", cfg.backend)
		return 2
	}

	sum := chaos.Run(b, o)
	_, _ = fmt.Fprintln(stdout)
	sum.Print(stdout)
	caught := len(sum.Violations)
	switch {
	case sum.Errors > 0:
		// A scenario that did not run proves nothing: never report success.
		_, _ = fmt.Fprintf(stdout, "\nFAIL: %d scenario(s) did not run cleanly\n", sum.Errors)
		return 1
	case *bug == "" && caught == 0:
		return 0
	case *bug == "":
		_, _ = fmt.Fprintf(stdout, "\nFAIL: %d linearizability violation(s); artifacts under %s\n", caught, *out)
		return 1
	case caught > 0:
		_, _ = fmt.Fprintf(stdout, "\nbug %s caught in %d of %d scenarios\n", *bug, caught, sum.Scenarios)
		return 0
	default:
		_, _ = fmt.Fprintf(stdout, "\nbug %s NOT caught in %d scenarios\n", *bug, sum.Scenarios)
		return 1
	}
}
