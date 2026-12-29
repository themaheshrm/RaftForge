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
	"flag"
	"fmt"
	"io"
	"os"
	"runtime"
	"time"

	"github.com/themaheshrm/RaftForge/chaos"
)

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

func run(args []string, stdout, stderr io.Writer) int {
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
		quiet    = fs.Bool("q", false, "no per-scenario progress lines")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *preVote != "" && *preVote != "on" && *preVote != "off" {
		_, _ = fmt.Fprintln(stderr, "chaos: -prevote must be on or off")
		return 2
	}
	fl, err := chaos.ParseFaults(*faults)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "chaos:", err)
		return 2
	}
	o := chaos.Options{
		Scenarios: *n, Seed: *seed, Nodes: *nodes, PreVote: *preVote, Duration: *duration, Clients: *clients, Keys: *keys,
		Faults: fl, Bug: *bug, OutDir: *out, CheckTimeout: *checkTO,
	}
	if !*quiet {
		o.Progress = stderr
	}

	var b chaos.Backend
	switch *backend {
	case "inmem":
		if o.Duration == 0 {
			o.Duration = 3 * time.Second
		}
		ib, err := chaos.NewInMemBackend(*parallel, *bug)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, "chaos:", err)
			return 2
		}
		b = ib
	case "docker":
		if *bug != "" {
			_, _ = fmt.Fprintln(stderr, "chaos: -bug is in-memory only (the image is built without -tags raftbugs)")
			return 2
		}
		d, err := chaos.NewDocker(chaos.DockerOptions{ComposeFile: *compose})
		if err != nil {
			_, _ = fmt.Fprintln(stderr, "chaos:", err)
			return 2
		}
		defer func() { _ = d.Close() }()
		if o.Duration == 0 {
			o.Duration = 30 * time.Second
		}
		o.Nodes, o.Pace = len(d.Nodes()), 10
		b = chaos.DockerBackend{C: d}
	default:
		_, _ = fmt.Fprintf(stderr, "chaos: unknown backend %q\n", *backend)
		return 2
	}

	sum := chaos.Run(b, o)
	_, _ = fmt.Fprintln(stdout)
	sum.Print(stdout)
	caught := len(sum.Violations)
	switch {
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
