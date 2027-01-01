// Command bench load-tests raftkv.
//
//	go run ./cmd/bench load -servers n1=:7001,n2=:7002,n3=:7003 -read-ratio 0.9   # a running cluster
//	go run ./cmd/bench load -servers ... -rate 5000                               # open loop
//	go run ./cmd/bench suite -raftkv bin/raftkv          # before/after every optimization
//	go run ./cmd/bench profile -raftkv bin/raftkv        # leader CPU profiles under load
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"time"

	"github.com/themaheshrm/RaftForge/bench"
	"github.com/themaheshrm/RaftForge/daemon"
)

func main() { os.Exit(realMain()) }

// realMain returns the exit code, so that its deferred calls run.
func realMain() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		return 1
	}
	return 0
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: bench load|suite|profile [flags]")
	}
	cmd := args[0]
	fs := flag.NewFlagSet("bench "+cmd, flag.ContinueOnError)
	w := bench.Workload{}
	fs.IntVar(&w.Clients, "clients", 64, "concurrent client sessions")
	fs.IntVar(&w.ValueSize, "value-size", 128, "bytes per value")
	fs.IntVar(&w.Keys, "keys", 1000, "number of distinct keys")
	fs.DurationVar(&w.Warmup, "warmup", 2*time.Second, "unrecorded lead-in")
	fs.DurationVar(&w.Duration, "duration", 6*time.Second, "measured time")

	switch cmd {
	case "load":
		var servers daemon.PeerMap
		fs.Var(&servers, "servers", "id=host:port,... of a running cluster")
		fs.Float64Var(&w.ReadRatio, "read-ratio", 0.5, "fraction of operations that are reads")
		fs.Float64Var(&w.Rate, "rate", 0, "open-loop arrival rate, ops/s (0: closed loop)")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if len(servers) == 0 {
			return errors.New("-servers is required")
		}
		r, err := bench.Load(ctx, servers, w)
		if err != nil {
			return err
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(r)

	case "suite":
		s := bench.Suite{
			Mixes: []bench.Named{{Name: "write", ReadRatio: 0}, {Name: "mixed", ReadRatio: 0.5}, {Name: "read", ReadRatio: 1}},
		}
		fs.StringVar(&s.Binary, "raftkv", "bin/raftkv", "server binary")
		fs.StringVar(&s.DataRoot, "data", "", "parent of the data directories (default: the system temp dir)")
		fs.IntVar(&s.Reps, "reps", 3, "repetitions per cell; the median is reported")
		out := fs.String("out", "bench/results", "output directory")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		s.Load, s.Nodes, s.Rates = w, []int{3, 5}, []float64{500, 2000, 8000}
		return bench.RunSuite(ctx, s, *out, os.Stdout)

	case "profile":
		binary := fs.String("raftkv", "bin/raftkv", "server binary")
		data := fs.String("data", "", "parent of the data directories")
		out := fs.String("out", "bench/results", "output directory")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if err := os.MkdirAll(*out, 0o750); err != nil {
			return err
		}
		const seconds = 20 * time.Second
		for _, mix := range []bench.Named{{Name: "write", ReadRatio: 0}, {Name: "read", ReadRatio: 1}} {
			c, err := bench.StartCluster(ctx, *binary, *data, 3, bench.Default.Flags())
			if err != nil {
				return err
			}
			lw := w
			lw.ReadRatio, lw.Duration = mix.ReadRatio, seconds+6*time.Second
			profiled := make(chan error, 1)
			go func() {
				time.Sleep(lw.Warmup + 2*time.Second)
				profiled <- c.Profile(ctx, seconds, filepath.Join(*out, "cpu-"+mix.Name+".pprof"))
			}()
			r, err := bench.Load(ctx, c.Servers, lw)
			err = errors.Join(err, <-profiled, c.Stop())
			if err != nil {
				return err
			}
			fmt.Printf("%s: %.0f ops/s while profiling\n", mix.Name, r.OpsPerSec)
		}
		return nil
	}
	return fmt.Errorf("unknown command %q", cmd)
}
