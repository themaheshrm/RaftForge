package bench

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"time"
)

// Settings are the write- and read-path optimizations of one server
// configuration (the raftkv flags of the same names).
type Settings struct {
	MaxAppendEntries   int  `json:"max_append_entries"`
	MaxInflightAppends int  `json:"max_inflight_appends"`
	MaxProposalBatch   int  `json:"max_proposal_batch"`
	GroupSync          bool `json:"group_sync"`
	MaxReadBatch       int  `json:"max_read_batch"`
}

// The measured configurations. Off is every optimization disabled.
var (
	Off = Settings{MaxAppendEntries: 1, MaxInflightAppends: 1, MaxProposalBatch: 1, MaxReadBatch: 1}
	All = Settings{MaxAppendEntries: 64, MaxInflightAppends: 8, MaxProposalBatch: 256, GroupSync: true, MaxReadBatch: 256}
)

// Default is what raftkv runs with out of the box: All without pipelining,
// which showed no consistent gain (bench/results/results.md).
var Default = func() Settings { s := All; s.MaxInflightAppends = 1; return s }()

// Config is a named Settings.
type Config struct {
	Name string `json:"name"`
	// Ladder configs each add one optimization to the one before;
	// the rest remove one from All.
	Ladder bool `json:"ladder"`
	Settings
}

// Configs are the runs of the suite.
func Configs() []Config {
	s := Off
	ladder := []Config{{Name: "baseline", Ladder: true, Settings: s}}
	add := func(name string) { ladder = append(ladder, Config{Name: name, Ladder: true, Settings: s}) }
	s.MaxAppendEntries = All.MaxAppendEntries
	add("+append batching")
	s.MaxInflightAppends = All.MaxInflightAppends
	add("+pipelining")
	s.MaxProposalBatch, s.GroupSync = All.MaxProposalBatch, true
	add("+group fsync")
	s.MaxReadBatch = All.MaxReadBatch
	add("+readindex batching")

	without := func(name string, f func(*Settings)) Config {
		s := All
		f(&s)
		return Config{Name: name, Settings: s}
	}
	// (All without ReadIndex batching is the "+group fsync" step.)
	return append(ladder,
		without("all -append batching", func(s *Settings) { s.MaxAppendEntries = 1 }),
		without("all -pipelining", func(s *Settings) { s.MaxInflightAppends = 1 }),
		without("all -group fsync", func(s *Settings) { s.MaxProposalBatch, s.GroupSync = 1, false }),
	)
}

// Flags are the raftkv flags for s, with the timers and compaction setting
// every run uses: election timeouts long enough that a loaded machine does
// not change leader mid-measurement, and no snapshots.
func (s Settings) Flags() []string {
	return []string{
		"--election-min", "1s", "--election-max", "2s", "--heartbeat", "50ms", "--rpc-timeout", "1s",
		"--snapshot-bytes", "-1",
		"--max-append-entries", strconv.Itoa(s.MaxAppendEntries),
		"--max-inflight-appends", strconv.Itoa(s.MaxInflightAppends),
		"--max-proposal-batch", strconv.Itoa(s.MaxProposalBatch),
		"--group-sync=" + strconv.FormatBool(s.GroupSync),
		"--max-read-batch", strconv.Itoa(s.MaxReadBatch),
	}
}

// Named is a named workload mix.
type Named struct {
	Name      string  `json:"name"`
	ReadRatio float64 `json:"read_ratio"`
}

// Suite describes a whole benchmark.
type Suite struct {
	Binary, DataRoot string
	Nodes            []int
	Mixes            []Named
	Rates            []float64 // open-loop arrival rates (baseline and all)
	Reps             int
	Load             Workload // ReadRatio and Rate are set per run
}

// Run is one measured cell: the median of Reps runs, by throughput.
type Run struct {
	Config string  `json:"config"`
	Ladder bool    `json:"ladder"`
	Nodes  int     `json:"nodes"`
	Mix    string  `json:"mix"`
	Rate   float64 `json:"rate,omitempty"`
	Result
	// Range of throughput across the repetitions.
	MinOps float64 `json:"min_ops_per_sec"`
	MaxOps float64 `json:"max_ops_per_sec"`
	// LeaderChanged marks a cell in which some repetition saw an election.
	LeaderChanged bool `json:"leader_changed,omitempty"`
}

// Report is the suite's output (results.json).
type Report struct {
	When      time.Time `json:"when"`
	OS        string    `json:"os"`
	CPUs      int       `json:"cpus"`
	GoVersion string    `json:"go_version"`
	Load      Workload  `json:"load"`
	Reps      int       `json:"reps"`
	Configs   []Config  `json:"configs"`
	Runs      []Run     `json:"runs"`
}

// RunSuite measures every cell and rewrites dir/results.json after each,
// so an interrupted run keeps what it has.
func RunSuite(ctx context.Context, s Suite, dir string, progress io.Writer) error {
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	rep := Report{
		When: time.Now().UTC(), OS: runtime.GOOS + "/" + runtime.GOARCH, CPUs: runtime.NumCPU(),
		GoVersion: runtime.Version(), Load: s.Load, Reps: s.Reps, Configs: Configs(),
	}
	cell := func(cfg Config, nodes int, mix Named, rate float64) error {
		w := s.Load
		w.ReadRatio, w.Rate = mix.ReadRatio, rate
		var results []Result
		changed := false
		for range s.Reps {
			c, err := StartCluster(ctx, s.Binary, s.DataRoot, nodes, cfg.Flags())
			if err != nil {
				return err
			}
			before, _ := c.Leader(ctx)
			r, err := Load(ctx, c.Servers, w)
			after, _ := c.Leader(ctx)
			if serr := c.Stop(); err == nil {
				err = serr
			}
			if err != nil {
				return fmt.Errorf("%s n=%d %s: %w", cfg.Name, nodes, mix.Name, err)
			}
			changed = changed || before != after
			results = append(results, r)
		}
		slices.SortFunc(results, func(a, b Result) int { return int(a.OpsPerSec - b.OpsPerSec) })
		run := Run{
			Config: cfg.Name, Ladder: cfg.Ladder, Nodes: nodes, Mix: mix.Name, Rate: rate,
			Result: results[len(results)/2], MinOps: results[0].OpsPerSec, MaxOps: results[len(results)-1].OpsPerSec,
			LeaderChanged: changed,
		}
		rep.Runs = append(rep.Runs, run)
		_, _ = fmt.Fprintf(progress, "n=%d %-6s %-22s rate=%-6.0f %8.0f ops/s  p50 %.1f  p99 %.1f ms  err %d\n",
			nodes, mix.Name, cfg.Name, rate, run.OpsPerSec, run.P50, run.P99, run.Errors)
		b, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(dir, "results.json"), b, 0o644)
	}
	for _, nodes := range s.Nodes {
		for _, mix := range s.Mixes {
			for _, cfg := range rep.Configs {
				if err := cell(cfg, nodes, mix, 0); err != nil {
					return err
				}
			}
		}
	}
	all := Config{Name: "+readindex batching", Ladder: true, Settings: All}
	for _, nodes := range s.Nodes {
		for _, rate := range s.Rates {
			for _, cfg := range []Config{rep.Configs[0], all} {
				if err := cell(cfg, nodes, Named{Name: "mixed", ReadRatio: 0.5}, rate); err != nil {
					return err
				}
			}
		}
	}
	return nil
}
