package chaos

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"text/tabwriter"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/themaheshrm/RaftForge/raft"
)

// Scenario is everything that defines one run. Seed alone determines the
// rest when the Scenario comes from Plan.
type Scenario struct {
	Seed     uint64        `json:"seed"`
	Nodes    int           `json:"nodes"`
	PreVote  bool          `json:"pre_vote"` // raft.Config.PreVote (in-memory; Docker uses the cluster's)
	Duration time.Duration `json:"duration"`
	Workload Workload      `json:"workload"`
	Nemesis  Nemesis       `json:"nemesis"`
	Bug      string        `json:"bug,omitempty"`
	// Membership adds and removes servers during the run (membership.go).
	// The backend's cluster must be Reconfigurable.
	Membership bool `json:"membership,omitempty"`
}

// Result is the outcome of one scenario.
type Result struct {
	Scenario Scenario      `json:"scenario"`
	Verdict  Verdict       `json:"verdict"`
	Ops      int           `json:"ops"`
	Pending  int           `json:"pending"` // writes with unknown outcome
	Faults   map[Fault]int `json:"faults"`
	FaultLog []FaultEvent  `json:"fault_log"`
	Crashes  []string      `json:"crashes,omitempty"` // nodes whose safety assertion fired
	Artifact string        `json:"artifact,omitempty"`
	Err      string        `json:"error,omitempty"`
	Elapsed  time.Duration `json:"elapsed"`
	history  []Op
	info     *porcupine.LinearizationInfo // non-nil for a violation
	args     []string                     // Options.Args
}

// Backend starts a cluster for a scenario.
type Backend interface {
	Name() string
	// Start returns a cluster for sc. A backend that reuses one cluster
	// across scenarios (Docker) returns it with faults healed.
	Start(sc Scenario) (Cluster, error)
	// Release is called when the scenario is over.
	Release(c Cluster) error
	// Parallel is how many scenarios may run at once.
	Parallel() int
}

// Options configures a run of many scenarios.
type Options struct {
	Scenarios int
	Seed      uint64 // scenario i gets Seed+i
	Nodes     int    // 0: 3 or 5, chosen by the seed
	PreVote   string // "on", "off", or "" (chosen by the seed)
	Duration  time.Duration
	Clients   int
	Keys      int
	Faults    []Fault
	Bug       string
	// Membership: see Scenario.Membership.
	Membership bool
	OutDir     string // artifacts of failed scenarios
	// RunID makes this run's key names differ from every other run's, so a
	// cluster that keeps its data between runs (Docker) cannot serve values
	// an earlier run wrote. Run picks a random one if it is empty.
	RunID string
	// Args are the command-line flags that configured this run, without
	// -seed and -scenarios. A failure's README.txt repeats them, so that
	// its rerun command plans the scenario the same way.
	Args []string
	// CheckTimeout bounds Porcupine per history.
	CheckTimeout time.Duration
	// Pace scales client timeouts and nemesis timing (0 or 1: in-memory
	// speed). Docker runs use ~10: real processes restart in seconds.
	Pace float64
	// Progress, if set, gets a line per finished scenario.
	Progress io.Writer
}

// Plan derives scenario i's parameters from its seed.
func (o Options) Plan(i int) Scenario {
	seed := o.Seed + uint64(i)
	rnd := rand.New(rand.NewPCG(seed, 0x9e3779b97f4a7c15))
	nodes := o.Nodes
	if nodes == 0 {
		nodes = []int{3, 5}[rnd.IntN(2)]
	}
	preVote := rnd.IntN(2) == 0
	switch o.PreVote {
	case "on":
		preVote = true
	case "off":
		preVote = false
	}
	op := scale(500*time.Millisecond, o.Pace)
	attempt := op / 3
	if rnd.IntN(2) == 0 {
		attempt = op * 9 / 10
	}
	return Scenario{
		Seed: seed, Nodes: nodes, PreVote: preVote, Duration: o.Duration, Bug: o.Bug, Membership: o.Membership,
		Workload: Workload{
			Clients: o.Clients, Keys: o.Keys, Prefix: keyPrefix(o.RunID, seed),
			OpTimeout: op, AttemptTimeout: attempt,
		},
		Nemesis: Nemesis{
			Faults:   o.Faults,
			QuietMin: scale(20*time.Millisecond, o.Pace), QuietMax: scale(200*time.Millisecond, o.Pace),
			HoldMin: scale(100*time.Millisecond, o.Pace), HoldMax: scale(700*time.Millisecond, o.Pace),
		},
	}
}

// keyPrefix is unique per run and, within a run, per scenario.
func keyPrefix(runID string, seed uint64) string {
	if runID == "" {
		return fmt.Sprintf("s%d/", seed)
	}
	return fmt.Sprintf("%s-s%d/", runID, seed)
}

// rerunArgs is Args or, for a run that did not come from a command line,
// the flags that describe the options.
func (o Options) rerunArgs() []string {
	if o.Args != nil {
		return o.Args
	}
	var args []string
	add := func(name string, set bool, value any) {
		if set {
			args = append(args, fmt.Sprintf("-%s=%v", name, value))
		}
	}
	add("nodes", o.Nodes != 0, o.Nodes)
	add("prevote", o.PreVote != "", o.PreVote)
	add("duration", o.Duration != 0, o.Duration)
	add("clients", o.Clients != 0, o.Clients)
	add("keys", o.Keys != 0, o.Keys)
	add("check-timeout", o.CheckTimeout != 0, o.CheckTimeout)
	if len(o.Faults) != len(AllFaults) {
		names := make([]string, len(o.Faults))
		for i, f := range o.Faults {
			names[i] = string(f)
		}
		add("faults", true, strings.Join(names, ","))
	}
	add("bug", o.Bug != "", o.Bug)
	add("membership", o.Membership, o.Membership)
	return args
}

// RunScenario runs one scenario on b and checks its history.
func RunScenario(b Backend, sc Scenario, checkTimeout time.Duration) Result {
	start := time.Now()
	res := Result{Scenario: sc, Faults: map[Fault]int{}}
	c, err := b.Start(sc)
	if err != nil {
		res.Err = err.Error()
		return res
	}
	var reconf Reconfigurable
	if sc.Membership {
		var ok bool
		if reconf, ok = c.(Reconfigurable); !ok {
			res.Err = "this backend cannot change membership"
			_ = b.Release(c)
			return res
		}
	}
	h := NewHistory()
	ctx, cancel := context.WithTimeout(context.Background(), sc.Duration)
	var wg sync.WaitGroup
	var faults, changes []FaultEvent
	if reconf != nil {
		wg.Go(func() {
			changes = runMembership(ctx, reconf, rand.New(rand.NewPCG(sc.Seed, 2)), h)
		})
	}
	wg.Go(func() {
		faults = runNemesis(ctx, c, sc.Nemesis, rand.New(rand.NewPCG(sc.Seed, 1)), h)
	})
	werr := runWorkload(ctx, c, h, sc.Workload, sc.Seed)
	cancel()
	wg.Wait()
	res.Crashes = c.Crashes()
	// Leave the cluster healthy for whoever uses it next.
	_ = c.Heal()
	_ = c.Restore()
	for _, n := range c.Nodes() {
		_ = c.Resume(n)
		_ = c.SkewClock(n, 1)
		_ = c.Restart(n)
	}
	if err := b.Release(c); err != nil && res.Err == "" {
		res.Err = err.Error()
	}
	if werr != nil {
		res.Err = werr.Error()
	}

	faults = append(faults, changes...)
	slices.SortStableFunc(faults, func(a, b FaultEvent) int { return cmp.Compare(a.At, b.At) })
	res.FaultLog = faults
	for _, f := range faults {
		if f.Err == "" && f.Detail != "revert" {
			res.Faults[f.Fault]++
		}
	}
	res.history = h.Ops()
	res.Ops = len(res.history)
	for _, o := range res.history {
		if o.Pending {
			res.Pending++
		}
	}
	verdict, info := Check(res.history, checkTimeout)
	res.Verdict = verdict
	res.info = info
	res.Elapsed = time.Since(start)
	return res
}

// Summary aggregates many results.
type Summary struct {
	Backend    string
	Bug        string
	Scenarios  int
	Ops        int
	Pending    int
	Faults     map[Fault]int
	Violations []Result
	Unknown    int // Porcupine timed out
	Crashed    int // scenarios with at least one assertion crash
	Errors     int
	Elapsed    time.Duration
}

// Run executes o.Scenarios scenarios on b, Parallel() at a time, and
// writes artifacts for each violation under o.OutDir.
func Run(b Backend, o Options) Summary {
	start := time.Now()
	if o.RunID == "" {
		o.RunID = fmt.Sprintf("%08x", rand.Uint32())
	}
	sum := Summary{Backend: b.Name(), Bug: o.Bug, Faults: map[Fault]int{}}
	results := make([]Result, o.Scenarios)
	var next atomic.Int64
	var done atomic.Int64
	var mu sync.Mutex
	var wg sync.WaitGroup
	for range max(1, b.Parallel()) {
		wg.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= o.Scenarios {
					return
				}
				r := RunScenario(b, o.Plan(i), o.CheckTimeout)
				r.args = o.rerunArgs()
				if r.Verdict == NotLinearizable && o.OutDir != "" {
					dir, err := r.WriteArtifacts(o.OutDir)
					if err != nil {
						r.Err = err.Error()
					}
					r.Artifact = dir
				}
				r.history, r.info = nil, nil // keep memory flat over 1000s of scenarios
				results[i] = r
				n := done.Add(1)
				if o.Progress != nil {
					mu.Lock()
					_, _ = fmt.Fprintf(o.Progress, "[%d/%d] %s\n", n, o.Scenarios, r.line())
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	for _, r := range results {
		sum.Scenarios++
		sum.Ops += r.Ops
		sum.Pending += r.Pending
		for f, n := range r.Faults {
			sum.Faults[f] += n
		}
		switch {
		case r.Err != "" && r.Verdict != NotLinearizable:
			sum.Errors++
		case r.Verdict == NotLinearizable:
			sum.Violations = append(sum.Violations, r)
		case r.Verdict == CheckTimedOut:
			sum.Unknown++
		}
		if len(r.Crashes) > 0 {
			sum.Crashed++
		}
	}
	sum.Elapsed = time.Since(start)
	return sum
}

func (r Result) line() string {
	s := fmt.Sprintf("seed=%d nodes=%d prevote=%v ops=%d pending=%d faults=%d %s", r.Scenario.Seed, r.Scenario.Nodes,
		r.Scenario.PreVote, r.Ops, r.Pending, len(r.FaultLog), r.Verdict)
	if len(r.Crashes) > 0 {
		s += fmt.Sprintf(" assertion-crashes=%v", r.Crashes)
	}
	if r.Artifact != "" {
		s += " → " + r.Artifact
	}
	if r.Err != "" {
		s += " error: " + r.Err
	}
	return s
}

// WriteArtifacts saves what is needed to study a violation: the scenario
// (seed and parameters, to rerun it), the fault log, the full history, and
// Porcupine's HTML visualization.
func (r Result) WriteArtifacts(root string) (string, error) {
	name := fmt.Sprintf("seed-%d", r.Scenario.Seed)
	if r.Scenario.Bug != "" {
		name = r.Scenario.Bug + "-" + name
	}
	dir := filepath.Join(root, name)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", err
	}
	if err := WriteJSON(filepath.Join(dir, "scenario.json"), r); err != nil {
		return "", err
	}
	if err := WriteJSON(filepath.Join(dir, "history.json"), r.history); err != nil {
		return "", err
	}
	if r.info != nil {
		if err := Visualize(r.info, filepath.Join(dir, "linearizability.html")); err != nil {
			return "", err
		}
	}
	rerun := r.rerunCommand()
	readme := fmt.Sprintf("Linearizability violation\n\nseed %d, %d nodes, bug %q\n%d ops (%d pending), %d faults\n\n"+
		"Open linearizability.html in a browser: Porcupine shows the longest prefix of the\n"+
		"history that linearizes and the operations no order can explain.\n\n"+
		"Rerun this seed:\n  %s\n\n"+
		"Seeds fix the planned random choices; faults that depend on runtime state\n"+
		"(e.g. who is leader) and goroutine/network timing are not deterministic, so\n"+
		"reruns may differ.\n",
		r.Scenario.Seed, r.Scenario.Nodes, r.Scenario.Bug, r.Ops, r.Pending, len(r.FaultLog), rerun)
	return dir, os.WriteFile(filepath.Join(dir, "README.txt"), []byte(readme), 0o600)
}

// rerunCommand is the command that runs this scenario's seed again with
// the flags of the original run.
func (r Result) rerunCommand() string {
	cmd := []string{"go", "run"}
	if slices.Contains(raft.Bugs, raft.Bug(r.Scenario.Bug)) {
		cmd = append(cmd, "-tags", "raftbugs")
	}
	cmd = append(cmd, "./cmd/chaos")
	for _, a := range r.args {
		if strings.ContainsAny(a, " \t") {
			a = `"` + a + `"`
		}
		cmd = append(cmd, a)
	}
	cmd = append(cmd, "-seed", strconv.FormatUint(r.Scenario.Seed, 10), "-scenarios", "1")
	return strings.Join(cmd, " ")
}

// Print writes the summary table.
func (s Summary) Print(w io.Writer) {
	bug := s.Bug
	if bug == "" {
		bug = "none"
	}
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	total := 0
	for _, n := range s.Faults {
		total += n
	}
	_, _ = fmt.Fprintf(tw, "backend\t%s\n", s.Backend)
	_, _ = fmt.Fprintf(tw, "injected bug\t%s\n", bug)
	_, _ = fmt.Fprintf(tw, "scenarios\t%d\n", s.Scenarios)
	_, _ = fmt.Fprintf(tw, "operations\t%d (%d with unknown outcome)\n", s.Ops, s.Pending)
	_, _ = fmt.Fprintf(tw, "faults injected\t%d\n", total)
	for _, f := range append(slices.Clone(AllFaults), FaultMember) {
		if n := s.Faults[f]; n > 0 {
			_, _ = fmt.Fprintf(tw, "  %s\t%d\n", f, n)
		}
	}
	_, _ = fmt.Fprintf(tw, "linearizability violations\t%d\n", len(s.Violations))
	if s.Crashed > 0 {
		_, _ = fmt.Fprintf(tw, "scenarios with assertion crashes\t%d\n", s.Crashed)
	}
	if s.Unknown > 0 {
		_, _ = fmt.Fprintf(tw, "checker timed out\t%d\n", s.Unknown)
	}
	if s.Errors > 0 {
		_, _ = fmt.Fprintf(tw, "harness errors\t%d\n", s.Errors)
	}
	_, _ = fmt.Fprintf(tw, "wall time\t%v\n", s.Elapsed.Round(time.Second))
	_ = tw.Flush()
	if len(s.Violations) > 0 {
		_, _ = fmt.Fprintln(w, "\nviolations:")
		vs := slices.Clone(s.Violations)
		slices.SortFunc(vs, func(a, b Result) int { return cmp.Compare(a.Scenario.Seed, b.Scenario.Seed) })
		for _, v := range vs {
			_, _ = fmt.Fprintln(w, "  "+v.line())
		}
	}
}

// WithArgs returns r with the flags its README.txt should repeat
// (Options.Args), for artifacts written outside Run.
func (r Result) WithArgs(args []string) Result {
	r.args = args
	return r
}
