package main

import (
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/themaheshrm/RaftForge/chaos"
)

// splitCommand splits on spaces, keeping "quoted parts" together.
func splitCommand(s string) []string {
	var out []string
	for i, part := range strings.Split(s, `"`) {
		if i%2 == 1 {
			out = append(out, part)
		} else {
			out = append(out, strings.Fields(part)...)
		}
	}
	return out
}

// planned is what a config makes of scenario i. The key prefix differs
// between runs on purpose, so it is left out.
func planned(c config, i int) (chaos.Scenario, chaos.Options) {
	o := forBackend(c.options, c.backend, 3)
	sc := o.Plan(i)
	sc.Workload.Prefix = ""
	return sc, o
}

// The command saved for a failed scenario must configure the rerun
// exactly as the original run was.
func TestRerunCommandRoundTrips(t *testing.T) {
	t.Parallel()
	for name, args := range map[string][]string{
		"defaults": {"-scenarios", "50"},
		"docker":   {"-backend", "docker", "-compose", "deploy/docker-compose.5.yml", "-scenarios", "50"},
		"every flag": {
			"-backend=docker", "-compose", "my dir/compose.yml", "-scenarios", "50", "-seed", "40",
			"-nodes", "3", "-prevote", "off", "-duration", "7s", "-clients", "3", "-keys", "2",
			"-faults", "kill,pause", "-check-timeout", "9s", "-parallel", "2", "-q",
		},
		"in-memory bug": {"-bug", "follower-reads", "-faults", "partition", "-scenarios", "50"},
		"raft bug":      {"-bug", "forget-vote", "-nodes", "3", "-scenarios", "50"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			orig, err := parseFlags(args, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			const i = 17
			want, wantOpts := planned(orig, i)

			// Write the artifacts of a failure of that scenario.
			r := chaos.Result{Scenario: want}
			dir, err := r.WithArgs(orig.options.Args).WriteArtifacts(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			readme, err := os.ReadFile(filepath.Join(dir, "README.txt"))
			if err != nil {
				t.Fatal(err)
			}
			_, after, ok := strings.Cut(string(readme), "Rerun this seed:\n  ")
			if !ok {
				t.Fatalf("no rerun command in:\n%s", readme)
			}
			line, _, _ := strings.Cut(after, "\n")
			_, flags, ok := strings.Cut(line, "./cmd/chaos ")
			if !ok {
				t.Fatalf("unexpected command %q", line)
			}
			if tagged := strings.Contains(line, "-tags raftbugs"); tagged != (orig.options.Bug == "forget-vote") {
				t.Errorf("build tag wrong in %q", line)
			}

			again, err := parseFlags(splitCommand(flags), io.Discard)
			if err != nil {
				t.Fatalf("%q: %v", line, err)
			}
			got, gotOpts := planned(again, 0)
			if again.options.Scenarios != 1 {
				t.Errorf("rerun runs %d scenarios", again.options.Scenarios)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%q\nplans  %+v\nwanted %+v", line, got, want)
			}
			if again.backend != orig.backend || again.compose != orig.compose ||
				gotOpts.CheckTimeout != wantOpts.CheckTimeout || gotOpts.Pace != wantOpts.Pace {
				t.Errorf("%q: backend %s compose %s timeout %v", line, again.backend, again.compose, gotOpts.CheckTimeout)
			}
		})
	}
}
