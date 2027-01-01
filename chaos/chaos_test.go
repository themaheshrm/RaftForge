package chaos

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func ms(n int64) int64 { return n * int64(time.Millisecond) }

func TestModelAcceptsLinearizableHistories(t *testing.T) {
	t.Parallel()
	ok := [][]Op{
		// Sequential put then get.
		{
			{Kind: OpPut, Key: "a", Value: "1", Call: ms(0), Return: ms(1)},
			{Kind: OpGet, Key: "a", Found: true, Result: "1", Call: ms(2), Return: ms(3)},
		},
		// A get concurrent with a put may see either state.
		{
			{Kind: OpPut, Key: "a", Value: "1", Call: ms(0), Return: ms(10)},
			{Kind: OpGet, Key: "a", Found: false, Call: ms(1), Return: ms(2)},
			{Kind: OpGet, Key: "a", Found: true, Result: "1", Call: ms(3), Return: ms(4)},
		},
		// CAS success, failure reporting the current value.
		{
			{Kind: OpPut, Key: "a", Value: "1", Call: ms(0), Return: ms(1)},
			{Kind: OpCAS, Key: "a", Expected: "1", Value: "2", OK: true, Call: ms(2), Return: ms(3)},
			{Kind: OpCAS, Key: "a", Expected: "1", Value: "3", OK: false, Found: true, Result: "2", Call: ms(4), Return: ms(5)},
		},
		// A pending write may take effect late...
		{
			{Kind: OpPut, Key: "a", Value: "1", Pending: true, Call: ms(0)},
			{Kind: OpGet, Key: "a", Found: false, Call: ms(10), Return: ms(11)},
			{Kind: OpGet, Key: "a", Found: true, Result: "1", Call: ms(20), Return: ms(21)},
		},
		// ...or never.
		{
			{Kind: OpPut, Key: "a", Value: "1", Pending: true, Call: ms(0)},
			{Kind: OpGet, Key: "a", Found: false, Call: ms(10), Return: ms(11)},
		},
		// Keys are independent.
		{
			{Kind: OpPut, Key: "a", Value: "1", Call: ms(0), Return: ms(1)},
			{Kind: OpGet, Key: "b", Found: false, Call: ms(2), Return: ms(3)},
		},
	}
	for i, h := range ok {
		if v, _ := Check(h, 10*time.Second); v != Linearizable {
			t.Errorf("history %d: %s, want ok", i, v)
		}
	}
}

func TestModelRejectsViolations(t *testing.T) {
	t.Parallel()
	bad := map[string][]Op{
		"stale read after acknowledged put": {
			{Kind: OpPut, Key: "a", Value: "1", Call: ms(0), Return: ms(1)},
			{Kind: OpPut, Key: "a", Value: "2", Call: ms(2), Return: ms(3)},
			{Kind: OpGet, Key: "a", Found: true, Result: "1", Call: ms(4), Return: ms(5)},
		},
		"acknowledged put lost": {
			{Kind: OpPut, Key: "a", Value: "1", Call: ms(0), Return: ms(1)},
			{Kind: OpGet, Key: "a", Found: false, Call: ms(2), Return: ms(3)},
		},
		"two CAS from the same value both succeed": {
			{Kind: OpPut, Key: "a", Value: "1", Call: ms(0), Return: ms(1)},
			{Kind: OpCAS, Key: "a", Expected: "1", Value: "2", OK: true, Call: ms(2), Return: ms(3)},
			{Kind: OpCAS, Key: "a", Expected: "1", Value: "3", OK: true, Call: ms(4), Return: ms(5)},
		},
		"value read that was never written": {
			{Kind: OpGet, Key: "a", Found: true, Result: "ghost", Call: ms(0), Return: ms(1)},
		},
		"read goes back in time": {
			{Kind: OpPut, Key: "a", Value: "1", Call: ms(0), Return: ms(1)},
			{Kind: OpPut, Key: "a", Value: "2", Pending: true, Call: ms(2)},
			{Kind: OpGet, Key: "a", Found: true, Result: "2", Call: ms(3), Return: ms(4)},
			{Kind: OpGet, Key: "a", Found: true, Result: "1", Call: ms(5), Return: ms(6)},
		},
	}
	for name, h := range bad {
		v, info := Check(h, 10*time.Second)
		if v != NotLinearizable || info == nil {
			t.Errorf("%s: %s, want a violation", name, v)
		}
	}
}

func TestParseFaults(t *testing.T) {
	t.Parallel()
	if fs, err := ParseFaults("all"); err != nil || len(fs) != len(AllFaults) {
		t.Fatalf("all: %v, %v", fs, err)
	}
	if fs, err := ParseFaults("kill, pause"); err != nil || len(fs) != 2 || fs[1] != FaultPause {
		t.Fatalf("kill, pause: %v, %v", fs, err)
	}
	if _, err := ParseFaults("kill,meteor"); err == nil {
		t.Fatal("unknown fault accepted")
	}
}

func testOptions(n int) Options {
	return Options{
		Scenarios: n, Seed: 7, Duration: time.Second, Clients: 4, Keys: 3,
		Faults: AllFaults, CheckTimeout: time.Minute,
	}
}

// The whole harness on correct code: faults are injected, operations
// recorded, and the history checks out.
func TestScenarioOnCorrectCodeIsLinearizable(t *testing.T) {
	t.Parallel()
	b, err := NewInMemBackend(2, "")
	if err != nil {
		t.Fatal(err)
	}
	opts := testOptions(2)
	if raceEnabled {
		// A shared CI runner under -race can fall short of the floor below
		// in one second.
		opts.Duration = 3 * time.Second
	}
	sum := Run(b, opts)
	if len(sum.Violations) != 0 || sum.Errors != 0 {
		t.Fatalf("violations %d, errors %d: %+v", len(sum.Violations), sum.Errors, sum.Violations)
	}
	faults := 0
	for _, n := range sum.Faults {
		faults += n
	}
	if sum.Ops < 100 || faults == 0 {
		t.Fatalf("too little happened: %d ops, %d faults", sum.Ops, faults)
	}
}

// The checker is not vacuous: reads served by followers are caught, and
// the failed scenario leaves its artifacts behind.
func TestFollowerReadsAreCaught(t *testing.T) {
	t.Parallel()
	b, err := NewInMemBackend(2, BugFollowerReads)
	if err != nil {
		t.Fatal(err)
	}
	o := testOptions(2)
	o.Bug, o.OutDir = BugFollowerReads, t.TempDir()
	sum := Run(b, o)
	if len(sum.Violations) == 0 {
		t.Fatalf("follower reads not caught in %d scenarios", sum.Scenarios)
	}
	dir := sum.Violations[0].Artifact
	for _, f := range []string{"scenario.json", "history.json", "linearizability.html", "README.txt"} {
		if st, err := os.Stat(filepath.Join(dir, f)); err != nil || st.Size() == 0 {
			t.Errorf("artifact %s: %v", f, err)
		}
	}
	readme, _ := os.ReadFile(filepath.Join(dir, "README.txt"))
	if !strings.Contains(string(readme), "-bug=follower-reads") {
		t.Errorf("README lacks the rerun command:\n%s", readme)
	}
	var sb strings.Builder
	sum.Print(&sb)
	if !strings.Contains(sb.String(), "linearizability violations") {
		t.Errorf("summary:\n%s", sb.String())
	}
}

func TestRaftBugsNeedTheBuildTag(t *testing.T) {
	t.Parallel()
	if _, err := NewInMemBackend(1, BugForgetVote); err == nil && !raftBugsBuild {
		t.Fatal("forget-vote accepted in a build without -tags raftbugs")
	}
	if _, err := NewInMemBackend(1, "nope"); err == nil {
		t.Fatal("unknown bug accepted")
	}
}
