package chaos

import (
	"testing"
	"time"
)

// Servers are added and removed under load while the nemesis injects every
// fault; every history must be linearizable.
//
// Not parallel: it keeps several clusters busy, and beside it the package's
// one-second scenarios get too little CPU on a loaded machine to do anything.
func TestMembershipUnderChaosIsLinearizable(t *testing.T) {
	scenarios := 16
	if testing.Short() {
		scenarios = 4
	}
	b := InMemBackend{Workers: 2}
	sum := Run(b, Options{
		Scenarios: scenarios, Seed: 1, Duration: 2 * time.Second, Clients: 6, Keys: 3,
		Faults: AllFaults, Membership: true, CheckTimeout: time.Minute, OutDir: t.TempDir(),
	})
	if len(sum.Violations) > 0 || sum.Errors > 0 || sum.Unknown > 0 || sum.Crashed > 0 {
		t.Fatalf("violations %d, errors %d, unknown %d, crashed %d",
			len(sum.Violations), sum.Errors, sum.Unknown, sum.Crashed)
	}
	if sum.Faults[FaultMember] < scenarios {
		t.Fatalf("only %d membership changes committed in %d scenarios", sum.Faults[FaultMember], scenarios)
	}
	t.Logf("%d ops, %d membership changes", sum.Ops, sum.Faults[FaultMember])
}
