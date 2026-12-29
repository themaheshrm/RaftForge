package chaos

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/themaheshrm/RaftForge/client"
)

func TestCheckCleanRejectsExistingKeys(t *testing.T) {
	t.Parallel()
	c, err := NewInMem(InMemOptions{Nodes: 3, Seed: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	keys := Workload{Keys: 3, Prefix: "run-s1/"}.keyNames()
	if err := checkClean(ctx, c, keys); err != nil {
		t.Fatalf("fresh cluster: %v", err)
	}
	kv, err := client.New(ctx, client.Config{Servers: c.Endpoints(), DialOptions: c.DialOptions()})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = kv.Close() }()
	if err := kv.Put(ctx, keys[2], []byte("left over")); err != nil {
		t.Fatal(err)
	}
	if err := checkClean(ctx, c, keys); err == nil || !strings.Contains(err.Error(), "dirty state") {
		t.Fatalf("want a dirty state error, got %v", err)
	}
}

func TestKeyPrefixDiffersByRunAndSeed(t *testing.T) {
	t.Parallel()
	a, b := Options{RunID: "a", Keys: 1}, Options{RunID: "b", Keys: 1}
	got := map[string]bool{}
	for _, p := range []string{
		a.Plan(0).Workload.Prefix, a.Plan(1).Workload.Prefix, b.Plan(0).Workload.Prefix,
	} {
		got[p] = true
	}
	if len(got) != 3 {
		t.Fatalf("prefixes collide: %v", got)
	}
}
