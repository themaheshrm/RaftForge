package chaos

import (
	"context"
	"fmt"
	"time"

	"google.golang.org/grpc"

	"github.com/themaheshrm/RaftForge/proto/kvpb"
)

// checkClean reads every key a scenario is about to use and fails if one
// already exists. The checker's model starts with every key absent, so a
// value left over from earlier would be reported as a violation that never
// happened. It also fails if a key cannot be read before ctx is done.
func checkClean(ctx context.Context, c Cluster, keys []string) error {
	eps := c.Endpoints()
	ids := c.Nodes()
	stubs := map[string]kvpb.KVClient{}
	for _, id := range ids {
		cc, err := grpc.NewClient(eps[id], c.DialOptions()...)
		if err != nil {
			return err
		}
		defer func() { _ = cc.Close() }()
		stubs[id] = kvpb.NewKVClient(cc)
	}
	node, next := ids[0], 0
	for _, key := range keys {
		for {
			if err := ctx.Err(); err != nil {
				return fmt.Errorf("chaos: cannot tell whether key %q exists: %w", key, err)
			}
			actx, cancel := context.WithTimeout(ctx, time.Second)
			r, err := stubs[node].Get(actx, &kvpb.GetRequest{Key: key})
			cancel()
			if err == nil && r.GetHeader().GetStatus() == kvpb.Status_STATUS_OK {
				if r.GetFound() {
					return fmt.Errorf("chaos: dirty state: key %q already exists (value %q)", key, r.GetValue())
				}
				break
			}
			if hint := r.GetHeader().GetLeaderHint(); err == nil && hint != node && stubs[hint] != nil {
				node = hint
				continue
			}
			next++
			node = ids[next%len(ids)]
			sleep(ctx, 10*time.Millisecond)
		}
	}
	return nil
}
