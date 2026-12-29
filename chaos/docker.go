package chaos

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/themaheshrm/RaftForge/proto/adminpb"
)

// DockerOptions locates a running compose cluster (deploy/*.yml).
type DockerOptions struct {
	ComposeFile string // e.g. deploy/docker-compose.yml
	// Host is where the published ports are reachable (default 127.0.0.1).
	// Node nK must publish gRPC on GRPCBase+K and HTTP on HTTPBase+K.
	Host               string
	GRPCBase, HTTPBase int
	// NetImage provides iptables and tc; it runs as a sidecar in each
	// node's network namespace, so the raftkv image needs neither.
	NetImage string
}

// Docker drives a compose cluster:
//
//	Kill / Restart   docker kill (SIGKILL) / docker start
//	Pause / Resume   docker kill -s SIGSTOP / SIGCONT
//	Block / Heal     iptables DROP between node IPs, in each node's netns
//	Degrade          tc qdisc netem delay/jitter/loss on eth0
//	SkewClock        POST /debug/clock (nodes must run with --debug-clock)
//
// Clients connect from the host through published ports. That traffic is
// not blocked by partitions (only node-to-node addresses are), but it
// does suffer netem latency and loss.
type Docker struct {
	o   DockerOptions
	ids []string
	cid map[string]string
	idx map[string]int
}

var _ Cluster = (*Docker)(nil)

var nodeService = regexp.MustCompile(`^n(\d+)$`)

// NewDocker finds the nodes of a running compose cluster.
func NewDocker(o DockerOptions) (*Docker, error) {
	if o.Host == "" {
		o.Host = "127.0.0.1"
	}
	if o.GRPCBase == 0 {
		o.GRPCBase, o.HTTPBase = 7000, 9000
	}
	if o.NetImage == "" {
		o.NetImage = "nicolaka/netshoot"
	}
	d := &Docker{o: o, cid: map[string]string{}, idx: map[string]int{}}
	out, err := d.compose("config", "--services")
	if err != nil {
		return nil, err
	}
	for svc := range strings.FieldsSeq(out) {
		m := nodeService.FindStringSubmatch(svc)
		if m == nil {
			continue
		}
		k, _ := strconv.Atoi(m[1])
		id, err := d.compose("ps", "-a", "-q", svc)
		if err != nil {
			return nil, err
		}
		if id = strings.TrimSpace(id); id == "" {
			return nil, fmt.Errorf("chaos: service %s has no container; run docker compose -f %s up -d first", svc, o.ComposeFile)
		}
		d.ids = append(d.ids, svc)
		d.cid[svc], d.idx[svc] = id, k
	}
	if len(d.ids) == 0 {
		return nil, fmt.Errorf("chaos: no nK services in %s", o.ComposeFile)
	}
	slices.SortFunc(d.ids, func(a, b string) int { return d.idx[a] - d.idx[b] })
	if _, err := run("docker", "image", "inspect", o.NetImage); err != nil {
		if _, err := run("docker", "pull", o.NetImage); err != nil {
			return nil, fmt.Errorf("chaos: need %s for iptables/tc: %w", o.NetImage, err)
		}
	}
	return d, nil
}

func (d *Docker) compose(args ...string) (string, error) {
	return run("docker", append([]string{"compose", "-f", d.o.ComposeFile}, args...)...)
}

func run(name string, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var out bytes.Buffer
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = &out, &out
	if err := cmd.Run(); err != nil {
		return out.String(), fmt.Errorf("%s %s: %w: %s", name, strings.Join(args, " "), err, strings.TrimSpace(out.String()))
	}
	return out.String(), nil
}

// Nodes implements Cluster.
func (d *Docker) Nodes() []string { return slices.Clone(d.ids) }

// Endpoints implements Cluster.
func (d *Docker) Endpoints() map[string]string {
	out := map[string]string{}
	for _, id := range d.ids {
		out[id] = fmt.Sprintf("%s:%d", d.o.Host, d.o.GRPCBase+d.idx[id])
	}
	return out
}

// DialOptions implements Cluster.
func (d *Docker) DialOptions() []grpc.DialOption {
	return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
}

// Leader implements Cluster.
func (d *Docker) Leader(ctx context.Context) (string, bool) {
	best, term := "", uint64(0)
	for id, addr := range d.Endpoints() {
		cc, err := grpc.NewClient(addr, d.DialOptions()...)
		if err != nil {
			continue
		}
		sctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		st, err := adminpb.NewAdminClient(cc).Status(sctx, &adminpb.StatusRequest{})
		cancel()
		_ = cc.Close()
		if err == nil && st.GetRole() == adminpb.Role_ROLE_LEADER && st.GetTerm() >= term {
			best, term = id, st.GetTerm()
		}
	}
	return best, best != ""
}

// Status implements Cluster.
func (d *Docker) Status(ctx context.Context, id string) (NodeStatus, bool) {
	cc, err := grpc.NewClient(d.Endpoints()[id], d.DialOptions()...)
	if err != nil {
		return NodeStatus{}, false
	}
	defer func() { _ = cc.Close() }()
	sctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	st, err := adminpb.NewAdminClient(cc).Status(sctx, &adminpb.StatusRequest{})
	if err != nil {
		return NodeStatus{}, false
	}
	role := strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(st.GetRole().String(), "ROLE_"), "_", ""))
	return NodeStatus{
		Role: role, Term: st.GetTerm(), VotedFor: st.GetVotedFor(), Leader: st.GetLeaderId(),
		Commit: st.GetCommitIndex(), Last: st.GetLastIndex(),
	}, true
}

// Kill implements Cluster.
func (d *Docker) Kill(id string) error {
	_, err := run("docker", "kill", d.cid[id])
	if err != nil && !d.running(id) {
		return nil // already down
	}
	return err
}

// Restart implements Cluster.
func (d *Docker) Restart(id string) error {
	if d.running(id) {
		return nil
	}
	_, err := run("docker", "start", d.cid[id])
	return err
}

// Pause implements Cluster.
func (d *Docker) Pause(id string) error {
	_, err := run("docker", "kill", "--signal", "SIGSTOP", d.cid[id])
	return err
}

// Resume implements Cluster.
func (d *Docker) Resume(id string) error {
	if !d.running(id) {
		return nil
	}
	_, err := run("docker", "kill", "--signal", "SIGCONT", d.cid[id])
	return err
}

func (d *Docker) running(id string) bool {
	out, err := run("docker", "inspect", "-f", "{{.State.Running}}", d.cid[id])
	return err == nil && strings.TrimSpace(out) == "true"
}

func (d *Docker) ip(id string) (string, error) {
	out, err := run("docker", "inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}} {{end}}", d.cid[id])
	if err != nil {
		return "", err
	}
	f := strings.Fields(out)
	if len(f) == 0 {
		return "", fmt.Errorf("chaos: %s has no IP (down?)", id)
	}
	return f[0], nil
}

// inNetns runs a shell script in id's network namespace with NET_ADMIN.
func (d *Docker) inNetns(id, script string) error {
	_, err := run("docker", "run", "--rm", "--net", "container:"+d.cid[id], "--cap-add", "NET_ADMIN",
		d.o.NetImage, "sh", "-ec", script)
	return err
}

// eachRunning runs f for every running node in parallel.
func (d *Docker) eachRunning(f func(id string) error) error {
	var mu sync.Mutex
	var errs []error
	var wg sync.WaitGroup
	for _, id := range d.ids {
		if !d.running(id) {
			continue
		}
		wg.Go(func() {
			if err := f(id); err != nil {
				mu.Lock()
				errs = append(errs, fmt.Errorf("%s: %w", id, err))
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// Block implements Cluster. Rules go on both ends of each link, so a link
// stays cut even if one end is down when the rule is added.
func (d *Docker) Block(links [][2]string) error {
	ips := map[string]string{}
	for _, id := range d.ids {
		if ip, err := d.ip(id); err == nil {
			ips[id] = ip
		}
	}
	rules := map[string][]string{}
	for _, l := range links {
		for _, p := range [][2]string{{l[0], l[1]}, {l[1], l[0]}} {
			if ip := ips[p[1]]; ip != "" {
				rules[p[0]] = append(rules[p[0]],
					"iptables -A INPUT -s "+ip+" -j DROP", "iptables -A OUTPUT -d "+ip+" -j DROP")
			}
		}
	}
	return d.eachRunning(func(id string) error {
		if len(rules[id]) == 0 {
			return nil
		}
		return d.inNetns(id, strings.Join(rules[id], "\n"))
	})
}

// Heal implements Cluster.
func (d *Docker) Heal() error {
	return d.eachRunning(func(id string) error { return d.inNetns(id, "iptables -F INPUT\niptables -F OUTPUT") })
}

// Degrade implements Cluster.
func (d *Docker) Degrade(delay, jitter time.Duration, loss float64) error {
	args := "netem"
	if delay > 0 {
		args += fmt.Sprintf(" delay %dms %dms", delay.Milliseconds(), jitter.Milliseconds())
	}
	if loss > 0 {
		args += fmt.Sprintf(" loss %.1f%%", 100*loss)
	}
	return d.eachRunning(func(id string) error { return d.inNetns(id, "tc qdisc replace dev eth0 root "+args) })
}

// Restore implements Cluster.
func (d *Docker) Restore() error {
	return d.eachRunning(func(id string) error { return d.inNetns(id, "tc qdisc del dev eth0 root 2>/dev/null || true") })
}

// SkewClock implements Cluster.
func (d *Docker) SkewClock(id string, rate float64) error {
	if !d.running(id) {
		return nil
	}
	u := fmt.Sprintf("http://%s:%d/debug/clock", d.o.Host, d.o.HTTPBase+d.idx[id])
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u,
		strings.NewReader(url.Values{"rate": {strconv.FormatFloat(rate, 'f', 3, 64)}}.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("chaos: %s: %s (start the cluster with RAFTKV_DEBUG_CLOCK=true)", u, resp.Status)
	}
	return nil
}

// Crashes implements Cluster: Docker's restart policy restarts a node
// that dies on its own, and the harness cannot tell why it died.
func (d *Docker) Crashes() []string { return nil }

// Close heals every fault.
func (d *Docker) Close() error {
	var errs []error
	for _, id := range d.ids {
		errs = append(errs, d.Resume(id), d.Restart(id))
	}
	errs = append(errs, d.Heal(), d.Restore())
	for _, id := range d.ids {
		errs = append(errs, d.SkewClock(id, 1))
	}
	return errors.Join(errs...)
}

// DockerBackend runs every scenario on one compose cluster, one at a
// time; scenarios use distinct key prefixes, so their histories are
// independent.
type DockerBackend struct{ C *Docker }

// Name implements Backend.
func (b DockerBackend) Name() string { return "docker (" + b.C.o.ComposeFile + ")" }

// Start implements Backend.
func (b DockerBackend) Start(sc Scenario) (Cluster, error) {
	if sc.Nodes != len(b.C.ids) {
		return nil, fmt.Errorf("chaos: scenario wants %d nodes, the compose cluster has %d", sc.Nodes, len(b.C.ids))
	}
	// The compose cluster keeps its data between scenarios and runs.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := checkClean(ctx, b.C, sc.Workload.keyNames()); err != nil {
		return nil, err
	}
	return b.C, nil
}

// Release implements Backend.
func (DockerBackend) Release(Cluster) error { return nil }

// Parallel implements Backend.
func (DockerBackend) Parallel() int { return 1 }
