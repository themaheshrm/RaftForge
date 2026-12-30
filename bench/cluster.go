package bench

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Cluster is a set of local raftkv processes.
type Cluster struct {
	Servers map[string]string // node ID -> gRPC address
	HTTP    map[string]string // node ID -> HTTP address (metrics, pprof)
	procs   []*exec.Cmd
	logs    []*os.File
	dir     string
}

// StartCluster runs n raftkv processes (binary) on localhost with fresh
// data directories under a temporary directory in dataRoot ("" for the
// system's), passing extra flags to each, and waits for a leader.
func StartCluster(ctx context.Context, binary, dataRoot string, n int, extra []string) (c *Cluster, err error) {
	dir, err := os.MkdirTemp(dataRoot, "raftkv-bench-")
	if err != nil {
		return nil, err
	}
	c = &Cluster{Servers: map[string]string{}, HTTP: map[string]string{}, dir: dir}
	defer func() {
		if err != nil {
			err = errors.Join(err, c.Stop())
			c = nil
		}
	}()
	var peers []string
	for i := range n {
		id := fmt.Sprintf("n%d", i+1)
		if c.Servers[id], err = freeAddr(); err != nil {
			return c, err
		}
		if c.HTTP[id], err = freeAddr(); err != nil {
			return c, err
		}
		peers = append(peers, id+"="+c.Servers[id])
	}
	for i := range n {
		id := fmt.Sprintf("n%d", i+1)
		log, err := os.Create(filepath.Join(dir, id+".log"))
		if err != nil {
			return c, err
		}
		c.logs = append(c.logs, log)
		args := append([]string{
			"--id", id, "--peers", strings.Join(peers, ","), "--listen", c.Servers[id],
			"--http", c.HTTP[id], "--data-dir", filepath.Join(dir, id), "--log-level", "warn",
		}, extra...)
		cmd := exec.Command(binary, args...)
		cmd.Stdout, cmd.Stderr = log, log
		if err := cmd.Start(); err != nil {
			return c, err
		}
		c.procs = append(c.procs, cmd)
	}
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		if _, err := c.Leader(ctx); err == nil {
			return c, nil
		} else if time.Now().After(deadline) || ctx.Err() != nil {
			return c, fmt.Errorf("bench: no leader: %w", err)
		}
	}
}

// Leader returns the leader's ID and the term, e.g. "n2, term 3".
func (c *Cluster) Leader(ctx context.Context) (string, error) {
	var last error
	for _, addr := range c.HTTP {
		body, err := httpGet(ctx, "http://"+addr+"/readyz")
		if rest, ok := strings.CutPrefix(string(body), "ok: leader "); ok {
			return strings.TrimSpace(rest), nil
		}
		last = errors.Join(err, fmt.Errorf("readyz: %q", body))
	}
	return "", last
}

// Profile writes the leader's CPU profile over the next d to path.
func (c *Cluster) Profile(ctx context.Context, d time.Duration, path string) error {
	leader, err := c.Leader(ctx)
	if err != nil {
		return err
	}
	id, _, _ := strings.Cut(leader, ",")
	body, err := httpGet(ctx, fmt.Sprintf("http://%s/debug/pprof/profile?seconds=%d", c.HTTP[id], int(d.Seconds())))
	if err != nil {
		return err
	}
	return os.WriteFile(path, body, 0o644)
}

func httpGet(ctx context.Context, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err == nil && resp.StatusCode != http.StatusOK {
		err = fmt.Errorf("%s: %s", url, resp.Status)
	}
	return body, err
}

// Stop kills the processes this Cluster started and removes their data.
func (c *Cluster) Stop() error {
	for _, p := range c.procs {
		_ = p.Process.Kill()
		_ = p.Wait()
	}
	for _, f := range c.logs {
		_ = f.Close()
	}
	return os.RemoveAll(c.dir)
}

func freeAddr() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String(), nil
}
