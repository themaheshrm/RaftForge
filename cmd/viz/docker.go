package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/themaheshrm/RaftForge/chaos"
)

// docker drives a running compose cluster through chaos.Docker. The
// compose file fixes the set of containers, so it cannot be resized.
type docker struct {
	*chaos.Docker

	mu   sync.Mutex
	seen map[string]heartbeatCount
}

type heartbeatCount struct {
	n    float64
	when time.Time // when n last grew
}

func newDocker(composeFile string) (*docker, error) {
	d, err := chaos.NewDocker(chaos.DockerOptions{ComposeFile: composeFile})
	if err != nil {
		return nil, err
	}
	return &docker{Docker: d, seen: map[string]heartbeatCount{}}, nil
}

// Heartbeats reads each node's /metrics: a heartbeat arrived when the
// handled-heartbeat counter grew, so the age is only as fine as the polls.
func (d *docker) Heartbeats(ctx context.Context) map[string]time.Duration {
	out := map[string]time.Duration{}
	var wg sync.WaitGroup
	for _, id := range d.Nodes() {
		k, err := strconv.Atoi(strings.TrimPrefix(id, "n"))
		if err != nil {
			continue
		}
		wg.Go(func() {
			n, err := handledHeartbeats(ctx, fmt.Sprintf("http://127.0.0.1:%d/metrics", 9000+k))
			if err != nil {
				return
			}
			d.mu.Lock()
			defer d.mu.Unlock()
			prev, ok := d.seen[id]
			if !ok || n != prev.n {
				d.seen[id] = heartbeatCount{n: n, when: time.Now()}
			}
			if s := d.seen[id]; ok && n > 0 {
				out[id] = time.Since(s.when)
			}
		})
	}
	wg.Wait()
	return out
}

func handledHeartbeats(ctx context.Context, url string) (float64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	return sumHeartbeats(resp.Body)
}

func sumHeartbeats(r io.Reader) (float64, error) {
	var total float64
	s := bufio.NewScanner(r)
	for s.Scan() {
		line := s.Text()
		if !strings.HasPrefix(line, "raft_rpc_handle_duration_seconds_count{") || !strings.Contains(line, `method="Heartbeat"`) {
			continue
		}
		if i := strings.LastIndexByte(line, ' '); i >= 0 {
			v, err := strconv.ParseFloat(line[i+1:], 64)
			if err != nil {
				return 0, err
			}
			total += v
		}
	}
	return total, s.Err()
}

func (d *docker) IndexOf(uint64, string, string) (uint64, bool) { return 0, false }

func (d *docker) CanResize() bool { return false }

func (d *docker) Add() (string, string, error) {
	return "", "", errors.New("the compose cluster has a fixed set of containers")
}

func (d *docker) Forget(string) error {
	return errors.New("the compose cluster has a fixed set of containers")
}

// Reset heals and restarts everything; the volumes keep their data.
func (d *docker) Reset() error {
	errs := []error{d.Heal()}
	for _, id := range d.Nodes() {
		errs = append(errs, d.Restart(id))
	}
	return errors.Join(errs...)
}

// Close leaves the cluster healed and running; make demo-docker stops it.
func (d *docker) Close() error { return d.Docker.Close() }
