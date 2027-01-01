package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"
)

// maxNodes bounds how far "add node" can grow the local cluster.
const maxNodes = 9

type localOptions struct {
	Binary    string // the raftkv executable
	Nodes     int    // initial voters
	ElectMin  time.Duration
	ElectMax  time.Duration
	Heartbeat time.Duration
}

type process struct {
	cmd  *exec.Cmd
	done chan struct{} // closed once the process has been reaped
}

func (p *process) running() bool {
	select {
	case <-p.done:
		return false
	default:
		return true
	}
}

type localNode struct {
	listen string // the node's real gRPC address
	join   bool
	proxy  *proxy
	proc   *process // nil until first started
}

// local is a cluster of raftkv child processes with their data in a
// temporary directory.
type local struct {
	o   localOptions
	net *fabric

	mu    sync.Mutex
	dir   string
	nodes map[string]*localNode
	last  int // highest node number handed out; IDs are never reused
}

func newLocal(o localOptions) (*local, error) {
	if o.Nodes < 3 || o.Nodes > maxNodes {
		return nil, fmt.Errorf("nodes must be between 3 and %d", maxNodes)
	}
	if _, err := os.Stat(o.Binary); err != nil {
		return nil, fmt.Errorf("raftkv binary: %w (run make build)", err)
	}
	c := &local{o: o, net: newFabric()}
	if err := c.boot(); err != nil {
		return nil, errors.Join(err, c.Close())
	}
	return c, nil
}

// boot starts a fresh cluster of o.Nodes voters.
func (c *local) boot() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	dir, err := os.MkdirTemp("", "raftviz-")
	if err != nil {
		return err
	}
	c.dir, c.nodes, c.last = dir, map[string]*localNode{}, 0
	for range c.o.Nodes {
		if _, err := c.newNodeLocked(false); err != nil {
			return err
		}
	}
	for id := range c.nodes {
		if err := c.startLocked(id); err != nil {
			return err
		}
	}
	return nil
}

func (c *local) newNodeLocked(join bool) (string, error) {
	listen, err := freeAddr()
	if err != nil {
		return "", err
	}
	c.last++
	id := "n" + strconv.Itoa(c.last)
	p, err := newProxy(c.net, id, listen)
	if err != nil {
		return "", err
	}
	c.nodes[id] = &localNode{listen: listen, join: join, proxy: p}
	return id, nil
}

func freeAddr() (string, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	defer func() { _ = l.Close() }()
	return l.Addr().String(), nil
}

func (c *local) startLocked(id string) error {
	n := c.nodes[id]
	if n == nil {
		return fmt.Errorf("no node %s", id)
	}
	if n.proc != nil && n.proc.running() {
		return nil
	}
	// A joining node knows only itself; a bootstrap node knows the
	// initial voters. Later membership comes from its log.
	peers := id + "=" + n.proxy.addr
	if !n.join {
		for i := 1; i <= c.o.Nodes; i++ {
			other := "n" + strconv.Itoa(i)
			if p := c.nodes[other]; other != id && p != nil {
				peers += "," + other + "=" + p.proxy.addr
			}
		}
	}
	args := []string{
		"--id", id, "--peers", peers, "--listen", n.listen, "--http", "",
		"--data-dir", filepath.Join(c.dir, id),
		"--election-min", c.o.ElectMin.String(), "--election-max", c.o.ElectMax.String(),
		"--heartbeat", c.o.Heartbeat.String(),
	}
	if n.join {
		args = append(args, "--join")
	}
	logFile, err := os.OpenFile(filepath.Join(c.dir, id+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	cmd := exec.Command(c.o.Binary, args...) //nolint:gosec,noctx // our own binary; killed explicitly
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return fmt.Errorf("start %s: %w", id, err)
	}
	proc := &process{cmd: cmd, done: make(chan struct{})}
	go func() {
		_ = cmd.Wait()
		_ = logFile.Close()
		close(proc.done)
	}()
	n.proc = proc
	return nil
}

func stop(p *process) error {
	if p == nil || !p.running() {
		return nil
	}
	err := p.cmd.Process.Kill()
	<-p.done
	if errors.Is(err, os.ErrProcessDone) {
		return nil
	}
	return err
}

// Kill implements faults (SIGKILL).
func (c *local) Kill(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.nodes[id]
	if n == nil {
		return fmt.Errorf("no node %s", id)
	}
	return stop(n.proc)
}

// Restart implements faults: the node recovers from its data directory.
func (c *local) Restart(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.startLocked(id)
}

// Block implements faults.
func (c *local) Block(links [][2]string) error { c.net.block(links); return nil }

// Heal implements faults.
func (c *local) Heal() error { c.net.heal(); return nil }

func (c *local) Endpoints() map[string]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make(map[string]string, len(c.nodes))
	for id, n := range c.nodes {
		out[id] = n.listen
	}
	return out
}

func (c *local) Heartbeats(context.Context) map[string]time.Duration { return c.net.heartbeatAges() }

func (c *local) IndexOf(client uint64, key, value string) (uint64, bool) {
	return c.net.indexOf(client, key, value)
}

func (c *local) CanResize() bool { return true }

func (c *local) Add() (string, string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.nodes) >= maxNodes {
		return "", "", fmt.Errorf("the demo stops at %d nodes", maxNodes)
	}
	id, err := c.newNodeLocked(true)
	if err != nil {
		return "", "", err
	}
	if err := c.startLocked(id); err != nil {
		return "", "", err
	}
	return id, c.nodes[id].proxy.addr, nil
}

func (c *local) Forget(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.nodes[id]
	if n == nil {
		return nil
	}
	err := stop(n.proc)
	n.proxy.close()
	delete(c.nodes, id)
	return errors.Join(err, os.RemoveAll(filepath.Join(c.dir, id)))
}

// Reset implements backend.
func (c *local) Reset() error {
	if err := c.Close(); err != nil {
		return err
	}
	c.net.reset()
	return c.boot()
}

// Close kills every node and removes the data directory.
func (c *local) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	var errs []error
	ids := make([]string, 0, len(c.nodes))
	for id := range c.nodes {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		errs = append(errs, stop(c.nodes[id].proc))
		c.nodes[id].proxy.close()
	}
	c.nodes = map[string]*localNode{}
	if c.dir != "" {
		errs = append(errs, os.RemoveAll(c.dir))
	}
	return errors.Join(errs...)
}
