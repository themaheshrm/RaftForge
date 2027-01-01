// Command raftctl talks to a raftkv cluster.
//
//	raftctl [flags] put <key> <value>   set a key (value "-" reads stdin)
//	raftctl [flags] get <key>           print a key's value (exit 1 if absent)
//	raftctl [flags] del <key>           delete a key
//	raftctl [flags] status              term, role, commit and applied index of every endpoint
//	raftctl [flags] leader              the current leader
//	raftctl [flags] member list         members, voter or learner, and progress
//	raftctl [flags] member add <id> <addr>   add a server as a learner
//	raftctl [flags] member promote <id>      make a caught-up learner a voter
//	raftctl [flags] member remove <id>       remove a server (the leader too)
//
// Endpoints (--endpoints or RAFTCTL_ENDPOINTS) are host:port or
// id=host:port, comma separated. raftctl asks each endpoint for its node
// ID, so plain addresses are enough to follow leader redirects, even when
// the addresses the nodes use among themselves are not reachable from
// here (e.g. inside Docker).
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/encoding/protojson"

	"github.com/themaheshrm/RaftForge/client"
	"github.com/themaheshrm/RaftForge/proto/adminpb"
)

const usage = `Usage: raftctl [flags] <command> [args]

Commands:
  put <key> <value>   set key (value "-" reads it from stdin)
  get <key>           print the value (exit 1 if the key does not exist)
  del <key>           delete key
  status              term, role, commit and applied index of every endpoint
  leader              the current leader
  member list                  members of the cluster
  member add <id> <addr>       add a server (started with --join) as a learner
  member promote <id>          make a caught-up learner a voter
  member remove <id>           remove a server, the leader included

Flags:
`

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Getenv, os.Stdin, os.Stdout, os.Stderr))
}

type cli struct {
	endpoints []endpoint
	timeout   time.Duration
	json      bool
	stdin     io.Reader
	stdout    io.Writer
	stderr    io.Writer
}

type endpoint struct{ id, addr string }

func run(ctx context.Context, args []string, getenv func(string) string, stdin io.Reader, stdout, stderr io.Writer) int {
	c := &cli{stdin: stdin, stdout: stdout, stderr: stderr}
	fs := flag.NewFlagSet("raftctl", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.Usage = func() {
		_, _ = fmt.Fprint(stderr, usage)
		fs.PrintDefaults()
	}
	eps := getenv("RAFTCTL_ENDPOINTS")
	if eps == "" {
		eps = "localhost:7000"
	}
	fs.StringVar(&eps, "endpoints", eps, "comma-separated host:port or id=host:port (env RAFTCTL_ENDPOINTS)")
	fs.DurationVar(&c.timeout, "timeout", 5*time.Second, "overall deadline for the command")
	fs.BoolVar(&c.json, "json", false, "status and leader: print JSON")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	var err error
	if c.endpoints, err = parseEndpoints(eps); err != nil {
		_, _ = fmt.Fprintln(stderr, "raftctl:", err)
		return 2
	}
	if fs.NArg() == 0 {
		fs.Usage()
		return 2
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()

	cmd, rest := fs.Arg(0), fs.Args()[1:]
	want := map[string]int{"put": 2, "get": 1, "del": 1, "delete": 1, "status": 0, "leader": 0}
	n, ok := want[cmd]
	if cmd == "member" {
		n, ok = len(rest), true // member checks its own arguments
	}
	if !ok {
		_, _ = fmt.Fprintf(stderr, "raftctl: unknown command %q\n\n", cmd)
		fs.Usage()
		return 2
	}
	if len(rest) != n {
		_, _ = fmt.Fprintf(stderr, "raftctl: %s takes %d argument(s), got %d\n", cmd, n, len(rest))
		return 2
	}
	switch cmd {
	case "put":
		err = c.put(ctx, rest[0], rest[1])
	case "get":
		err = c.get(ctx, rest[0])
	case "del", "delete":
		err = c.del(ctx, rest[0])
	case "status":
		err = c.status(ctx)
	case "leader":
		err = c.leader(ctx)
	case "member":
		err = c.member(ctx, rest)
	}
	if err != nil {
		if u := errUsage(""); errors.As(err, &u) {
			_, _ = fmt.Fprintln(stderr, "raftctl:", err)
			return 2
		}
		if !errors.Is(err, errSilent) {
			_, _ = fmt.Fprintln(stderr, "raftctl:", err)
		}
		return 1
	}
	return 0
}

// errUsage is a command-line mistake (exit status 2).
type errUsage string

func (e errUsage) Error() string { return string(e) }

// errSilent: the command already explained the failure.
var errSilent = errors.New("silent")

func parseEndpoints(s string) ([]endpoint, error) {
	var out []endpoint
	for part := range strings.SplitSeq(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		if !ok {
			id, addr = "", part
		}
		if addr == "" {
			return nil, fmt.Errorf("endpoint %q: empty address", part)
		}
		out = append(out, endpoint{id: strings.TrimSpace(id), addr: strings.TrimSpace(addr)})
	}
	if len(out) == 0 {
		return nil, errors.New("no endpoints")
	}
	return out, nil
}

// ---- KV commands ----

func (c *cli) put(ctx context.Context, key, value string) error {
	v := []byte(value)
	if value == "-" {
		var err error
		if v, err = io.ReadAll(c.stdin); err != nil {
			return err
		}
	}
	kc, err := c.kvClient(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = kc.Close() }()
	return kc.Put(ctx, key, v)
}

func (c *cli) get(ctx context.Context, key string) error {
	kc, err := c.kvClient(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = kc.Close() }()
	v, found, err := kc.Get(ctx, key)
	if err != nil {
		return err
	}
	if !found {
		_, _ = fmt.Fprintf(c.stderr, "raftctl: key %q not found\n", key)
		return errSilent
	}
	_, err = fmt.Fprintf(c.stdout, "%s\n", v)
	return err
}

func (c *cli) del(ctx context.Context, key string) error {
	kc, err := c.kvClient(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = kc.Close() }()
	deleted, err := kc.Delete(ctx, key)
	if err != nil {
		return err
	}
	if !deleted {
		_, _ = fmt.Fprintf(c.stderr, "key %q did not exist\n", key)
	}
	return nil
}

// kvClient opens a session. Endpoints without an ID are named by asking
// them (Admin.Status), so NOT_LEADER hints, which name node IDs, can be
// followed; an endpoint that does not answer is keyed by its address and
// still tried.
func (c *cli) kvClient(ctx context.Context) (*client.Client, error) {
	servers := map[string]string{}
	var unnamed []endpoint
	for _, e := range c.endpoints {
		if e.id != "" {
			servers[e.id] = e.addr
		} else {
			unnamed = append(unnamed, e)
		}
	}
	if len(unnamed) > 0 {
		sctx, cancel := context.WithTimeout(ctx, min(time.Second, c.timeout/2))
		for i, r := range c.query(sctx, unnamed) {
			id := unnamed[i].addr
			if r.err == nil {
				id = r.resp.GetId()
			}
			servers[id] = unnamed[i].addr
		}
		cancel()
	}
	return client.New(ctx, client.Config{Servers: servers})
}

// ---- status and leader ----

type statusResult struct {
	ep   endpoint
	resp *adminpb.StatusResponse
	err  error
}

// query calls Admin.Status on every endpoint in parallel.
func (c *cli) query(ctx context.Context, eps []endpoint) []statusResult {
	out := make([]statusResult, len(eps))
	var wg sync.WaitGroup
	for i, e := range eps {
		wg.Go(func() {
			out[i] = statusResult{ep: e}
			cc, err := grpc.NewClient(e.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				out[i].err = err
				return
			}
			defer func() { _ = cc.Close() }()
			out[i].resp, out[i].err = adminpb.NewAdminClient(cc).Status(ctx, &adminpb.StatusRequest{})
		})
	}
	wg.Wait()
	return out
}

func roleName(r adminpb.Role) string {
	return strings.ToLower(strings.ReplaceAll(strings.TrimPrefix(r.String(), "ROLE_"), "_", "-"))
}

func (c *cli) status(ctx context.Context) error {
	res := c.query(ctx, c.endpoints)
	failed := 0
	for _, r := range res {
		if r.err != nil {
			failed++
		}
	}
	if c.json {
		type row struct {
			Endpoint string          `json:"endpoint"`
			Status   json.RawMessage `json:"status,omitempty"`
			Error    string          `json:"error,omitempty"`
		}
		rows := make([]row, len(res))
		for i, r := range res {
			rows[i] = row{Endpoint: r.ep.addr}
			if r.err != nil {
				rows[i].Error = r.err.Error()
				continue
			}
			b, err := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}.Marshal(r.resp)
			if err != nil {
				return err
			}
			rows[i].Status = b
		}
		enc := json.NewEncoder(c.stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(rows); err != nil {
			return err
		}
	} else {
		w := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(w, "ENDPOINT\tID\tROLE\tTERM\tLEADER\tLAST\tCOMMIT\tAPPLIED\tSNAPSHOT")
		for _, r := range res {
			if r.err != nil {
				_, _ = fmt.Fprintf(w, "%s\t-\tunreachable\t-\t-\t-\t-\t-\t-\n", r.ep.addr)
				continue
			}
			s := r.resp
			leader := s.GetLeaderId()
			if leader == "" {
				leader = "-"
			}
			_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%s\t%d\t%d\t%d\t%d\n", r.ep.addr, s.GetId(), roleName(s.GetRole()),
				s.GetTerm(), leader, s.GetLastIndex(), s.GetCommitIndex(), s.GetAppliedIndex(), s.GetSnapshotIndex())
		}
		_ = w.Flush()
		for _, r := range res {
			if r.err != nil {
				_, _ = fmt.Fprintf(c.stderr, "%s: %v\n", r.ep.addr, r.err)
			}
		}
	}
	if failed > 0 {
		return fmt.Errorf("%d of %d endpoints unreachable", failed, len(res))
	}
	return nil
}

// leaderInfo is what raftctl leader reports.
type leaderInfo struct {
	ID   string `json:"id"`
	Addr string `json:"addr,omitempty"` // the address we reached it at, else the cluster's
	Term uint64 `json:"term"`
	// Confirmed: the leader itself answered and says it leads. Otherwise
	// the answer is what followers believe.
	Confirmed bool `json:"confirmed"`
	// Endpoints that agree, out of those that answered.
	Agree     int `json:"agree"`
	Responses int `json:"responses"`
}

func (c *cli) leader(ctx context.Context) error {
	res := c.query(ctx, c.endpoints)
	info, ok := pickLeader(res)
	if !ok {
		return fmt.Errorf("no leader known (%d of %d endpoints answered)", info.Responses, len(res))
	}
	if c.json {
		enc := json.NewEncoder(c.stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(info)
	}
	how := "reported by followers"
	if info.Confirmed {
		how = "confirmed"
	}
	addr := info.Addr
	if addr == "" {
		addr = "address unknown"
	}
	_, err := fmt.Fprintf(c.stdout, "%s (%s) term %d, %s, %d/%d endpoints agree\n",
		info.ID, addr, info.Term, how, info.Agree, info.Responses)
	return err
}

// pickLeader finds the leader of the newest term any endpoint knows.
// During an election, a stale leader may still believe it leads an older
// term; the newer term wins, which is what Raft itself does.
func pickLeader(res []statusResult) (leaderInfo, bool) {
	var ok []statusResult
	for _, r := range res {
		if r.err == nil {
			ok = append(ok, r)
		}
	}
	info := leaderInfo{Responses: len(ok)}
	slices.SortStableFunc(ok, func(a, b statusResult) int { return cmp.Compare(b.resp.GetTerm(), a.resp.GetTerm()) })
	for _, r := range ok {
		s := r.resp
		if s.GetLeaderId() == "" {
			continue
		}
		info.ID, info.Term, info.Addr = s.GetLeaderId(), s.GetTerm(), s.GetLeaderAddr()
		break
	}
	if info.ID == "" {
		return info, false
	}
	for _, r := range ok {
		s := r.resp
		if s.GetLeaderId() == info.ID && s.GetTerm() == info.Term {
			info.Agree++
		}
		if s.GetId() == info.ID && s.GetRole() == adminpb.Role_ROLE_LEADER && s.GetTerm() == info.Term {
			info.Confirmed, info.Addr = true, r.ep.addr
		}
	}
	return info, true
}
