package main

import (
	"context"
	"errors"
	"fmt"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/themaheshrm/RaftForge/proto/adminpb"
)

// member runs "raftctl member <list|add|promote|remove>". Changes go to the
// leader, which must be one of the endpoints or reachable at the address the
// cluster knows it by.
func (c *cli) member(ctx context.Context, args []string) error {
	if len(args) == 0 {
		return errUsage("member needs list, add <id> <addr>, promote <id> or remove <id>")
	}
	ops := map[string]struct {
		op    adminpb.MembershipOp
		nargs int
	}{
		"list":    {0, 0},
		"add":     {adminpb.MembershipOp_MEMBERSHIP_OP_ADD_LEARNER, 2},
		"promote": {adminpb.MembershipOp_MEMBERSHIP_OP_PROMOTE, 1},
		"remove":  {adminpb.MembershipOp_MEMBERSHIP_OP_REMOVE, 1},
	}
	sub, rest := args[0], args[1:]
	o, ok := ops[sub]
	if !ok || len(rest) != o.nargs {
		return errUsage(fmt.Sprintf("member %s: unknown subcommand or wrong number of arguments", sub))
	}
	req := &adminpb.ChangeMembershipRequest{Op: o.op}
	if o.nargs > 0 {
		req.Id = rest[0]
	}
	if o.nargs > 1 {
		req.Addr = rest[1]
	}

	// Retry until the deadline: there may be no leader just now, it may
	// still be committing its no-op or the previous change, or the learner
	// may still be catching up. Repeating a change is safe.
	last := errors.New("no leader known")
	for {
		info, found := pickLeader(c.query(ctx, c.endpoints))
		if found && info.Addr != "" {
			if sub == "list" {
				return c.memberList(ctx, info.Addr)
			}
			index, err := changeMembership(ctx, info.Addr, req)
			if err == nil {
				_, err = fmt.Fprintf(c.stdout, "%s %s: committed at index %d\n", sub, req.Id, index)
				return err
			}
			switch status.Code(err) {
			case codes.Unavailable, codes.FailedPrecondition:
				last = err
			default:
				if ctx.Err() == nil {
					return err
				}
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("member %s: gave up: %w", sub, last)
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func changeMembership(ctx context.Context, addr string, req *adminpb.ChangeMembershipRequest) (uint64, error) {
	cc, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return 0, err
	}
	defer func() { _ = cc.Close() }()
	r, err := adminpb.NewAdminClient(cc).ChangeMembership(ctx, req)
	return r.GetConfigIndex(), err
}

func (c *cli) memberList(ctx context.Context, addr string) error {
	r := c.query(ctx, []endpoint{{addr: addr}})[0]
	if r.err != nil {
		return r.err
	}
	w := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, "ID\tADDRESS\tKIND\tMATCH")
	for _, m := range r.resp.GetMembers() {
		kind, match := "voter", r.resp.GetMatchIndex()[m.GetId()]
		if m.GetLearner() {
			kind = "learner"
		}
		if m.GetId() == r.resp.GetId() {
			match = r.resp.GetLastIndex()
		}
		_, _ = fmt.Fprintf(w, "%s\t%s\t%s\t%d\n", m.GetId(), m.GetAddr(), kind, match)
	}
	return w.Flush()
}
