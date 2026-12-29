// Package chaos is a Jepsen-style test harness for raftkv.
//
// A scenario runs concurrent clients doing random Get, Put and
// CompareAndSwap on a few keys against a cluster, while a nemesis injects
// one fault after another. Every operation's call and return time goes
// into a History, and Porcupine checks that the whole history is
// linearizable against a sequential model of the store (Model).
//
// # Recording
//
// Writes go through the exactly-once client; reads go to a random node
// and follow NOT_LEADER hints, as a client spreading reads over replicas
// would. A write whose client gave up (timeout, crashed server) is
// recorded as pending: it may take effect at any later time or never, and
// the checker considers both. The client then continues as a new logical
// process, as in Jepsen. A read that never got an answer is dropped.
//
// # Faults
//
// Random faults (Fault): kill a minority or the leader, restart
// mid-election, majority/minority partitions, bridges, an isolated
// leader, latency, packet loss, a paused (SIGSTOP) node, skewed clocks,
// and a crash storm. Targeted faults (targeted.go) replay the sequences
// specific rules exist for: voters crashing right after voting
// (vote-crash) and the paper's Figure 8 (figure-8).
//
// # Backends
//
// InMem runs real raft nodes and KV servers in this process on the
// in-memory network: fast enough for thousands of scenarios in minutes,
// and seeded, so a seed fixes the cluster size, configuration, every
// client's operation choices and every fault decision. Goroutine timing
// is not seeded, so a rerun replays the same scenario, not the same
// interleaving. Docker drives a compose cluster through docker kill,
// SIGSTOP, iptables and tc netem.
//
// # Bugs
//
// cmd/chaos -bug injects a bug (raft.InjectBug, built with -tags
// raftbugs, or server.ReadsFollowerUnsafe) to show the checker catches it.
// In raftbugs builds a failed safety assertion stops the node instead of
// the process, and a supervisor restarts it, so the history can still be
// checked; Result.Crashes records it.
package chaos
