#!/usr/bin/env python3
"""Open loop at 70% of the closed-loop median, and the summary tables.

    python3 open70.py <results dir> <raftkv> <bench> <data dir>

Reads results.json (written by `bench suite`), runs the default server
configuration at 0.7 x its closed-loop median, and writes open70.json and
summary.md. Uses only the standard library.
"""
import json
import pathlib
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request

# The raftkv defaults (bench.Default.Flags() in bench/suite.go). In
# results.json this configuration is named "all -pipelining".
FLAGS = ["--election-min", "1s", "--election-max", "2s", "--heartbeat", "50ms",
         "--rpc-timeout", "1s", "--snapshot-bytes", "-1", "--max-append-entries", "64",
         "--max-inflight-appends", "1", "--max-proposal-batch", "256",
         "--group-sync=true", "--max-read-batch", "256"]
DEFAULT, REPS = "all -pipelining", 5
MIXES = [("write", 0.0, "100% writes"), ("mixed", 0.5, "50/50"), ("read", 1.0, "100% reads")]

out, raftkv, bench, data = sys.argv[1:5]
out = pathlib.Path(out)
suite = json.loads((out / "results.json").read_text())


def closed(config, nodes, mix):
    return next(r for r in suite["runs"] if not r.get("rate")
                and (r["config"], r["nodes"], r["mix"]) == (config, nodes, mix))


def open_run(nodes, ratio, rate):
    d = tempfile.mkdtemp(prefix="open70-", dir=data)
    peers = ",".join(f"n{i}=127.0.0.1:{7710 + i}" for i in range(1, nodes + 1))
    procs = []
    try:
        for i in range(1, nodes + 1):
            log = open(f"{d}/n{i}.log", "w")
            procs.append(subprocess.Popen(
                [raftkv, "--id", f"n{i}", "--peers", peers, "--listen", f"127.0.0.1:{7710 + i}",
                 "--http", f"127.0.0.1:{7720 + i}", "--data-dir", f"{d}/n{i}", "--log-level", "warn",
                 *FLAGS], stdout=log, stderr=log))

        def leader():
            for i in range(1, nodes + 1):
                try:
                    body = urllib.request.urlopen(f"http://127.0.0.1:{7720 + i}/readyz", timeout=1).read().decode()
                except OSError:
                    continue
                if body.startswith("ok: leader "):
                    return body.strip()
            return None

        deadline = time.time() + 20
        while (before := leader()) is None:
            if time.time() > deadline:
                raise RuntimeError("no leader")
            time.sleep(0.1)
        r = json.loads(subprocess.run(
            [bench, "load", "-servers", peers, "-read-ratio", str(ratio), "-rate", str(rate)],
            check=True, capture_output=True, text=True, timeout=120).stdout)
        r["leader_changed"] = leader() != before
        return r
    finally:
        for p in procs:
            p.kill()
            p.wait()
        shutil.rmtree(d, ignore_errors=True)


cells = []
for nodes in (3, 5):
    for mix, ratio, _ in MIXES:
        rate = round(0.7 * closed(DEFAULT, nodes, mix)["ops_per_sec"])
        runs = [open_run(nodes, ratio, rate) for _ in range(REPS)]
        cells.append({"nodes": nodes, "mix": mix, "rate": rate, "runs": runs})
        (out / "open70.json").write_text(json.dumps(cells, indent=2))
        print(f"open n={nodes} {mix} rate={rate} p99={[r['p99_ms'] for r in runs]}", flush=True)


def med(runs, key):
    return statistics.median(r.get(key, 0) for r in runs)


def spread(r):
    """Flags: the requested rule, then a stricter note so it hides nothing."""
    lo, mid, hi = r["min_ops_per_sec"], r["ops_per_sec"], r["max_ops_per_sec"]
    if hi - lo > 2 * mid:
        return "⚠ spread > 2× median"
    return "max > 2× min" if hi > 2 * lo else ""


md = ["# Summary\n",
      "Closed loop: 64 clients, 128-byte values, 1000 keys, 2 s warmup, 6 s measured, median (min–max) "
      "of 5 runs, fresh cluster each run. *Default* is raftkv's defaults (pipelining off); *baseline* "
      "has every optimization off. See `environment.md`.\n",
      "## Closed loop, ops/s\n",
      "| nodes | workload | baseline | default | default p50 / p99 ms | flag (baseline; default) |",
      "|---|---|---|---|---|---|"]
for nodes in (3, 5):
    for mix, _, label in MIXES:
        b, a = closed("baseline", nodes, mix), closed(DEFAULT, nodes, mix)
        fmt = lambda r: f"{r['ops_per_sec']:,.0f} ({r['min_ops_per_sec']:,.0f}–{r['max_ops_per_sec']:,.0f})"
        flags = "; ".join(spread(r) or "–" for r in (b, a))
        md.append(f"| {nodes} | {label} | {fmt(b)} | {fmt(a)} | {a['p50_ms']} / {a['p99_ms']} | {flags} |")

md += ["\n## Open loop at 70% of the default's closed-loop median\n",
       "Poisson arrivals; latency counts from when each request was due. Median of 5 runs.\n",
       "| nodes | workload | offered ops/s | achieved ops/s | p50 ms | p95 ms | p99 ms | p99 min–max ms | unfinished (max) | elections |",
       "|---|---|---|---|---|---|---|---|---|---|"]
for c in cells:
    runs = c["runs"]
    label = next(l for m, _, l in MIXES if m == c["mix"])
    p99 = [r["p99_ms"] for r in runs]
    md.append(f"| {c['nodes']} | {label} | {c['rate']:,} | {med(runs, 'ops_per_sec'):,.0f} | {med(runs, 'p50_ms')} "
              f"| {med(runs, 'p95_ms')} | {med(runs, 'p99_ms')} | {min(p99)}–{max(p99)} "
              f"| {max(r.get('unfinished', 0) for r in runs)} | {sum(r['leader_changed'] for r in runs)} |")

md.append("\n## Flagged closed-loop cells (all configurations)\n")
flagged = [f"- {r['config']}, {r['nodes']} nodes, {r['mix']}: median {r['ops_per_sec']:,.0f}, range "
           f"{r['min_ops_per_sec']:,.0f}–{r['max_ops_per_sec']:,.0f} ({spread(r)})"
           for r in suite["runs"] if not r.get("rate") and spread(r)]
md += flagged or ["None."]
(out / "summary.md").write_text("\n".join(md) + "\n", encoding="utf-8")
