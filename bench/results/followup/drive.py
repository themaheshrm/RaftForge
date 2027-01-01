#!/usr/bin/env python3
"""Follow-up runs with node logs and per-second samples kept.

    python3 drive.py liveness|sweep <out dir> <raftkv> <bench> <data dir>

liveness: the "all -append batching", n=3, 50/50 closed-loop cell, 10 runs of
60 s. sweep: the default configuration, n=5, 50/50 open loop, 3 rates x 5
runs of 30 s, interleaved. Uses only the standard library.
"""
import json
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

# bench.Settings.Flags() in bench/suite.go.
TIMERS = ["--election-min", "1s", "--election-max", "2s", "--heartbeat", "50ms",
          "--rpc-timeout", "1s", "--snapshot-bytes", "-1"]


def flags(entries, inflight):
    return TIMERS + ["--max-append-entries", str(entries), "--max-inflight-appends", str(inflight),
                     "--max-proposal-batch", "256", "--group-sync=true", "--max-read-batch", "256"]


NO_APPEND_BATCHING, DEFAULT = flags(1, 8), flags(64, 1)
MIN_CAPACITY = 6129  # lowest closed-loop run of n=5 50/50, results.json

mode, out, raftkv, bench, data = sys.argv[1:6]
out = pathlib.Path(out)


def get(port, path, timeout=0.8):
    return urllib.request.urlopen(f"http://127.0.0.1:{port}{path}", timeout=timeout).read().decode()


def leader(n):
    for i in range(1, n + 1):
        try:
            body = get(7720 + i, "/readyz", 1)
        except OSError:
            continue
        if body.startswith("ok: leader "):
            return body[len("ok: leader "):].strip()
    return None


def metrics(port):
    """raft_* gauges and counters; histograms only as sum and count."""
    m = {}
    for line in get(port, "/metrics").splitlines():
        if line.startswith("raft_") and "_bucket" not in line:
            k, v = line.rsplit(" ", 1)
            m[k] = float(v)
    return m


def host():
    h = {}
    for res in ("cpu", "io", "memory"):
        for line in pathlib.Path(f"/proc/pressure/{res}").read_text().splitlines():
            kind, *fields = line.split()
            h[f"{res}_{kind}_us"] = int(fields[-1].split("=")[1])
    dev = os.stat(data).st_dev
    for line in pathlib.Path("/proc/diskstats").read_text().splitlines():
        f = line.split()
        if (int(f[0]), int(f[1])) == (os.major(dev), os.minor(dev)):
            h["writes"], h["write_ms"], h["io_ms"] = int(f[7]), int(f[10]), int(f[12])
            if len(f) > 19:
                h["flushes"], h["flush_ms"] = int(f[18]), int(f[19])
    return h


def run(name, n, server_flags, load_args, env=None):
    d = out / name
    d.mkdir(parents=True)
    store = tempfile.mkdtemp(prefix="run-", dir=data)
    peers = ",".join(f"n{i}=127.0.0.1:{7710 + i}" for i in range(1, n + 1))
    procs, done = [], threading.Event()
    info = {"name": name, "nodes": n, "flags": server_flags, "load": load_args, "stalled_at": None}

    def sample():
        commits, dumped = [], False
        with open(d / "samples.jsonl", "w") as f:
            while not done.is_set():
                tick = time.time()
                s = {"t": tick, "host": host(), "nodes": {}}
                for i in range(1, n + 1):
                    try:
                        s["nodes"][f"n{i}"] = metrics(7720 + i)
                    except OSError as e:
                        s["nodes"][f"n{i}"] = {"error": str(e)}
                f.write(json.dumps(s) + "\n")
                f.flush()
                commits.append(max((m.get("raft_commit_index", 0) for m in s["nodes"].values()), default=0))
                # Fewer than 5 commits in each of 3 seconds, after the load has begun.
                stuck = len(commits) > 6 and all(commits[-k] - commits[-k - 1] < 5 for k in (1, 2, 3))
                if stuck and not dumped and commits[-1] > 100:
                    dumped, info["stalled_at"] = True, tick
                    for i in range(1, n + 1):
                        try:
                            (d / f"n{i}.goroutines.txt").write_text(get(7720 + i, "/debug/pprof/goroutine?debug=2", 5))
                        except OSError as e:
                            (d / f"n{i}.goroutines.txt").write_text(str(e))
                done.wait(max(0, 1 - (time.time() - tick)))

    try:
        info["started"] = time.time()
        for i in range(1, n + 1):
            log = open(d / f"n{i}.log", "w")
            procs.append(subprocess.Popen(
                [raftkv, "--id", f"n{i}", "--peers", peers, "--listen", f"127.0.0.1:{7710 + i}",
                 "--http", f"127.0.0.1:{7720 + i}", "--data-dir", f"{store}/n{i}", "--log-level", "info",
                 *server_flags], stdout=log, stderr=log, env={**os.environ, **(env or {})}))
        deadline = time.time() + 20
        while (before := leader(n)) is None:
            if time.time() > deadline:
                raise RuntimeError("no leader")
            time.sleep(0.1)
        sampler = threading.Thread(target=sample)
        sampler.start()
        try:
            info["load_started"] = time.time()
            p = subprocess.run([bench, "load", "-servers", peers, *load_args],
                               capture_output=True, text=True, timeout=240)
            info["load_finished"] = time.time()
            info["result"] = json.loads(p.stdout) if p.returncode == 0 else None
            info["error"] = p.stderr[-2000:] if p.returncode else None
        except subprocess.TimeoutExpired:
            info["result"], info["error"] = None, "bench load timed out"
        finally:
            info["leader_before"], info["leader_after"] = before, leader(n)
            done.set()
            sampler.join()
    finally:
        done.set()
        for p in procs:
            p.kill()
            p.wait()
        shutil.rmtree(store, ignore_errors=True)
        (d / "run.json").write_text(json.dumps(info, indent=2))
    r = info.get("result") or {}
    print(f"{name}: {r.get('ops_per_sec', 0):.0f} ops/s p50={r.get('p50_ms')} p99={r.get('p99_ms')} "
          f"max={r.get('max_ms')} err={r.get('errors')} unfinished={r.get('unfinished', 0)} "
          f"leader {info.get('leader_before')} -> {info.get('leader_after')} "
          f"stalled={info['stalled_at'] is not None} {info.get('error') or ''}", flush=True)


out.mkdir(parents=True, exist_ok=True)
if mode == "liveness":
    for k in range(1, 11):
        run(f"run-{k:02}", 3, NO_APPEND_BATCHING, ["-read-ratio", "0.5", "-duration", "60s"])
elif mode == "sweep":
    for k in range(1, 6):
        for pct in (40, 55, 70):
            rate = round(MIN_CAPACITY * pct / 100)
            run(f"p{pct}-run-{k}", 5, DEFAULT, ["-read-ratio", "0.5", "-duration", "30s", "-rate", str(rate)],
                env={"GODEBUG": "gctrace=1"})
else:
    sys.exit("mode: liveness or sweep")
