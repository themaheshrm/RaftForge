#!/usr/bin/env python3
"""Turn bench/results/results.json into results.md and PNG charts.

    python bench/plot.py [bench/results]

Needs matplotlib.
"""
import json
import pathlib
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import FuncFormatter

BEFORE, AFTER = "#257de0", "#f47230"
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
MIXES = ["write", "mixed", "read"]
# (optimization, config before it, config with it)
STEPS = [
    ("AppendEntries batching", "baseline", "+append batching"),
    ("Pipelining", "+append batching", "+pipelining"),
    ("Group fsync", "+pipelining", "+group fsync"),
    ("ReadIndex batching", "+group fsync", "+readindex batching"),
]
ALL = "+readindex batching"
WITHOUT = [
    ("AppendEntries batching", "all -append batching"),
    ("Pipelining", "all -pipelining"),
    ("Group fsync", "all -group fsync"),
    ("ReadIndex batching", "+group fsync"),
]

plt.rcParams.update({
    "font.size": 9, "text.color": INK, "axes.labelcolor": MUTED, "xtick.color": MUTED,
    "ytick.color": MUTED, "axes.edgecolor": GRID, "axes.spines.top": False,
    "axes.spines.right": False, "axes.spines.left": False, "figure.dpi": 140,
})


def short(v):
    if v >= 10000:
        return f"{v / 1000:.0f}k"
    if v >= 1000:
        return f"{v / 1000:.1f}k"
    return f"{v:.0f}" if v >= 10 else f"{v:.1f}"


def before_after(cells, nodes, metric, title, path):
    """One row per optimization, one column per cluster size."""
    fig, axes = plt.subplots(len(STEPS), len(nodes), figsize=(4.2 * len(nodes), 9), squeeze=False)
    for i, (name, before, after) in enumerate(STEPS):
        top = max(cells[(c, n, m)][metric] for c in (before, after) for n in nodes for m in MIXES)
        for j, n in enumerate(nodes):
            ax = axes[i][j]
            for k, (cfg, color, label) in enumerate([(before, BEFORE, "before"), (after, AFTER, "after")]):
                xs = [x + (k - 0.5) * 0.36 for x in range(len(MIXES))]
                ys = [cells[(cfg, n, m)][metric] for m in MIXES]
                ax.bar(xs, ys, 0.34, color=color, label=label)
                for x, y in zip(xs, ys):
                    ax.text(x, y, short(y), ha="center", va="bottom", fontsize=7.5)
            ax.set_xticks(range(len(MIXES)), MIXES)
            ax.set_ylim(0, top * 1.15)  # same scale across a row
            ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: short(v) if v else "0"))
            ax.grid(axis="y", color=GRID, linewidth=0.6)
            ax.set_axisbelow(True)
            ax.tick_params(length=0)
            ax.set_title(f"{name}, {n} nodes", fontsize=9.5, loc="left")
    handles, labels = axes[0][0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper right", frameon=False, ncol=2)
    fig.suptitle(title, x=0.01, ha="left", fontsize=11)
    fig.tight_layout(rect=(0, 0, 1, 0.97))
    fig.savefig(path)
    plt.close(fig)


def open_loop(runs, nodes, path):
    fig, axes = plt.subplots(1, len(nodes), figsize=(4.2 * len(nodes), 3.2), squeeze=False, sharey=True)
    for j, n in enumerate(nodes):
        ax = axes[0][j]
        for cfg, color, label in [("baseline", BEFORE, "baseline"), (ALL, AFTER, "all optimizations")]:
            pts = sorted((r["rate"], r["p99_ms"]) for r in runs
                         if r.get("rate") and r["nodes"] == n and r["config"] == cfg and r["ops"])
            ax.plot([p[0] for p in pts], [p[1] for p in pts], color=color, linewidth=2,
                    marker="o", markersize=6, label=label)
            for x, y in pts:
                ax.annotate(f"{y:.0f} ms", (x, y), xytext=(0, 7), textcoords="offset points",
                            ha="center", fontsize=7.5)
        rates = sorted({r["rate"] for r in runs if r.get("rate")})
        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xticks(rates, [short(r) for r in rates])
        ax.minorticks_off()
        ax.set_xlabel("offered ops/s")
        ax.set_title(f"{n} nodes", loc="left", fontsize=9.5)
        ax.grid(axis="y", color=GRID, linewidth=0.6)
    axes[0][0].set_ylabel("p99 latency, ms (log)")
    axes[0][0].legend(frameon=False)
    fig.suptitle("Open loop, 50% reads: p99 latency at a fixed arrival rate", x=0.01, ha="left", fontsize=11)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def table(header, rows):
    out = ["| " + " | ".join(header) + " |", "|" + "|".join("---" for _ in header) + "|"]
    out += ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]
    return "\n".join(out) + "\n"


def ms(v):
    return f"{v:.0f}" if v >= 100 else f"{v:.1f}"


def change(a, b):
    return f"{b / a:.2f}×" if a else "n/a"


def main():
    d = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else "bench/results")
    rep = json.loads((d / "results.json").read_text())
    runs = rep["runs"]
    cells = {(r["config"], r["nodes"], r["mix"]): r for r in runs if not r.get("rate")}
    nodes = sorted({r["nodes"] for r in runs})
    load = rep["load"]

    md = ["# Benchmark results\n",
          f"Generated by `bench/plot.py` from `results.json` ({rep['when'][:10]}, {rep['os']}, "
          f"{rep['cpus']} logical CPUs, {rep['go_version']}).\n",
          f"Closed loop unless a rate is given: {load['clients']} clients, {load['value_size']}-byte values, "
          f"{load['keys']} keys, {load['warmup'] / 1e9:.0f} s warmup, {load['duration'] / 1e9:.0f} s measured. "
          f"Each cell is the median of {rep['reps']} runs by throughput, on a fresh cluster.\n",
          "Mixes: write = 100% Put, mixed = 50% Get, read = 100% Get.\n",
          "## Before and after each optimization\n",
          "Cumulative: each row adds one optimization to everything above it.\n"]
    for n in nodes:
        rows = []
        for name, before, after in STEPS:
            for m in MIXES:
                a, b = cells[(before, n, m)], cells[(after, n, m)]
                rows.append([name, m, short(a["ops_per_sec"]), short(b["ops_per_sec"]),
                             change(a["ops_per_sec"], b["ops_per_sec"]),
                             f"{ms(a['p50_ms'])} → {ms(b['p50_ms'])}", f"{ms(a['p99_ms'])} → {ms(b['p99_ms'])}"])
        md += [f"### {n} nodes\n",
               table(["optimization", "mix", "ops/s before", "ops/s after", "change", "p50 ms", "p99 ms"], rows)]
    md += ["![throughput before and after](throughput.png)\n", "![p99 before and after](p99.png)\n",
           "## Removing one optimization from the full set\n",
           "The ladder above depends on the order of the steps. This asks the other question: with everything "
           "else on, what does each one contribute? The figure is throughput with it ÷ without it "
           "(above 1: it helps).\n"]
    rows = []
    for name, cfg in WITHOUT:
        rows.append([name] + [change(cells[(cfg, n, m)]["ops_per_sec"], cells[(ALL, n, m)]["ops_per_sec"])
                              for n in nodes for m in MIXES])
    md.append(table(["optimization"] + [f"{m}, n={n}" for n in nodes for m in MIXES], rows))

    md.append("## All closed-loop cells\n")
    for n in nodes:
        rows = []
        for m in MIXES:
            for cfg in (c["name"] for c in rep["configs"]):
                r = cells[(cfg, n, m)]
                note = " ⚠ election" if r.get("leader_changed") else ""
                rows.append([m, cfg + note, short(r["ops_per_sec"]),
                             f"{short(r['min_ops_per_sec'])}–{short(r['max_ops_per_sec'])}",
                             ms(r["p50_ms"]), ms(r["p95_ms"]), ms(r["p99_ms"]), ms(r["p999_ms"]), r["errors"]])
        md += [f"### {n} nodes\n",
               table(["mix", "configuration", "ops/s", "range", "p50 ms", "p95 ms", "p99 ms", "p999 ms", "errors"], rows)]

    rows = []
    for r in runs:
        if r.get("rate"):
            cfg = "all optimizations" if r["config"] == ALL else r["config"]
            lat = [ms(r[k]) if r["ops"] else "n/a" for k in ("p50_ms", "p95_ms", "p99_ms", "p999_ms")]
            rows.append([r["nodes"], short(r["rate"]), cfg, short(r["ops_per_sec"])] + lat + [r.get("unfinished", 0)])
    md += ["## Open loop (50% reads)\n",
           "Poisson arrivals at a fixed rate; latency is measured from when each request was due, so queueing "
           "counts. *Unfinished* requests were still waiting when the run was cut off: the cluster could not "
           "keep up, and the percentiles of those rows cover only what finished.\n",
           table(["nodes", "offered ops/s", "configuration", "achieved ops/s", "p50 ms", "p95 ms", "p99 ms",
                  "p999 ms", "unfinished"], rows),
           "![open loop](open-loop.png)\n"]

    (d / "results.md").write_text("\n".join(md), encoding="utf-8")
    before_after(cells, nodes, "ops_per_sec", "Throughput (ops/s), higher is better", d / "throughput.png")
    before_after(cells, nodes, "p99_ms", "p99 latency (ms), lower is better", d / "p99.png")
    open_loop(runs, nodes, d / "open-loop.png")
    print(f"wrote {d / 'results.md'}, throughput.png, p99.png, open-loop.png")


if __name__ == "__main__":
    main()
