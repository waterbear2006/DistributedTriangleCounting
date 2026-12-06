"""Generate report figures from recorded experiments, keeping suites separate."""
import argparse
import csv
import hashlib
import io
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import networkx as nx
from matplotlib import font_manager
from matplotlib.ticker import PercentFormatter

BLUE, ORANGE, GREEN, GRAY = "#315D83", "#C47743", "#278477", "#A5AEB9"
ROOT = Path(__file__).resolve().parents[1]


def read(path):
    with (ROOT / path).open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, default=ROOT / "results/figures")
    out = p.parse_args().output
    out.mkdir(parents=True, exist_ok=True)
    fonts = {f.name for f in font_manager.fontManager.ttflist}
    font = next((s for s in ("Noto Sans CJK SC", "PingFang SC", "Microsoft YaHei") if s in fonts), "DejaVu Sans")
    plt.rcParams.update({"font.family": font, "font.size": 11, "axes.spines.top": False,
                         "axes.spines.right": False, "axes.axisbelow": True,
                         "axes.grid": True, "grid.alpha": .18, "figure.dpi": 130})

    def save(fig, name, note):
        fig.text(.02, .018, note, fontsize=9, color="#596575")
        fig.tight_layout(rect=(0, .06, 1, 1))
        for ext in ("png", "pdf"):
            fig.savefig(out / f"{name}.{ext}", dpi=220, facecolor="white")
        plt.close(fig)

    # Rebuild exact B graph from manifest and verify edge ordering/hash.
    manifest = json.loads((ROOT / "results/member_b/full/datasets.json").read_text())
    fig, ax = plt.subplots(figsize=(8, 4.5))
    for name, color in [("random_10000", BLUE), ("ba_10000", ORANGE)]:
        m = next(r for r in manifest if r["name"] == name)
        g = (nx.barabasi_albert_graph(m["nodes"], m["k"], seed=m["seed"]) if m["model"] == "ba"
             else nx.gnm_random_graph(m["nodes"], m["edges"], seed=m["seed"]))
        buf = io.StringIO()
        for u, v in g.edges():
            buf.write(f"{min(u,v)} {max(u,v)}\n")
        if hashlib.sha256(buf.getvalue().encode()).hexdigest() != m["sha256"]:
            raise ValueError(f"Graph reconstruction mismatch: {name}")
        d = np.sort([v for _, v in g.degree()])
        degrees = np.unique(d[d > 0])
        ax.step(degrees, (len(d)-np.searchsorted(d, degrees))/len(d), where="post",
                label=name.split("_")[0].upper(), color=color, linewidth=2)
    ax.set(xscale="log", yscale="log", xlabel="Degree k", ylabel="P(D ≥ k)", title="01  Degree distribution | Random vs BA")
    ax.legend(frameon=False)
    save(fig, "01_degree_ccdf", "B dataset manifest • 10,000 vertices / 49,975 edges each • SHA256 verified")

    g = read("results/graph_analysis.csv")
    fig, axes = plt.subplots(1, 2, figsize=(10, 4.5))
    labels = [r["dataset"].replace("_"," ").upper() for r in g]
    x = np.arange(len(g))
    axes[0].bar(x-.18, [int(r["candidate_wedges"]) for r in g], .36, label="Wedge", color=ORANGE)
    axes[0].bar(x+.18, [int(r["forward_wedges"]) for r in g], .36, label="Degree-oriented candidates", color=GREEN)
    axes[0].set(yscale="log", ylabel="Candidate count (log scale)", title="Candidate reduction")
    axes[0].legend(frameon=False, fontsize=9)
    axes[1].bar(x, [float(r["top_1pct_wedge_ratio"]) for r in g], color=[BLUE,ORANGE,BLUE,ORANGE])
    axes[1].yaxis.set_major_formatter(PercentFormatter(1))
    axes[1].set(ylim=(0,1), title="Top 1% contribution", ylabel="Share of Wedge candidates")
    for ax in axes:
        ax.set_xticks(x, labels, rotation=15)
    save(fig, "02_candidate_skew", "A graph_analysis.csv • Structural candidate counts, not measured Shuffle records")

    rows = read("results/partition_analysis.csv")
    fig, ax = plt.subplots(figsize=(8,4.5))
    for name, color, shift in [("random_10k",BLUE,-.18),("ba_10k",ORANGE,.18)]:
        r = sorted((r for r in rows if r["dataset"]==name),key=lambda r:int(r["partition_id"]))
        ax.bar(np.arange(len(r))+shift,[float(v["wedge_share"]) for v in r],.36,label=name,color=color)
    ax.axhline(1/8, linestyle="--",color=GRAY,label="Uniform share")
    ax.set(xlabel="Partition ID",ylabel="Share of candidate wedges",title="03  Unequal workload despite equal vertex counts",xticks=range(8))
    ax.yaxis.set_major_formatter(PercentFormatter(1))
    ax.legend(frameon=False)
    save(fig,"03_partition_load","A partition_analysis.csv • 1,250 vertices per partition • logical workload, not Spark task timing")

    rows = [r for r in read("results/spark_profile.csv") if r["stage_id"]=="4"]
    fig, axes = plt.subplots(1,2,figsize=(9,4.5))
    labels = [r["application"].split("-")[-1] for r in rows]
    x = np.arange(len(rows))
    axes[0].bar(x-.18,[float(r["median_duration_ms"]) for r in rows],.36,label="Median",color=BLUE)
    axes[0].bar(x+.18,[float(r["max_duration_ms"]) for r in rows],.36,label="Max",color=ORANGE)
    axes[0].set(ylabel="Task duration (ms)",title="Stage 4 duration")
    axes[0].legend(frameon=False)
    axes[1].bar(x,[int(r["shuffle_write_bytes"])/1e6 for r in rows],color=[BLUE,ORANGE])
    axes[1].set(ylabel="Shuffle write (MB)",title="Stage 4 shuffle write")
    for ax in axes: ax.set_xticks(x,labels)
    save(fig,"04_stage_profile","A spark_profile.csv • single profiling run • stage contains mixed task branches")

    rows = read("results/optimization/pilot/summary.csv")
    order = ["wedge","legacy","messages","partitioned","optimized"]
    rows = [next(r for r in rows if r["variant"]==v) for v in order]
    fig, axes = plt.subplots(1,2,figsize=(10,4.7))
    x = np.arange(len(rows))
    times = np.array([float(r["seconds"]) for r in rows])
    axes[0].bar(x,times,color=[GRAY,BLUE,GREEN,BLUE,GREEN],yerr=[times-np.array([float(r["min_seconds"]) for r in rows]),np.array([float(r["max_seconds"]) for r in rows])-times],capsize=3)
    axes[0].set(ylabel="Runtime (s)",title="Runtime (median and min–max)")
    axes[1].bar(x,[float(r["shuffle_write_bytes"])/1e6 for r in rows],color=[GRAY,BLUE,GREEN,BLUE,GREEN])
    axes[1].set(ylabel="Shuffle write (MB)",title="Shuffle cost")
    for ax in axes: ax.set_xticks(x,order,rotation=22)
    save(fig,"05_optimization","B pilot • BA10k • local[4], 4 partitions • 3 measured runs per variant")

    rows = read("results/optimization/scale/summary.csv")
    fig, ax = plt.subplots(figsize=(8,4.5))
    for variant,color in [("legacy",BLUE),("optimized",GREEN)]:
        r=sorted([r for r in rows if r["variant"]==variant and r["dataset"].startswith("ba_")],key=lambda r:int(r["dataset"].split("_")[-1]))
        ax.plot([int(r["dataset"].split("_")[-1])/1000 for r in r],[float(r["seconds"]) for r in r],marker="o",linewidth=2,color=color,label=variant)
    ax.set(xlabel="Vertices (thousands)",ylabel="Runtime (s)",title="06  BA graph scale-up")
    ax.legend(frameon=False)
    save(fig,"06_scale","B scale • local[4], 4 partitions • 3 measured runs • 200k vertices ≈ 1M edges")

    r=read("results/parallel/summary.csv")
    r=sorted(r,key=lambda row:int(row["cores"]))
    cores=[int(v["cores"]) for v in r]
    fig,axes=plt.subplots(2,2,figsize=(10,7))
    for ax,key,title,ylabel in zip(axes.flat,["seconds","parallel_speedup","parallel_efficiency","throughput_edges_per_second"],["Runtime","Speedup","Efficiency","Throughput"],["Seconds","Speedup","Efficiency","Edges/s"]):
        vals=[float(v[key]) for v in r]
        ax.plot(cores,vals,marker="o",color=GREEN,linewidth=2)
        if key=="parallel_speedup": ax.plot(cores,cores,"--",color=GRAY,label="Ideal"); ax.legend(frameon=False)
        if key=="parallel_efficiency": ax.set_ylim(0,1.1); ax.yaxis.set_major_formatter(PercentFormatter(1))
        ax.set(title=title,ylabel=ylabel,xlabel="Local cores",xticks=cores)
    save(fig,"07_parallel","Independent Linux run • BA100k • 8 partitions • 3 measured runs per core count")
    # Use actual B Task records; choose the largest-shuffle-write Wedge stage
    # independently for each repeat and graph, pooling only for descriptive display.
    stages=read("results/member_b/full/stages.csv")
    tasks=read("results/member_b/full/tasks.csv")
    fig,ax=plt.subplots(figsize=(8,4.5))
    groups=[]
    for config in ("c4-03-random_10000-wedge","c4-04-ba_10000-wedge"):
        vals=[]
        for repeat in range(3):
            run=f"measure:{config}:r{repeat}"
            stage=max((r for r in stages if r["run_id"]==run),key=lambda r:int(r["shuffle_write_bytes"]))
            vals.extend(float(t["duration_ms"]) for t in tasks if t["run_id"]==run and t["stage_id"]==stage["stage_id"] and t["stage_attempt"]==stage["stage_attempt"] and t["success"]=="True")
        groups.append(vals)
    ax.boxplot(groups,positions=[1,2],widths=.35,showfliers=False)
    rng=np.random.default_rng(42)
    for i,(vals,color) in enumerate(zip(groups,[BLUE,ORANGE]),1):
        ax.scatter(i+rng.uniform(-.13,.13,len(vals)),vals,s=22,alpha=.65,color=color)
    ax.set(xticks=[1,2],xticklabels=["Random 10k","BA 10k"],ylabel="Task duration (ms)",title="08  Task duration in the largest-shuffle-write stage")
    save(fig,"08_task_distribution","B original • local[4], 8 partitions • 3 runs per graph • mixed stage branches")
    print(f"Generated 8 charts in PNG and PDF: {out}")


if __name__ == "__main__":
    main()
