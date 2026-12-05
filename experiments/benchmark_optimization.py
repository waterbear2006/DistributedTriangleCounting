"""新旧 Forward 与 Wedge 的配对实验；只保存数据，不生成报告。

每个配置先预热，随后每轮随机交错配置，避免连续跑同一配置的时间漂移。
所有算法使用相同的已清洗输入、核数和显式分区数；内部缓存每轮重建。
"""

import argparse
import hashlib
import json
import os
import platform
import random
import sys
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from time import perf_counter
from zipfile import ZipFile

from pyspark import SparkConf, SparkContext, StorageLevel

from experiments.member_b_metrics import parse_event_log
from experiments.run_member_b import local_reference, write_csv
from src.forward import ForwardPlan
from src.optimization import ForwardOptions
from src.preprocess import read_edges
from src.wedge import count_triangles as wedge_count


VARIANTS = {
    "legacy": dict(construction="joins", reuse_partitioner=False),
    "messages": dict(construction="messages", reuse_partitioner=False),
    "partitioned": dict(construction="joins", reuse_partitioner=True),
    "optimized": dict(construction="messages", reuse_partitioner=True),
}


def execute(edges, variant, partitions):
    start = perf_counter()
    if variant == "wedge":
        count = wedge_count(edges, partitions)
        return count, perf_counter() - start
    opt = ForwardOptions(partitions=partitions, **VARIANTS[variant])
    with ForwardPlan(edges, opt) as plan:
        count = plan.count()
        elapsed = perf_counter() - start
    return count, elapsed  # 内部缓存释放不计时，但开始下一次之前完成


def summarize(rows):
    groups = {}
    for row in rows:
        groups.setdefault(row["config_id"], []).append(row)
    summaries = []
    for config, values in groups.items():
        first = values[0]
        summary = {k: first[k] for k in ["config_id", "dataset", "variant", "cores", "partitions", "triangles"]}
        times = [r["seconds"] for r in values]
        summary.update(repeats=len(values), seconds=median(times), min_seconds=min(times), max_seconds=max(times))
        for field in ["shuffle_read_bytes", "shuffle_write_bytes", "task_count", "stage_count", "max_stage_skew"]:
            summary[field] = median(r[field] for r in values)
        summary["failed_tasks"] = sum(r["failed_tasks"] for r in values)
        summary["retried_stages"] = sum(r["retried_stages"] for r in values)
        summaries.append(summary)
    for summary in summaries:
        key = (summary["dataset"], summary["cores"], summary["partitions"])
        for variant in ["legacy", "wedge"]:
            base = next((r for r in summaries if r["variant"] == variant and
                         (r["dataset"], r["cores"], r["partitions"]) == key), None)
            summary[f"speedup_vs_{variant}"] = base["seconds"] / summary["seconds"] if base else ""
    return sorted(summaries, key=lambda r: (r["dataset"], r["partitions"], r["variant"]))


def run(args):
    if min(args.partitions + [args.cores, args.repeats, args.max_reference_edges]) < 1:
        raise ValueError("cores, partitions, repeats, reference edge limit must be positive")
    output = Path(args.output)
    if output.exists() and any(output.iterdir()):
        raise ValueError("Choose an empty output directory; existing results are never overwritten")
    output.mkdir(parents=True, exist_ok=True)
    sources = json.loads(Path(args.manifest).read_text())
    if args.datasets:
        unknown = set(args.datasets) - {s["name"] for s in sources}
        if unknown:
            raise ValueError(f"Unknown datasets: {unknown}")
        sources = [s for s in sources if s["name"] in args.datasets]
    (output / "datasets.json").write_text(json.dumps(sources, indent=2) + "\n")
    source_hashes = {}
    with ZipFile(output / "source.zip", "w") as archive:
        for folder in ["src", "experiments"]:
            for path in sorted(Path(folder).glob("*.py")):
                archive.write(path, path.as_posix())
                source_hashes[str(path)] = hashlib.sha256(path.read_bytes()).hexdigest()
    environment = dict(started_utc=datetime.now(timezone.utc).isoformat(),
                       python=sys.version, platform=platform.platform(), cpu_count=os.cpu_count(),
                       master=f"local[{args.cores}]", repeats=args.repeats, warmups=1,
                       partitions=args.partitions, variants=args.variants,
                       variant_options=VARIANTS, source_sha256=source_hashes,
                       seed=20261206, timing="clean cached input to count; plan construction included; cache release excluded")
    (output / "environment.json").write_text(json.dumps(environment, indent=2) + "\n")
    log_dir = (output / "event_logs").resolve()
    log_dir.mkdir()
    conf = (SparkConf().setAppName("ForwardOptimization").setMaster(f"local[{args.cores}]")
            .set("spark.ui.enabled", "false").set("spark.ui.showConsoleProgress", "false")
            .set("spark.eventLog.enabled", "true").set("spark.eventLog.compress", "false")
            .set("spark.eventLog.rolling.enabled", "false").set("spark.eventLog.dir", log_dir.as_uri()))
    sc = SparkContext(conf=conf)
    sc.setLogLevel("ERROR")
    environment["spark_version"] = sc.version
    rows, graph_rows, preprocessing = [], [], []
    rng = random.Random(20261206)
    try:
        for source in sources:
            name = source["name"]
            if hashlib.sha256(Path(source["path"]).read_bytes()).hexdigest() != source["sha256"]:
                raise ValueError(f"Dataset checksum mismatch: {name}")
            print(f"Reference: {name}", flush=True)
            local_edges, adj, stats = local_reference(source["path"], args.repeats, args.max_reference_edges)
            if source.get("expected_triangles", stats["triangles"]) != stats["triangles"]:
                raise AssertionError(f"Known triangle count mismatch: {name}")
            degrees = {u: len(ns) for u, ns in adj.items()}
            forward_degrees = [sum((degrees[u], u) < (degrees[v], v) for v in ns) for u, ns in adj.items()]
            stats["forward_candidates"] = sum(d * (d - 1) // 2 for d in forward_degrees)
            stats["max_forward_degree"] = max(forward_degrees, default=0)
            graph_rows.append(dict(dataset=name, **stats))
            del local_edges, adj, degrees, forward_degrees
            write_csv(output / "graphs.csv", graph_rows)
            for partitions in args.partitions:
                sc.setJobGroup(f"prepare:{name}:p{partitions}", "Clean input")
                start = perf_counter()
                edges = read_edges(sc, source["path"], partitions).persist(StorageLevel.MEMORY_AND_DISK)
                try:
                    assert edges.count() == stats["edges"]
                    preprocessing.append(dict(dataset=name, partitions=partitions, seconds=perf_counter() - start))
                    for repeat in range(-1, args.repeats):
                        variants = list(args.variants)
                        rng.shuffle(variants)
                        for variant in variants:
                            config = f"{name}-p{partitions}-{variant}"
                            run_id = f"{'warmup' if repeat < 0 else 'measure'}:{config}:r{repeat}"
                            sc.setJobGroup(run_id, config)
                            count, seconds = execute(edges, variant, partitions)
                            if count != stats["triangles"]:
                                raise AssertionError(f"{run_id}: {count} != {stats['triangles']}")
                            print(f"{run_id}: triangles={count}, seconds={seconds:.4f}", flush=True)
                            if repeat >= 0:
                                rows.append(dict(run_id=run_id, config_id=config, dataset=name,
                                                 variant=variant, cores=args.cores, partitions=partitions,
                                                 repeat=repeat, triangles=count, seconds=seconds))
                                (output / "timings.json").write_text(json.dumps(rows, indent=2) + "\n")
                finally:
                    edges.unpersist(blocking=True)
    finally:
        sc.stop()
    metrics, tasks, stages = {}, [], []
    for path in log_dir.iterdir():
        if path.is_file() and not path.name.startswith(".") and not path.name.endswith(".inprogress"):
            result, task_rows, stage_rows = parse_event_log(path)
            metrics.update(result)
            tasks.extend(task_rows)
            stages.extend(stage_rows)
    for row in rows:
        row.update(metrics[row["run_id"]])
    summary = summarize(rows)
    write_csv(output / "runs.csv", rows)
    write_csv(output / "summary.csv", summary)
    write_csv(output / "tasks.csv", tasks)
    write_csv(output / "stages.csv", stages)
    write_csv(output / "preprocessing.csv", preprocessing)
    environment.update(completed_utc=datetime.now(timezone.utc).isoformat(),
                       measured_runs=len(rows), configurations=len(summary))
    (output / "environment.json").write_text(json.dumps(environment, indent=2) + "\n")
    print(f"Complete: {len(summary)} configurations, {len(rows)} measured runs; {output}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", default="results/optimization/datasets.json")
    parser.add_argument("--datasets", nargs="+")
    parser.add_argument("--variants", nargs="+", choices=["wedge", *VARIANTS],
                        default=["wedge", "legacy", "optimized"])
    parser.add_argument("--partitions", nargs="+", type=int, default=[4])
    parser.add_argument("--cores", type=int, default=4)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--max-reference-edges", type=int, default=2100000)
    parser.add_argument("--output", required=True)
    run(parser.parse_args())


if __name__ == "__main__":
    main()
