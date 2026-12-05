"""成员 B 完整实验：统一输入、预热、重复测量、消融、并行度和分区。

仅小/中图基线在 Driver 读文件（默认最多 200000 条原始边）；
分布式算法从 textFile 读取、清洗，算法内部不 collect 图或度数表。
"""

import argparse
import csv
import hashlib
import json
import os
import platform
import random
import subprocess
import sys
from collections import Counter
from dataclasses import asdict, replace
from datetime import datetime, timezone
from pathlib import Path
from statistics import median
from time import perf_counter

from pyspark import SparkConf, SparkContext, StorageLevel
from pyspark.rdd import portable_hash

from experiments.member_b_metrics import parse_event_log
from src.forward import ForwardPlan
from src.optimization import ForwardOptions, make_requests
from src.preprocess import parse_record, read_edges
from src.serial import build_adjacency, count_triangles as serial_count
from src.wedge import count_triangles as wedge_count


def write_csv(path, rows):
    if not rows:
        return
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def local_reference(path, repeats, max_edges):
    records, statuses = [], Counter()
    with open(path, encoding="utf-8") as stream:
        for line in stream:
            status, edge = parse_record(line)
            statuses[status] += 1
            if status == "edge":
                records.append(edge)
                if len(records) > max_edges:
                    raise ValueError(f"Serial reference exceeds --max-reference-edges={max_edges}")
    edges = sorted(set(records))
    times = []
    serial_count(build_adjacency(edges))  # 串行同样预热
    for _ in range(repeats):
        start = perf_counter()
        triangles = serial_count(build_adjacency(edges))
        times.append(perf_counter() - start)
    adj = build_adjacency(edges)
    degrees = {v: len(ns) for v, ns in adj.items()}
    wedges = [d * (d - 1) // 2 for d in degrees.values()]
    total = sum(wedges)
    k = max(1, (len(adj) + 99) // 100)
    stats = dict(vertices=len(adj), edges=len(edges), triangles=triangles,
                 serial_seconds=median(times), serial_samples=json.dumps(times),
                 raw_edge_records=statuses["edge"], self_loops=statuses["self_loop"],
                 ignored_records=statuses["ignored"], duplicate_edges=len(records) - len(edges),
                 max_degree=max(degrees.values(), default=0), wedge_candidates=total,
                 top_1pct_wedge_share=sum(sorted(wedges, reverse=True)[:k]) / total if total else 0)
    return edges, adj, stats


def logical_workload(adj, options):
    """小图离线精确统计逻辑中间量；不是 Spark Shuffle 字节或运行时间。

    根据与 join 相同的 portable_hash 模拟求交分区，用于解释任务倾斜。
    实际 task 耗时与字节量另由 Event Log 获取。
    """
    rank = {u: (len(ns), u) if options.ordering == "degree" else (0, u)
            for u, ns in adj.items()}
    forward = {u: tuple(sorted((v for v in ns if rank[u] < rank[v]), key=rank.get))
               for u, ns in adj.items()}
    forward = {u: ns for u, ns in forward.items() if ns}
    loads = [0] * options.partitions
    records = probes = matched_records = 0
    for row in forward.items():
        for key, ns in make_requests(row, options):
            records += 1
            probes += len(ns)
            target = key[0] if options.skew else key
            if target in forward:
                loads[portable_hash(key) % options.partitions] += len(ns)
                matched_records += 1
    wedges = sum(len(ns) * (len(ns) - 1) // 2 for ns in forward.values())
    avg = sum(loads) / len(loads)
    return dict(forward_wedges=wedges, request_records=records, probe_entries=probes,
                matched_requests=matched_records, target_records=len(forward) * (
                    options.salts if options.skew else 1),
                max_forward_degree=max(map(len, forward.values()), default=0),
                probe_partition_max_mean=max(loads) / avg if avg else 0,
                partition_probe_entries=json.dumps(loads))


def configurations(names, smoke=False):
    # 固定历史实验所用实现；新的优化实验使用 benchmark_optimization。
    base = ForwardOptions(partitions=8, construction="joins", reuse_partitioner=False)
    jobs = []
    for name in names:
        if name != "hotspot":
            jobs.extend([(name, "wedge", 4, base), (name, "forward", 4, base)])
    if smoke:
        return jobs[:2]
    if "ba_10000" in names:
        for opt in [replace(base, ordering="id"), replace(base, trim=False),
                    replace(base, cache=False), replace(base, skew=True, chunk_size=32)]:
            jobs.append(("ba_10000", "forward", 4, opt))
        for partitions in [2, 4, 16]:
            jobs.append(("ba_10000", "forward", 4, replace(base, partitions=partitions)))
        for cores in [1, 2]:
            for algorithm in ["wedge", "forward"]:
                jobs.append(("ba_10000", algorithm, cores, base))
    if "hotspot" in names:
        for skew in [False, True]:
            jobs.append(("hotspot", "forward", 4,
                         replace(base, skew=skew, chunk_size=32)))
    return jobs


def run_suite(args):
    if args.repeats < 1:
        raise ValueError("repeats must be positive")
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    if (output / "runs.csv").exists() or (output / "timings.json").exists():
        raise ValueError("Use a new output directory to preserve existing measurements")
    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    jobs = configurations([r["name"] for r in manifest], args.smoke)
    needed = {job[0] for job in jobs}
    sources = {row["name"]: row for row in manifest if row["name"] in needed}
    references, graph_rows = {}, []
    for name, source in sources.items():
        path = Path(source["path"])
        if hashlib.sha256(path.read_bytes()).hexdigest() != source["sha256"]:
            raise ValueError(f"Dataset checksum mismatch: {path}")
        edges, adj, stats = local_reference(path, args.repeats, args.max_reference_edges)
        if "expected_triangles" in source and stats["triangles"] != source["expected_triangles"]:
            raise ValueError(f"Reference mismatch: {name}")
        references[name] = (adj, stats)
        graph_rows.append(dict(dataset=name, **stats))
    write_csv(output / "graphs.csv", graph_rows)
    (output / "datasets.json").write_text(json.dumps(list(sources.values()), indent=2) + "\n")
    env = dict(python=sys.version, platform=platform.platform(), cpu_count=os.cpu_count(),
               java=subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.strip(),
               repeats=args.repeats, warmups=1, seed=20261205,
               started_utc=datetime.now(timezone.utc).isoformat(),
               timing_scope="clean cached input -> degree/orientation/intersection/count; cache cleanup excluded",
               input_preprocessing="separately timed; excluded identically for both algorithms",
               spark_mode="local threads; not a multi-machine executor experiment")
    env["source_sha256"] = {str(p): hashlib.sha256(p.read_bytes()).hexdigest()
                            for folder in ["src", "experiments"]
                            for p in sorted(Path(folder).glob("*.py"))}
    (output / "environment.json").write_text(json.dumps(env, indent=2) + "\n")
    rows, preprocessing = [], []
    task_rows, stage_rows, workload_rows = [], [], []
    for cores in sorted({job[2] for job in jobs}):
        log_dir = (output / "event_logs" / f"cores_{cores}").resolve()
        log_dir.mkdir(parents=True, exist_ok=True)
        conf = (SparkConf().setAppName(f"MemberB-{cores}").setMaster(f"local[{cores}]")
                .set("spark.ui.enabled", "false").set("spark.ui.showConsoleProgress", "false")
                .set("spark.eventLog.enabled", "true").set("spark.eventLog.compress", "false")
                .set("spark.eventLog.rolling.enabled", "false")
                .set("spark.eventLog.dir", log_dir.as_uri())
                .set("spark.default.parallelism", "8"))
        sc = SparkContext(conf=conf)
        sc.setLogLevel("ERROR")
        env["spark_version"] = sc.version
        inputs = {}
        try:
            selected = [job for job in jobs if job[2] == cores]
            random.Random(20261205 + cores).shuffle(selected)
            for index, (name, algorithm, _, opt) in enumerate(selected):
                config_id = f"c{cores}-{index:02d}-{name}-{algorithm}"
                key = (name, opt.partitions)
                if key not in inputs:
                    sc.setJobGroup("prepare:" + config_id, "Clean and materialize input")
                    start = perf_counter()
                    rdd = read_edges(sc, sources[name]["path"], opt.partitions).persist(
                        StorageLevel.MEMORY_AND_DISK)
                    count = rdd.count()
                    if count != references[name][1]["edges"]:
                        raise AssertionError("Distributed preprocessing disagrees with reference")
                    inputs[key] = rdd
                    preprocessing.append(dict(dataset=name, cores=cores, partitions=opt.partitions,
                                              edges=count, seconds=perf_counter() - start))
                edges = inputs[key]
                expected = references[name][1]["triangles"]
                workload = logical_workload(references[name][0], opt) if algorithm == "forward" else {
                    field: "" for field in logical_workload({}, opt)}
                workload_rows.append(dict(config_id=config_id, dataset=name, algorithm=algorithm,
                                          cores=cores, **asdict(opt), **workload))
                # 每个配置单独预热；每轮重建 ForwardPlan，避免跨轮热邻接表偏差。
                for repeat in range(-1, args.repeats):
                    run_id = f"{'warmup' if repeat < 0 else 'measure'}:{config_id}:r{repeat}"
                    sc.setJobGroup(run_id, f"{algorithm} {name} repeat={repeat}")
                    start = perf_counter()
                    if algorithm == "wedge":
                        result = wedge_count(edges)
                        seconds = perf_counter() - start
                    else:
                        with ForwardPlan(edges, opt) as plan:
                            result = plan.count()
                            seconds = perf_counter() - start
                    if result != expected:
                        raise AssertionError(f"{config_id}: got {result}, expected {expected}")
                    if repeat >= 0:
                        row = dict(run_id=run_id, config_id=config_id, dataset=name,
                                   algorithm=algorithm, cores=cores, **asdict(opt), repeat=repeat,
                                   triangles=result, seconds=seconds,
                                   serial_seconds=references[name][1]["serial_seconds"])
                        rows.append(row)
                        (output / "timings.json").write_text(json.dumps(rows, indent=2) + "\n")
                    print(f"{run_id}: triangles={result}, seconds={seconds:.4f}", flush=True)
        finally:
            for rdd in inputs.values():
                rdd.unpersist(blocking=True)
            sc.stop()
        summaries = {}
        for path in log_dir.iterdir():
            if path.is_file() and not path.name.startswith(".") and not path.name.endswith(".inprogress"):
                metrics, tasks, stages = parse_event_log(path)
                summaries.update(metrics)
                task_rows.extend(tasks)
                stage_rows.extend(stages)
        for row in rows:
            if row["cores"] == cores:
                if row["run_id"] not in summaries:
                    raise AssertionError(f"Missing event metrics: {row['run_id']}")
                row.update(summaries[row["run_id"]])
        # 只写已收集完 Event Log 的记录，便于长实验中断后检查。
        write_csv(output / "runs.csv", [row for row in rows if "app_id" in row])
        write_csv(output / "tasks.csv", task_rows)
        write_csv(output / "stages.csv", stage_rows)
    write_csv(output / "workloads.csv", workload_rows)
    write_csv(output / "preprocessing.csv", preprocessing)
    env["completed_utc"] = datetime.now(timezone.utc).isoformat()
    env["configurations"] = len(jobs)
    env["measured_runs"] = len(rows)
    (output / "environment.json").write_text(json.dumps(env, indent=2) + "\n")
    print(f"Complete: {len(jobs)} configurations, {len(rows)} measurements, {output}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", default="results/member_b/datasets.json")
    parser.add_argument("--output", default="results/member_b/run_" + datetime.now().strftime("%Y%m%d_%H%M%S"))
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--max-reference-edges", type=int, default=200000)
    parser.add_argument("--smoke", action="store_true")
    args = parser.parse_args()
    run_suite(args)


if __name__ == "__main__":
    main()
