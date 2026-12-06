"""统一 Serial / Wedge / Forward 入口，复用现有算法与清洗契约。

输出 JSON；算法时间包括必要的邻接表构建，不包括输入清洗、预热和缓存释放。
serial/all 仅接受 Driver 可访问的本地文件或 Spark part-* 目录，并限制原始有效边数。
"""

import argparse
import gzip
import json
from dataclasses import asdict
from pathlib import Path
from statistics import median
from time import perf_counter

from src.optimization import ForwardOptions
from src.preprocess import parse_record
from src.serial import build_adjacency, count_triangles as serial_count


VARIANTS = {
    "legacy": ("joins", False),
    "messages": ("messages", False),
    "partitioned": ("joins", True),
    "optimized": ("messages", True),
}


def positive(value):
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError("must be positive")
    return number


def nonnegative(value):
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("must be nonnegative")
    return number


def parser():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--algorithm", choices=["serial", "wedge", "forward", "all"], default="forward")
    p.add_argument("--input", required=True, help="Edge-list file/directory; Spark also accepts Hadoop URIs")
    p.add_argument("--master", help="Spark master; otherwise honor spark-submit, then fall back to local[2]")
    p.add_argument("--partitions", type=positive, default=8)
    p.add_argument("--repeats", type=positive, default=3)
    p.add_argument("--warmups", type=nonnegative, default=1)
    p.add_argument("--invalid", choices=["error", "skip"], default="error")
    p.add_argument("--variant", choices=list(VARIANTS), default=None, help="Forward preset; default optimized")
    p.add_argument("--ordering", choices=["degree", "id"], default="degree")
    p.add_argument("--construction", choices=["messages", "joins"], default=None)
    p.add_argument("--no-reuse-partitioner", action="store_true")
    p.add_argument("--no-trim", action="store_true")
    p.add_argument("--no-cache", action="store_true")
    p.add_argument("--skew", action="store_true")
    p.add_argument("--salts", type=positive, default=4)
    p.add_argument("--chunk-size", type=positive, default=256)
    p.add_argument("--diagnostics", action="store_true", help="Forward sizes, measured outside algorithm timing")
    p.add_argument("--max-serial-edges", type=positive, default=200000,
                   help="Cap valid raw records before deduplication for serial/all")
    p.add_argument("--expected-triangles", type=nonnegative)
    p.add_argument("--output", type=Path, help="Write a new UTF-8 JSON file; refuse to overwrite")
    return p


def options_from_args(args):
    if args.variant is not None and (args.construction is not None or args.no_reuse_partitioner):
        raise ValueError("--variant cannot be combined with --construction/--no-reuse-partitioner")
    construction, reuse = VARIANTS[args.variant or "optimized"]
    return ForwardOptions(partitions=args.partitions, ordering=args.ordering,
                          construction=args.construction or construction,
                          reuse_partitioner=reuse and not args.no_reuse_partitioner,
                          trim=not args.no_trim, cache=not args.no_cache,
                          skew=args.skew, salts=args.salts, chunk_size=args.chunk_size)


def local_files(value):
    if "://" in value:
        raise ValueError("serial/all requires a local path, not a Hadoop URI")
    path = Path(value)
    if path.is_file():
        return [path]
    if path.is_dir():
        files = sorted(p for p in path.iterdir() if p.is_file() and not p.name.startswith((".", "_")))
        if files:
            return files
    raise ValueError(f"No readable edge-list files at {value}")


def load_serial(value, invalid, limit):
    """与 Spark 相同的解析/规范化规则；在去重前限制记录数，避免重复输入绕过上限。"""
    edges, records = set(), 0
    for path in local_files(value):
        opener = gzip.open if path.suffix == ".gz" else open
        with opener(path, "rt", encoding="utf-8-sig") as stream:
            for number, line in enumerate(stream, 1):
                try:
                    status, edge = parse_record(line, invalid)
                except ValueError as exc:
                    raise ValueError(f"{path}:{number}: {exc}") from exc
                if status == "edge":
                    records += 1
                    if records > limit:
                        raise ValueError(f"serial/all exceeds --max-serial-edges={limit}")
                    edges.add(edge)
    return sorted(edges)


def measure(operation, repeats, warmups, edge_count, expected=None):
    samples = []
    reference = expected
    for repeat in range(-warmups, repeats):
        triangles, elapsed = operation()
        if reference is None:
            reference = triangles
        if triangles != reference:
            raise ValueError(f"Triangle count mismatch: got {triangles}, expected {reference}")
        if repeat >= 0:
            samples.append(elapsed)
    seconds = median(samples)
    return dict(triangles=reference, repeats=repeats, warmups=warmups,
                seconds=seconds, min_seconds=min(samples), max_seconds=max(samples), samples_seconds=samples,
                throughput_edges_per_second=edge_count / seconds,
                serial_speedup=None, parallel_speedup=None, parallel_efficiency=None)


def run(args):
    options = options_from_args(args)
    if args.output is not None and args.output.exists():
        raise ValueError(f"Output already exists: {args.output}")
    result = dict(schema_version=1, input=args.input, algorithm=args.algorithm,
                  invalid_policy=args.invalid, timing_scope="algorithm from cleaned input; excludes warmup and cache release",
                  parallel_metrics_note="null: use benchmark_parallel for a matched local[1] baseline",
                  forward_options=asdict(options) if args.algorithm in ("forward", "all") else None,
                  results=[])
    expected = args.expected_triangles
    reference_edges = reference_vertices = None
    if args.algorithm in ("serial", "all"):
        start = perf_counter()
        edges = load_serial(args.input, args.invalid, args.max_serial_edges)
        reference_edges = len(edges)
        reference_vertices = len({v for e in edges for v in e})
        result["serial_preprocessing_seconds"] = perf_counter() - start

        def serial_operation():
            start = perf_counter()
            count = serial_count(build_adjacency(edges))
            return count, perf_counter() - start

        row = measure(serial_operation, args.repeats, args.warmups, len(edges), expected)
        row.update(algorithm="serial", master=None, partitions=0, edges=reference_edges, vertices=reference_vertices,
                   serial_speedup=1.0)
        result["results"].append(row)
        expected = row["triangles"]
        del edges
    if args.algorithm != "serial":
        # 串行入口和 --help 不需要安装/启动 Spark。
        from pyspark import SparkConf, SparkContext, StorageLevel
        from src.forward import ForwardPlan
        from src.preprocess import read_edges
        from src.wedge import count_triangles as wedge_count
        # SparkConf 在 JVM 尚未连接时仅有 Python 本地配置，读不到
        # spark-submit 的系统属性。先连接 gateway，再判断是否需要默认 master。
        SparkContext._ensure_initialized()
        conf = SparkConf().setAppName("TriangleCountingCLI")
        if args.master:
            conf.setMaster(args.master)
        elif not conf.contains("spark.master"):
            conf.setMaster("local[2]")
        with SparkContext(conf=conf) as sc:
            sc.setLogLevel("ERROR")
            edges = read_edges(sc, args.input, args.partitions, args.invalid).persist(StorageLevel.MEMORY_AND_DISK)
            try:
                start = perf_counter()
                edge_count = edges.count()
                result["spark_preprocessing_seconds"] = perf_counter() - start
                # 节点规模统计是额外 action，单独计时，避免混入算法时间。
                start = perf_counter()
                vertices = edges.flatMap(lambda e: e).distinct(args.partitions).count()
                result["graph_statistics_seconds"] = perf_counter() - start
                if reference_edges is not None and (edge_count, vertices) != (reference_edges, reference_vertices):
                    raise ValueError("Serial and Spark preprocessing disagree")
                algorithms = ["wedge", "forward"] if args.algorithm == "all" else [args.algorithm]
                for algorithm in algorithms:
                    def operation():
                        start = perf_counter()
                        if algorithm == "wedge":
                            count = wedge_count(edges, args.partitions)
                            return count, perf_counter() - start
                        with ForwardPlan(edges, options) as plan:
                            count = plan.count()
                            elapsed = perf_counter() - start
                        return count, elapsed
                    row = measure(operation, args.repeats, args.warmups, edge_count, expected)
                    row.update(algorithm=algorithm, master=sc.master, partitions=args.partitions,
                               edges=edge_count, vertices=vertices)
                    result["results"].append(row)
                if args.diagnostics and "forward" in algorithms:
                    start = perf_counter()
                    with ForwardPlan(edges, options) as plan:
                        result["forward_diagnostics"] = plan.diagnostics()
                    result["diagnostics_seconds"] = perf_counter() - start
                result["spark_version"] = sc.version
            finally:
                edges.unpersist(blocking=True)
    if args.algorithm == "all":
        baseline = result["results"][0]["seconds"]
        for row in result["results"]:
            row["serial_speedup"] = baseline / row["seconds"]
    if args.output is not None:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf-8") as stream:
            json.dump(result, stream, ensure_ascii=False, indent=2, allow_nan=False)
            stream.write("\n")
    return result


def main(argv=None):
    p = parser()
    args = p.parse_args(argv)
    try:
        result = run(args)
    except (ValueError, OSError) as exc:
        p.error(str(exc))
    print(json.dumps(result, ensure_ascii=False, indent=2, allow_nan=False))
