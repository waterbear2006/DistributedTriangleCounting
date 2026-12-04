
import argparse
import csv
from pathlib import Path
from statistics import median
from time import perf_counter

from pyspark import SparkConf, SparkContext

from src.serial import build_adjacency
from src.serial import count_triangles as serial_count
from src.wedge import count_triangles as spark_count


def load_edges(path):
    """临时读取已经完成清洗的边列表。"""
    edges = []

    with open(path, "r", encoding="utf-8") as file:
        for line in file:
            line = line.strip()

            if not line or line.startswith("#"):
                continue

            u, v = map(int, line.split())
            edges.append((u, v))

    return edges


def run_serial(edges, repeats):
    times = []

    for _ in range(repeats):
        start = perf_counter()

        adj = build_adjacency(edges)
        triangles = serial_count(adj)

        elapsed = perf_counter() - start
        times.append(elapsed)

    return triangles, median(times)


def run_spark(edges, cores, partitions, repeats):
    conf = (
        SparkConf()
        .setAppName(f"WedgeBenchmark-{cores}")
        .setMaster(f"local[{cores}]")
    )

    sc = SparkContext(conf=conf)
    sc.setLogLevel("ERROR")

    try:
        edge_rdd = sc.parallelize(edges, partitions)
        edge_rdd.cache()

        # 提前加载输入数据，不计入算法时间
        edge_rdd.count()

        # 预热：减少首次任务启动的影响
        spark_count(edge_rdd)

        times = []

        for _ in range(repeats):
            start = perf_counter()

            triangles = spark_count(edge_rdd)

            elapsed = perf_counter() - start
            times.append(elapsed)

        return triangles, median(times)

    finally:
        sc.stop()


def save_results(results, output):
    path = Path(output)
    path.parent.mkdir(parents=True, exist_ok=True)

    with open(path, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(results[0].keys())
        )

        writer.writeheader()
        writer.writerows(results)


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--input", required=True)
    parser.add_argument(
        "--cores", nargs="+", type=int,
        default=[1, 2, 4]
    )
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument(
        "--output",
        default="results/benchmark.csv"
    )

    args = parser.parse_args()

    if 1 not in args.cores:
        parser.error("--cores must include 1")

    if min(args.cores) < 1:
        parser.error("cores must be positive")

    if args.repeats < 1 or args.partitions < 1:
        parser.error("repeats and partitions must be positive")

    edges = load_edges(args.input)

    vertices = {v for edge in edges for v in edge}
    n = len(vertices)
    m = len(edges)

    print(f"Dataset: {args.input}")
    print(f"Vertices: {n}")
    print(f"Edges: {m}")

    results = []

    # 1. 单机基准实验
    triangles, serial_time = run_serial(
        edges, args.repeats
    )

    print(f"Serial: {serial_time:.6f}s")

    results.append({
        "dataset": args.input,
        "algorithm": "serial",
        "vertices": n,
        "edges": m,
        "cores": 1,
        "partitions": 0,
        "triangles": triangles,
        "runtime": serial_time,
        "serial_speedup": 1.0,
        "parallel_speedup": "",
        "efficiency": "",
        "throughput": m / serial_time
    })

    # 2. Spark 并行实验
    spark_baseline = None

    for cores in sorted(set(args.cores)):
        result, runtime = run_spark(
            edges,
            cores,
            args.partitions,
            args.repeats
        )

        # 验证算法正确性
        if result != triangles:
            raise ValueError(
                f"Incorrect triangle count: {result}"
            )

        if cores == 1:
            spark_baseline = runtime

        serial_speedup = serial_time / runtime
        parallel_speedup = spark_baseline / runtime
        efficiency = parallel_speedup / cores

        results.append({
            "dataset": args.input,
            "algorithm": "wedge",
            "vertices": n,
            "edges": m,
            "cores": cores,
            "partitions": args.partitions,
            "triangles": result,
            "runtime": runtime,
            "serial_speedup": serial_speedup,
            "parallel_speedup": parallel_speedup,
            "efficiency": efficiency,
            "throughput": m / runtime
        })

        print(
            f"Spark local[{cores}]: "
            f"{runtime:.6f}s, "
            f"speedup={parallel_speedup:.4f}, "
            f"efficiency={efficiency:.2%}"
        )

    # 3. 保存实验结果
    save_results(results, args.output)

    print(f"Results saved to: {args.output}")


if __name__ == "__main__":
    main()
