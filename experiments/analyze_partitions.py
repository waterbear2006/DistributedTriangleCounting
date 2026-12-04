
import argparse
import csv

from pathlib import Path
from statistics import mean, pstdev

from pyspark import SparkConf, SparkContext

from src.wedge import build_adjacency


def analyze_partition(index, iterator):
    """统计单个邻接表 Partition 的计算负载。"""

    node_count = 0
    degree_sum = 0
    max_degree = 0
    wedge_count = 0

    for node, neighbors in iterator:

        degree = len(neighbors)

        node_count += 1
        degree_sum += degree

        max_degree = max(max_degree, degree)

        wedge_count += degree * (degree - 1) // 2

    yield {
        "partition_id": index,
        "node_count": node_count,
        "degree_sum": degree_sum,
        "max_degree": max_degree,
        "candidate_wedges": wedge_count
    }


def summarize(values):
    """统计分区之间的负载差异。"""

    avg = mean(values)
    std = pstdev(values)

    return {
        "total": sum(values),
        "mean": avg,
        "min": min(values),
        "max": max(values),
        "std": std,
        "cv": std / avg if avg else 0,
        "max_mean_ratio":
            max(values) / avg if avg else 0
    }


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--input", nargs="+", required=True
    )

    parser.add_argument(
        "--cores", type=int, default=4
    )

    parser.add_argument(
        "--partitions", type=int, default=8
    )

    parser.add_argument(
        "--output",
        default="results/partition_analysis.csv"
    )

    args = parser.parse_args()

    conf = (
        SparkConf()
        .setAppName("PartitionWorkloadAnalysis")
        .setMaster(f"local[{args.cores}]")
    )

    sc = SparkContext(conf=conf)
    sc.setLogLevel("ERROR")

    results = []

    try:

        for path in args.input:

            dataset = Path(path).stem

            edges = (
                sc.textFile(path)
                .filter(
                    lambda line:
                        line.strip()
                        and not line.strip().startswith("#")
                )
                .map(
                    lambda line:
                        tuple(map(int, line.split()))
                )
                .repartition(args.partitions)
                .cache()
            )

            try:

                edges.count()

                # 复用原始 Wedge 算法的邻接表构建逻辑
                adjacency = build_adjacency(edges)

                # 统计每个邻接表 Partition
                rows = (
                    adjacency
                    .mapPartitionsWithIndex(
                        analyze_partition
                    )
                    .collect()
                )

                rows.sort(
                    key=lambda row: row["partition_id"]
                )

                total_wedges = sum(
                    row["candidate_wedges"]
                    for row in rows
                )

                print(f"\nDataset: {dataset}")
                print(
                    "Adjacency Partitions:",
                    adjacency.getNumPartitions()
                )

                for row in rows:

                    share = (
                        row["candidate_wedges"] / total_wedges
                        if total_wedges else 0
                    )

                    results.append({
                        "dataset": dataset,
                        **row,
                        "wedge_share": share
                    })

                    print(
                        f"P{row['partition_id']}: "
                        f"nodes={row['node_count']}, "
                        f"wedges={row['candidate_wedges']}, "
                        f"share={share:.2%}"
                    )

                # 比较节点数量与实际计算量的均衡程度
                for field in [
                    "node_count",
                    "degree_sum",
                    "candidate_wedges"
                ]:

                    values = [
                        row[field] for row in rows
                    ]

                    stats = summarize(values)

                    print(f"\n{field}:")

                    for key, value in stats.items():
                        print(f"  {key}: {value:.4f}")

            finally:
                edges.unpersist()

    finally:
        sc.stop()

    output = Path(args.output)
    output.parent.mkdir(
        parents=True, exist_ok=True
    )

    with open(
        output,
        "w",
        newline="",
        encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(results[0].keys())
        )

        writer.writeheader()
        writer.writerows(results)

    print(f"\nResults saved to: {output}")


if __name__ == "__main__":
    main()
