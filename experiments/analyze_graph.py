
import argparse
import csv
import math
from pathlib import Path
from statistics import mean, pstdev

from src.serial import build_adjacency
from experiments.benchmark import load_edges


def wedge_count(degree):
    """计算指定度数对应的候选 Wedge 数量。"""
    return degree * (degree - 1) // 2


def analyze_graph(edges):
    """统计图结构及理论计算负载。"""

    adj = build_adjacency(edges)

    degrees = {
        node: len(neighbors)
        for node, neighbors in adj.items()
    }

    n = len(degrees)
    m = len(edges)

    # 1. 节点度数统计
    degree_values = list(degrees.values())

    avg_degree = mean(degree_values) if n else 0
    std_degree = pstdev(degree_values) if n else 0
    max_degree = max(degree_values, default=0)

    # 2. 普通 Wedge 数量
    wedges = {
        node: wedge_count(degree)
        for node, degree in degrees.items()
    }

    total_wedges = sum(wedges.values())

    # 3. Top 1% 节点的计算量占比
    top_k = math.ceil(n * 0.01)

    top_wedges = sorted(
        wedges.values(),
        reverse=True
    )[:top_k]

    top_ratio = (
        sum(top_wedges) / total_wedges
        if total_wedges else 0
    )

    # 4. 估计 Forward Wedge 数量
    forward_wedges = 0

    for u, neighbors in adj.items():

        forward_degree = sum(
            1 for v in neighbors
            if (degrees[u], u) < (degrees[v], v)
        )

        forward_wedges += wedge_count(forward_degree)

    # 5. 理论候选数据减少比例
    reduction = (
        1 - forward_wedges / total_wedges
        if total_wedges else 0
    )

    return {
        "vertices": n,
        "edges": m,
        "avg_degree": avg_degree,
        "max_degree": max_degree,
        "std_degree": std_degree,
        "candidate_wedges": total_wedges,
        "top_1pct_wedge_ratio": top_ratio,
        "forward_wedges": forward_wedges,
        "wedge_reduction": reduction
    }


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--input",
        nargs="+",
        required=True
    )

    parser.add_argument(
        "--output",
        default="results/graph_analysis.csv"
    )

    args = parser.parse_args()

    results = []

    for path in args.input:
        edges = load_edges(path)
        stats = analyze_graph(edges)

        result = {
            "dataset": Path(path).stem,
            **stats
        }

        results.append(result)

        print(f"\nDataset: {path}")
        print("-" * 40)

        for key, value in stats.items():
            if key in (
                "top_1pct_wedge_ratio",
                "wedge_reduction"
            ):
                print(f"{key}: {value:.2%}")

            elif isinstance(value, float):
                print(f"{key}: {value:.4f}")

            else:
                print(f"{key}: {value}")

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)

    with open(
        output, "w", newline="", encoding="utf-8"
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
