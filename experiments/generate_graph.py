
import argparse
from pathlib import Path

import networkx as nx


def generate_random_graph(n, m, seed=42):
    """生成具有指定节点数和边数的随机图。"""
    return nx.gnm_random_graph(n, m, seed=seed)


def generate_skewed_graph(n, k, seed=42):
    """生成具有度数倾斜特征的 BA 图。"""
    return nx.barabasi_albert_graph(n, k, seed=seed)


def save_graph(graph, path):
    """将图保存为边列表文件。"""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    with open(path, "w", encoding="utf-8") as file:
        for u, v in graph.edges():
            file.write(f"{min(u, v)} {max(u, v)}\n")


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--type", choices=["random", "ba"],
                        required=True)
    parser.add_argument("--nodes", type=int, required=True)
    parser.add_argument("--edges", type=int)
    parser.add_argument("--k", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", required=True)

    args = parser.parse_args()

    if args.type == "random":
        if args.edges is None:
            parser.error("--edges is required for random graphs")

        graph = generate_random_graph(
            args.nodes, args.edges, args.seed
        )
    else:
        graph = generate_skewed_graph(
            args.nodes, args.k, args.seed
        )

    save_graph(graph, args.output)

    degrees = [d for _, d in graph.degree()]

    print(f"Graph Type: {args.type}")
    print(f"Vertices: {graph.number_of_nodes()}")
    print(f"Edges: {graph.number_of_edges()}")
    print(f"Maximum Degree: {max(degrees, default=0)}")
    print(f"Average Degree: {sum(degrees) / len(degrees):.2f}")
    print(f"Output: {args.output}")


if __name__ == "__main__":
    main()
