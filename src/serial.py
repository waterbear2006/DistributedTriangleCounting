from collections import defaultdict
from itertools import combinations
from time import perf_counter


def build_adjacency(edges):
    """构建无向图的邻接表。"""
    adj = defaultdict(set)

    for u, v in edges:
        adj[u].add(v)
        adj[v].add(u)

    return adj


def count_triangles(adj):
    """使用 Wedge 算法统计三角形数量。"""
    count = 0

    for center, neighbors in adj.items():
        for u, v in combinations(neighbors, 2):
            if v in adj[u]:
                count += 1

    return count // 3



def main():
    """组织算法执行与性能统计。"""
    # 1. 准备测试数据
    edges = [
        (1, 2),
        (1, 3),
        (2, 3),
        (2, 4),
        (3, 4),
        (4, 5)
    ]

    # 2. 开始计时
    start = perf_counter()

    # 3. 构建邻接表
    adj = build_adjacency(edges)

    # 4. 统计三角形
    triangles = count_triangles(adj)

    # 5. 结束计时
    elapsed = perf_counter() - start

    # 6. 统计候选 Wedge 数量
    wedge_count = sum(
        len(neighbors) * (len(neighbors) - 1) // 2
        for neighbors in adj.values()
    )

    # 7. 输出实验结果
    print("Algorithm: Serial Wedge Counting")
    print(f"Vertices: {len(adj)}")
    print(f"Edges: {len(edges)}")
    print(f"Candidate Wedges: {wedge_count}")
    print(f"Triangles: {triangles}")
    print(f"Runtime: {elapsed:.6f} seconds")


if __name__ == "__main__":
    main()
