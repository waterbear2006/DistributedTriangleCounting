from itertools import combinations
from time import perf_counter

from pyspark import SparkConf, SparkContext


def build_adjacency(edges, partitions=None):
    """构建分布式邻接表。"""
    return edges.flatMap(
        lambda e: [(e[0], e[1]), (e[1], e[0])]
    ).groupByKey(partitions)


def generate_wedges(record):
    """根据一个节点的邻居生成候选 Wedge。"""
    center, neighbors = record

    for u, v in combinations(neighbors, 2):
        yield ((min(u, v), max(u, v)), center)


def build_edge_keys(edges):
    """将原始边转换成用于 Join 的键值对。"""
    return edges.map(
        lambda e: ((min(e[0], e[1]), max(e[0], e[1])), 1)
    )


def count_triangles(edges, partitions=None):
    """使用分布式 Wedge 算法统计三角形数量。"""
    if partitions is not None and partitions < 1:
        raise ValueError("partitions must be positive")
    adjacency = build_adjacency(edges, partitions)

    wedges = adjacency.flatMap(generate_wedges)

    edge_keys = build_edge_keys(edges)

    closed_wedges = wedges.join(edge_keys, partitions)

    return closed_wedges.count() // 3


def main():
    conf = SparkConf() \
        .setAppName("DistributedWedgeCounting") \
        .setMaster("local[2]")

    sc = SparkContext(conf=conf)
    sc.setLogLevel("ERROR")

    try:
        # 1. 准备测试数据
        data = [
            (1, 2),
            (1, 3),
            (2, 3),
            (2, 4),
            (3, 4),
            (4, 5)
        ]

        edges = sc.parallelize(data, 2)

        # 2. 开始计时
        start = perf_counter()

        # 3. 执行分布式三角形计数
        triangles = count_triangles(edges)

        # 4. 结束计时
        elapsed = perf_counter() - start

        # 5. 输出结果
        print("Algorithm: Distributed Wedge Counting")
        print(f"Spark Version: {sc.version}")
        print(f"Master: {sc.master}")
        print(f"Partitions: {edges.getNumPartitions()}")
        print(f"Edges: {len(data)}")
        print(f"Triangles: {triangles}")
        print(f"Runtime: {elapsed:.6f} seconds")

    finally:
        sc.stop()


if __name__ == "__main__":
    main()
