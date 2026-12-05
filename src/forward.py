"""基于 Spark RDD 的 Forward 邻居集合求交；不使用图计算库。

输入必须是 preprocess 清洗后的无向简单图。按 (degree, ID) 建立
严格全序，定向 u -> v。对每条定向边计算 |F(u) ∩ F(v)|。
三角形 a < b < c 只在 a -> b 的交集中出现 c，因此无需除以 3。
"""

import argparse
import json
from operator import add
from time import perf_counter

from pyspark import SparkConf, SparkContext, StorageLevel

from src.optimization import ForwardOptions, make_requests, make_targets, intersection_size
from src.preprocess import read_edges


def _orient(record):
    v, ((u, du), dv) = record
    return (u, (dv, v)) if (du, u) < (dv, v) else (v, (du, u))


def _append(values, value):
    values.append(value)
    return values


def _merge(left, right):
    left.extend(right)
    return left


def _degree_messages(record):
    """从完整邻接表向每个邻居发送 (自身度数, 自身 ID)。"""
    u, neighbors = record
    rank = (len(neighbors), u)
    for v in neighbors:
        yield v, rank


def _select_forward(record):
    """每条无向边恰好贡献一条消息，消息数即目标节点的度数。

    这里得到的度数是原简单图的度数，不是已经定向后的度数。
    因此同一节点的排序在所有分区一致，不需要再 Join 度数表。
    """
    u, neighbor_ranks = record
    own_rank = (len(neighbor_ranks), u)
    return u, tuple(v for _, v in sorted(rank for rank in neighbor_ranks if own_rank < rank))


def _group_neighbors(pairs, partitions):
    return pairs.combineByKey(lambda value: [value], _append, _merge,
                              numPartitions=partitions)


class ForwardPlan:
    """构建惰性 RDD DAG，并明确管理本算法拥有的缓存。"""

    def __init__(self, edges, options=None):
        self.options = options or ForwardOptions(partitions=edges.getNumPartitions())
        opt = self.options
        p = opt.partitions
        self._cached = []
        if opt.ordering == "degree" and opt.construction == "messages":
            undirected = _group_neighbors(edges.flatMap(
                lambda e: [(e[0], e[1]), (e[1], e[0])]), p)
            ranked = _group_neighbors(undirected.flatMap(_degree_messages), p)
            # mapPartitions 保留节点键与 partitioner；过滤空前向邻接表也保留分区。
            adjacency = ranked.mapPartitions(
                lambda rows: map(_select_forward, rows), preservesPartitioning=True
            ).filter(lambda row: bool(row[1]))
        elif opt.ordering == "degree":
            degrees = edges.flatMap(lambda e: [(e[0], 1), (e[1], 1)]).reduceByKey(add, p)
            degrees = self._persist(degrees)
            # 两次分布式 Join 附加端点度数；不 collect 度数表到 Driver。
            with_u = edges.join(degrees, p)
            with_v = with_u.map(lambda x: (x[1][0], (x[0], x[1][1]))).join(degrees, p)
            oriented = with_v.map(_orient)
            adjacency = _group_neighbors(oriented, p).mapValues(
                lambda values: tuple(v for _, v in sorted(values)))
        else:
            # 输入边已规范化为小 ID -> 大 ID。
            oriented = edges.map(lambda e: (e[0], (0, e[1])))
            adjacency = _group_neighbors(oriented, p).mapValues(
                lambda values: tuple(v for _, v in sorted(values)))
        self.adjacency = self._persist(adjacency).setName("forward-neighbors")
        self.requests = self.adjacency.flatMap(lambda row: make_requests(row, opt))
        if opt.reuse_partitioner and not opt.skew:
            # mapValues 不改变节点键，保留已有 HashPartitioner。
            # 双方使用相同 partitioner 时 join 的 union/groupByKey 无需再次 shuffle。
            self.targets = self.adjacency.mapValues(frozenset)
            self.requests = self.requests.partitionBy(p)
        else:
            # 加盐会改变 key，不能虚假声明保留原分区；继续按新键 shuffle。
            self.targets = self.adjacency.flatMap(lambda row: make_targets(row, opt))
        # 显式分区数确保相同的目标键在同一分区匹配，包括跨分区原始边。
        self.matches = self.requests.join(self.targets, p)

    def _persist(self, rdd):
        if self.options.cache:
            rdd.persist(StorageLevel.MEMORY_AND_DISK)
            self._cached.append(rdd)
        return rdd

    def count(self):
        return int(self.matches.map(intersection_size).sum())

    def diagnostics(self):
        """额外 Spark actions，仅用于诊断，必须放在算法计时之外。"""
        degree_stats = self.adjacency.values().map(
            lambda ns: (1, len(ns), len(ns) * (len(ns) - 1) // 2, len(ns))
        ).fold((0, 0, 0, 0), lambda a, b: (
            a[0] + b[0], a[1] + b[1], a[2] + b[2], max(a[3], b[3])))
        request_stats = self.requests.values().map(lambda ns: (1, len(ns))).fold(
            (0, 0), lambda a, b: (a[0] + b[0], a[1] + b[1]))
        return dict(active_sources=degree_stats[0], oriented_edges=degree_stats[1],
                    forward_wedges=degree_stats[2], max_forward_degree=degree_stats[3],
                    request_records=request_stats[0], probe_entries=request_stats[1])

    def close(self):
        for rdd in reversed(self._cached):
            rdd.unpersist(blocking=True)
        self._cached.clear()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def count_triangles(edges, options=None):
    with ForwardPlan(edges, options) as plan:
        return plan.count()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--master", default=None)
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--ordering", choices=["degree", "id"], default="degree")
    parser.add_argument("--no-trim", action="store_true")
    parser.add_argument("--no-cache", action="store_true")
    parser.add_argument("--skew", action="store_true")
    parser.add_argument("--salts", type=int, default=4)
    parser.add_argument("--chunk-size", type=int, default=256)
    parser.add_argument("--diagnostics", action="store_true")
    parser.add_argument("--construction", choices=["messages", "joins"], default="messages")
    parser.add_argument("--no-reuse-partitioner", action="store_true")
    args = parser.parse_args()
    options = ForwardOptions(args.partitions, args.ordering, not args.no_trim,
                             not args.no_cache, args.skew, args.salts, args.chunk_size,
                             args.construction, not args.no_reuse_partitioner)
    conf = SparkConf().setAppName("ForwardTriangleCounting")
    if args.master:
        conf.setMaster(args.master)
    elif not conf.contains("spark.master"):
        conf.setMaster("local[2]")
    with SparkContext(conf=conf) as sc:
        sc.setLogLevel("ERROR")
        edges = read_edges(sc, args.input, args.partitions).persist(StorageLevel.MEMORY_AND_DISK)
        try:
            start = perf_counter()
            edge_count = edges.count()
            print(f"Preprocess: edges={edge_count}, seconds={perf_counter() - start:.6f}")
            with ForwardPlan(edges, options) as plan:
                start = perf_counter()
                result = plan.count()
                print(f"Forward: triangles={result}, seconds={perf_counter() - start:.6f}")
                if args.diagnostics:
                    print(json.dumps(plan.diagnostics(), sort_keys=True))
        finally:
            edges.unpersist()


if __name__ == "__main__":
    main()
