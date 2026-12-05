"""独立三元组枚举 oracle + 真实 Spark，覆盖开关与跨分区匹配。"""

import itertools
import random
import unittest
from dataclasses import replace

from pyspark import SparkConf, SparkContext

from src.forward import ForwardPlan, count_triangles
from src.optimization import ForwardOptions, make_requests
from src.preprocess import clean_edges, clean_local, read_edges


def oracle(edges):
    edges = set(clean_local(edges))
    vertices = sorted({v for edge in edges for v in edge})
    return sum((a, b) in edges and (a, c) in edges and (b, c) in edges
               for a, b, c in itertools.combinations(vertices, 3))


class TestForward(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sc = SparkContext(conf=SparkConf().setMaster("local[2]")
                              .setAppName("ForwardTests")
                              .set("spark.ui.enabled", "false")
                              .set("spark.ui.showConsoleProgress", "false"))
        cls.sc.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        cls.sc.stop()

    def check(self, raw, options):
        edges = clean_edges(self.sc.parallelize(raw, 3), options.partitions).cache()
        try:
            self.assertEqual(count_triangles(edges, options), oracle(raw))
        finally:
            edges.unpersist(blocking=True)

    def test_graph_families(self):
        cases = [[], [(1, 2)], [(1, 2), (2, 3), (3, 1)],
                 list(itertools.combinations(range(6), 2)),
                 [(0, i) for i in range(1, 40)],
                 [(1, 2), (2, 3), (1, 3), (2, 4), (3, 4)],
                 [(1, 2), (2, 3), (1, 3), (5, 6), (6, 7), (5, 7)]]
        for raw in cases:
            with self.subTest(edges=len(raw)):
                self.check(raw, ForwardOptions(partitions=2))

    def test_all_optimization_combinations(self):
        # 相同图覆盖所有开关交互；chunk=1 强制拆分，salts > partitions。
        rng = random.Random(2026)
        raw = [e for e in itertools.combinations(range(-4, 8), 2) if rng.random() < .5]
        raw += [(v, u) for u, v in raw[:8]] + [(4, 4)]
        for ordering, trim, cache, skew in itertools.product(
                ["degree", "id"], [False, True], [False, True], [False, True]):
            with self.subTest(ordering=ordering, trim=trim, cache=cache, skew=skew):
                self.check(raw, ForwardOptions(2, ordering, trim, cache, skew, 3, 1))

    def test_partitions_and_large_ids(self):
        ids = [-(1 << 63), -8, 1 << 40, (1 << 63) - 1]
        raw = list(itertools.combinations(ids, 2))
        for p in [1, 3, 5]:
            with self.subTest(partitions=p):
                self.check(raw, ForwardOptions(partitions=p, skew=True, chunk_size=1))

    def test_diagnostics_and_cache_release(self):
        edges = self.sc.parallelize(list(itertools.combinations(range(4), 2)), 2)
        with ForwardPlan(edges, ForwardOptions(partitions=2)) as plan:
            self.assertEqual(plan.count(), 4)
            stats = plan.diagnostics()
            self.assertEqual(stats["oriented_edges"], 6)
            self.assertEqual(stats["forward_wedges"], 4)
            self.assertEqual(stats["probe_entries"], 4)
            cached = list(plan._cached)
        self.assertTrue(all(not rdd.is_cached for rdd in cached))

    def test_distributed_text_preprocessing(self):
        import tempfile
        from pathlib import Path
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "dirty.txt"
            path.write_text("# SNAP\n1 2\n2 1\n1 1\n2 3\n3 1\nbad\n\n")
            edges = read_edges(self.sc, str(path), 3, invalid="skip")
            self.assertEqual(set(edges.collect()), {(1, 2), (2, 3), (1, 3)})
            self.assertEqual(count_triangles(edges, ForwardOptions(partitions=3)), 1)

    def test_logical_load_matches_actual_join_partitions(self):
        import json
        from experiments.run_member_b import logical_workload
        from src.serial import build_adjacency
        raw = list(itertools.combinations([0, 8, 16, 24, 32], 2))
        edges = self.sc.parallelize(raw, 3)
        for skew in [False, True]:
            options = ForwardOptions(partitions=4, skew=skew, chunk_size=1, salts=3)
            expected = json.loads(logical_workload(build_adjacency(raw), options)["partition_probe_entries"])
            with ForwardPlan(edges, options) as plan:
                # 只收集每分区一个整数，不收集候选或邻接表。
                actual = plan.matches.mapPartitionsWithIndex(
                    lambda i, rows: [(i, sum(len(row[1][0]) for row in rows))]
                ).collect()
                self.assertEqual([count for _, count in sorted(actual)], expected)

    def test_construction_and_partitioner_modes(self):
        rng = random.Random(531)
        ids = [-99, 8, 16, 24, 32, 41, 100, (1 << 63) - 1]
        raw = [edge for edge in itertools.combinations(ids, 2) if rng.random() < .6]
        from src.serial import build_adjacency
        adj = build_adjacency(raw)
        rank = {u: (len(ns), u) for u, ns in adj.items()}
        expected_adjacency = {u: tuple(sorted((v for v in ns if rank[u] < rank[v]), key=rank.get))
                              for u, ns in adj.items()}
        expected_adjacency = {u: ns for u, ns in expected_adjacency.items() if ns}
        edges = self.sc.parallelize(raw, 3).cache()
        try:
            for construction, reuse, skew in itertools.product(
                    ["joins", "messages"], [False, True], [False, True]):
                with self.subTest(construction=construction, reuse=reuse, skew=skew):
                    options = ForwardOptions(partitions=3, construction=construction,
                                             reuse_partitioner=reuse, skew=skew, chunk_size=1)
                    with ForwardPlan(edges, options) as plan:
                        self.assertEqual(dict(plan.adjacency.collect()), expected_adjacency)
                        self.assertEqual(plan.count(), oracle(raw))
                        if reuse and not skew:
                            self.assertEqual(plan.requests.partitioner, plan.targets.partitioner)
        finally:
            edges.unpersist(blocking=True)


class TestTaskSplitting(unittest.TestCase):
    def test_chunks_preserve_probes(self):
        base = ForwardOptions(ordering="id", trim=True)
        plain = list(make_requests((10, (20, 30, 40, 50)), base))
        split = list(make_requests((10, (20, 30, 40, 50)),
                                   replace(base, skew=True, chunk_size=1)))
        expected = sorted((target, w) for target, ns in plain for w in ns)
        actual = sorted((key[0], w) for key, ns in split for w in ns)
        self.assertEqual(actual, expected)

    def test_invalid_options(self):
        for kwargs in [dict(partitions=0), dict(ordering="random"),
                       dict(chunk_size=0), dict(salts=0), dict(construction="invalid")]:
            with self.assertRaises(ValueError):
                ForwardOptions(**kwargs)


if __name__ == "__main__":
    unittest.main()
