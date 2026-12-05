
import unittest
from itertools import combinations

from pyspark import SparkConf, SparkContext

from src.serial import build_adjacency
from src.serial import count_triangles as serial_count
from src.wedge import count_triangles as spark_count


class TestWedge(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        """初始化 Spark，所有测试共享同一个 Context。"""
        conf = SparkConf() \
            .setAppName("WedgeUnitTest") \
            .setMaster("local[2]") \
            .set("spark.ui.enabled", "false")

        cls.sc = SparkContext(conf=conf)
        cls.sc.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls):
        """全部测试结束后释放 Spark 资源。"""
        cls.sc.stop()

    def check_graph(self, edges, expected):
        """统一验证单机和分布式算法。"""
        adj = build_adjacency(edges)
        serial_result = serial_count(adj)

        edge_rdd = self.sc.parallelize(edges, 2)
        spark_result = spark_count(edge_rdd)

        self.assertEqual(serial_result, expected)
        self.assertEqual(spark_result, expected)
        self.assertEqual(serial_result, spark_result)

    #1.空图 预期：0
    def test_empty_graph(self):
        self.check_graph([], 0)

    #2.单条边 预期：0
    def test_single_edge(self):
        self.check_graph([(1, 2)], 0)

    #3.单个三角形 预期：1
    def test_single_triangle(self):
        edges = [(1, 2), (1, 3), (2, 3)]
        self.check_graph(edges, 1)

    #4.共享边的三角形 预期：2
    def test_shared_edge(self):
        edges = [
            (1, 2), (1, 3), (2, 3),
            (2, 4), (3, 4), (4, 5)
        ]
        self.check_graph(edges, 2)

    #5.完全图 k 预期：4
    def test_complete_graph(self):
        edges = list(combinations(range(5), 2))
        self.check_graph(edges, 10)

    #6.星形图 预期：0
    def test_star_graph(self):
        edges = [(0, i) for i in range(1, 101)]
        self.check_graph(edges, 0)

    def test_disconnected_graph(self):
        edges = [
            (1, 2), (1, 3), (2, 3),
            (4, 5), (4, 6), (5, 6)
        ]
        self.check_graph(edges, 2)

    def test_explicit_partitions(self):
        from src.wedge import build_adjacency as spark_adjacency
        edges = self.sc.parallelize(list(combinations(range(5), 2)), 3)
        for partitions in [1, 3, 5]:
            self.assertEqual(spark_adjacency(edges, partitions).getNumPartitions(), partitions)
            self.assertEqual(spark_count(edges, partitions), 10)


if __name__ == "__main__":
    unittest.main()
