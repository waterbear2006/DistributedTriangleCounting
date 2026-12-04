
import unittest

from src.serial import build_adjacency, count_triangles


class TestSerial(unittest.TestCase):

    def test_build_adjacency(self):
        edges = [(1, 2), (1, 3), (2, 3)]

        expected = {
            1: {2, 3},
            2: {1, 3},
            3: {1, 2}
        }

        self.assertEqual(build_adjacency(edges), expected)

    #1.空图 预期：0
    def test_empty_graph(self):
        edges = []
        adj = build_adjacency(edges)

        self.assertEqual(count_triangles(adj), 0)

    #2.单条边 预期：0
    def test_single_edge(self):
        edges = [(1, 2)]
        adj = build_adjacency(edges)

        self.assertEqual(count_triangles(adj), 0)

    #3.单个三角形 预期：1
    def test_single_triangle(self):
        edges = [
            (1, 2),
            (1, 3),
            (2, 3)
        ]

        adj = build_adjacency(edges)

        self.assertEqual(count_triangles(adj), 1)

    #4.共享边的三角形 预期：2
    def test_shared_edge(self):
        edges = [
            (1, 2),
            (1, 3),
            (2, 3),
            (2, 4),
            (3, 4)
        ]

        adj = build_adjacency(edges)

        self.assertEqual(count_triangles(adj), 2)
    
    #5.完全图 k 预期：4
    def test_complete_graph(self):
        edges = [
            (1, 2),
            (1, 3),
            (1, 4),
            (2, 3),
            (2, 4),
            (3, 4)
        ]

        adj = build_adjacency(edges)

        self.assertEqual(count_triangles(adj), 4)

    #6.星形图 预期：0
    def test_star_graph(self):
        edges = [
            (1, 2),
            (1, 3),
            (1, 4),
            (1, 5)
        ]

        adj = build_adjacency(edges)

        self.assertEqual(count_triangles(adj), 0)


if __name__ == "__main__":
    unittest.main()
