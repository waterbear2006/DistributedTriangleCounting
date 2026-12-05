import unittest

from src.preprocess import clean_local, normalize_edge, parse_record


class TestPreprocess(unittest.TestCase):
    def test_simple_graph_contract(self):
        self.assertEqual(clean_local([(2, 1), (1, 2), (1, 1), (3, -2)]),
                         [(-2, 3), (1, 2)])

    def test_snap_records(self):
        self.assertEqual(parse_record("\ufeff 3\t1 # comment"), ("edge", (1, 3)))
        for line in ["", "  ", "# FromNodeId ToNodeId"]:
            self.assertEqual(parse_record(line), ("ignored", None))
        self.assertEqual(parse_record("7 7"), ("self_loop", None))

    def test_invalid_records(self):
        for line in ["1", "1 2 3", "a 2", "1.0 2", f"{1 << 63} 1"]:
            with self.subTest(line=line):
                with self.assertRaises(ValueError):
                    parse_record(line)
                self.assertEqual(parse_record(line, "skip"), ("invalid", None))

    def test_id_bounds_and_types(self):
        self.assertEqual(normalize_edge((-(1 << 63), (1 << 63) - 1)),
                         (-(1 << 63), (1 << 63) - 1))
        for edge in [(True, 1), (1.5, 2), (1,), (1, 2, 3)]:
            with self.assertRaises(ValueError):
                normalize_edge(edge)


if __name__ == "__main__":
    unittest.main()
