import unittest
from pathlib import Path
from experiments.integrate_results import integrate


class IntegrationTest(unittest.TestCase):
    def test_historical_results(self):
        rows = integrate(Path(__file__).resolve().parents[1])
        self.assertGreaterEqual(len(rows), 73)
        for r in rows:
            self.assertAlmostEqual(r["throughput_edges_per_second"] * r["seconds"], r["edges"])
            self.assertAlmostEqual(r["serial_speedup"] * r["seconds"], r["serial_seconds"])
            if r["parallel_speedup"] != "":
                self.assertAlmostEqual(r["parallel_efficiency"] * r["cores"], r["parallel_speedup"])
                if r["cores"] == 1:
                    self.assertEqual(r["parallel_speedup"], 1)
            if r["suite"] in ("b_pilot", "b_scale", "b_partitions"):
                self.assertEqual(r["parallel_speedup"], "")
