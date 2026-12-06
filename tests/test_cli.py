import gzip
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from src.cli import load_serial, measure, options_from_args, parser, run


ROOT = Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "tests/fixtures/dirty_triangles.txt"


class TestCLI(unittest.TestCase):
    def args(self, *extra):
        return parser().parse_args(["--input", str(FIXTURE), "--algorithm", "serial", *extra])

    def test_serial_json_and_output_protection(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "run.json"
            result = run(self.args("--output", str(path), "--expected-triangles", "2"))
            row = result["results"][0]
            self.assertEqual(row["triangles"], 2)
            self.assertEqual((row["edges"], row["vertices"]), (5, 4))
            self.assertEqual(len(row["samples_seconds"]), 3)
            self.assertAlmostEqual(row["throughput_edges_per_second"] * row["seconds"], 5)
            self.assertIsNone(row["parallel_speedup"])
            self.assertEqual(json.loads(path.read_text()), result)
            before = path.read_bytes()
            with self.assertRaises(ValueError):
                run(self.args("--output", str(path)))
            self.assertEqual(before, path.read_bytes())

    def test_limits_errors_and_no_false_success_file(self):
        with self.assertRaisesRegex(ValueError, "max-serial-edges"):
            run(self.args("--max-serial-edges", "5"))
        with self.assertRaisesRegex(ValueError, "local path"):
            load_serial("hdfs:///graph", "error", 10)
        with tempfile.TemporaryDirectory() as folder:
            output = Path(folder) / "failed.json"
            with self.assertRaisesRegex(ValueError, "mismatch"):
                run(self.args("--expected-triangles", "3", "--output", str(output)))
            self.assertFalse(output.exists())

    def test_directory_gzip_and_invalid_records(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / "_SUCCESS").write_text("not data")
            (root / ".checksum").write_text("not data")
            (root / "part-00000").write_text("1 2\n2 1\n3 3\nbad\n")
            with gzip.open(root / "part-00001.gz", "wt") as stream:
                stream.write("2 3\n1 3\n")
            with self.assertRaisesRegex(ValueError, "part-00000:4"):
                load_serial(folder, "error", 10)
            self.assertEqual(load_serial(folder, "skip", 10), [(1, 2), (1, 3), (2, 3)])

    def test_variant_resolution(self):
        self.assertEqual(options_from_args(self.args()).construction, "messages")
        legacy = options_from_args(self.args("--variant", "legacy"))
        self.assertEqual(legacy.construction, "joins")
        self.assertFalse(legacy.reuse_partitioner)
        with self.assertRaises(ValueError):
            options_from_args(self.args("--variant", "legacy", "--construction", "messages"))

    def test_measure_checks_warmups_and_samples(self):
        iterator = iter([(2, 99), (2, 1), (2, 3), (2, 2)])
        row = measure(lambda: next(iterator), 3, 1, 6)
        self.assertEqual(row["seconds"], 2)
        self.assertEqual(row["throughput_edges_per_second"], 3)
        with self.assertRaises(ValueError):
            measure(lambda: (3, 1), 1, 1, 6, expected=2)

    def test_root_and_package_entrypoints(self):
        for prefix in [["main.py"], ["-m", "src"]]:
            completed = subprocess.run([sys.executable, *prefix, "--input", str(FIXTURE),
                                        "--algorithm", "serial", "--repeats", "1", "--warmups", "0"],
                                       cwd=ROOT, capture_output=True, text=True, check=True)
            self.assertEqual(json.loads(completed.stdout)["results"][0]["triangles"], 2)


class TestSparkCLI(unittest.TestCase):
    def test_spark_submit_master_is_preserved(self):
        import pyspark
        submit = Path(pyspark.__file__).resolve().parent / "bin" / "spark-submit"
        env = dict(os.environ, PYSPARK_PYTHON=sys.executable)
        # 独立进程覆盖首次启动、尚未初始化 JVM 的情形。
        completed = subprocess.run([
            str(submit), "--master", "local[1]", "--conf", "spark.ui.enabled=false",
            str(ROOT / "main.py"), "--input", str(FIXTURE), "--partitions", "2",
            "--repeats", "1", "--warmups", "0", "--expected-triangles", "2",
        ], cwd=ROOT, env=env, capture_output=True, text=True, timeout=120, check=True)
        result = json.loads(completed.stdout)
        self.assertEqual(result["results"][0]["master"], "local[1]")
        self.assertEqual(result["results"][0]["triangles"], 2)

    def test_all_and_legacy_on_same_input(self):
        for variant in ["optimized", "legacy"]:
            args = parser().parse_args(["--input", str(FIXTURE), "--algorithm", "all",
                                       "--master", "local[2]", "--partitions", "3", "--variant", variant,
                                       "--repeats", "1", "--warmups", "0", "--diagnostics"])
            result = run(args)
            self.assertEqual([r["triangles"] for r in result["results"]], [2, 2, 2])
            self.assertEqual(result["forward_diagnostics"]["oriented_edges"], 5)
            for row in result["results"]:
                self.assertGreater(row["serial_speedup"], 0)


if __name__ == "__main__":
    unittest.main()
