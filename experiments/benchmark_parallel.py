"""Run and audit optimized Forward strong scaling on the existing BA100k graph."""
import argparse
import csv
import hashlib
import json
import os
import subprocess
import sys
from pathlib import Path


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, default=Path("results/parallel"))
    p.add_argument("--cores", nargs="+", type=int, default=[1, 2, 4])
    p.add_argument("--partitions", type=int, default=8)
    p.add_argument("--repeats", type=int, default=3)
    args = p.parse_args()
    if min(args.cores + [args.partitions, args.repeats]) < 1 or 1 not in args.cores:
        p.error("positive settings and local[1] required")
    if args.output.exists() and any(args.output.iterdir()):
        p.error("choose a new empty output directory")
    manifest = Path("results/optimization/datasets.json")
    source, = [r for r in json.loads(manifest.read_text()) if r["name"] == "ba_100000"]
    path = Path(source["path"])
    if not path.exists():
        from experiments.generate_graph import generate_skewed_graph, save_graph
        save_graph(generate_skewed_graph(source["nodes"], source["k"], source["seed"]), path)
    if hashlib.sha256(path.read_bytes()).hexdigest() != source["sha256"]:
        raise ValueError("BA100k dataset hash differs from existing manifest")
    env = dict(os.environ)
    env.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    env.setdefault("PYTHONHASHSEED", "0")
    env.setdefault("PYSPARK_PYTHON", sys.executable)
    rows = []
    for cores in sorted(set(args.cores)):
        folder = args.output / f"local_{cores}"
        subprocess.run([sys.executable, "-m", "experiments.benchmark_optimization",
                        "--datasets", "ba_100000", "--variants", "optimized",
                        "--cores", str(cores), "--partitions", str(args.partitions),
                        "--repeats", str(args.repeats), "--output", str(folder)], env=env, check=True)
        subprocess.run([sys.executable, "-m", "experiments.verify_optimization",
                        "--input", str(folder)], env=env, check=True)
        with (folder / "summary.csv").open(newline="") as f:
            row, = list(csv.DictReader(f))
        with (folder / "graphs.csv").open(newline="") as f:
            graph, = list(csv.DictReader(f))
        if int(row["triangles"]) != 4655:
            raise ValueError("Unexpected triangle count")
        t = float(row["seconds"])
        baseline = float(rows[0]["seconds"]) if rows else t
        row.update(edges=graph["edges"], vertices=graph["vertices"],
                   serial_seconds=graph["serial_seconds"],
                   serial_speedup=float(graph["serial_seconds"])/t,
                   throughput_edges_per_second=int(graph["edges"])/t,
                   parallel_speedup=baseline/t, parallel_efficiency=baseline/t/cores)
        rows.append(row)
    with (args.output / "summary.csv").open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    main()
