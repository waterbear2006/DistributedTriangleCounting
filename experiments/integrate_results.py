"""Normalize historical experiment summaries without comparing across suites."""
import argparse
import csv
from pathlib import Path


def read(path):
    with path.open(newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def integrate(root):
    rows = []

    def add(suite, source, r, graph, variant, seconds, serial, repeats, **extra):
        seconds, serial = float(seconds), float(serial)
        edges = int(graph["edges"])
        if seconds <= 0 or serial <= 0 or int(r["triangles"]) != int(graph["triangles"]):
            raise ValueError(f"Invalid result: {source}: {r}")
        rows.append(dict(
            suite=suite, source=str(source.relative_to(root)),
            dataset=Path(r["dataset"]).stem, variant=variant,
            config_id=r.get("config_id", f'{variant}-c{r["cores"]}-p{r["partitions"]}'),
            vertices=int(graph["vertices"]), edges=edges, triangles=int(r["triangles"]),
            cores=int(r["cores"]), partitions=int(r["partitions"]), repeats=repeats,
            seconds=seconds, serial_seconds=serial, serial_speedup=serial/seconds,
            throughput_edges_per_second=edges/seconds,
            parallel_speedup="", parallel_efficiency="",
            **extra,
        ))

    for name in ("random_1k", "ba_1k", "random_10k", "ba_10k"):
        source = root / f"results/{name}.csv"
        data = read(source)
        baseline, = [r for r in data if r["algorithm"] == "serial"]
        for r in data:
            add("a_mac", source, r, baseline, r["algorithm"], r["runtime"],
                baseline["runtime"], "")

    for suite, folder in [
        ("b_original", "results/member_b/full"),
        *[(f"b_{s}", f"results/optimization/{s}") for s in ("pilot", "scale", "partitions")],
    ]:
        source = root / folder / "summary.csv"
        graphs = {r["dataset"]: r for r in read(root / folder / "graphs.csv")}
        for r in read(source):
            g = graphs[r["dataset"]]
            if suite == "b_original":
                variant = r["algorithm"]
                if variant == "forward":
                    variant = "legacy_" + r["ordering"]
                    if r["trim"] != "True":
                        variant += "_no_trim"
                    if r["cache"] != "True":
                        variant += "_no_cache"
                    if r["skew"] == "True":
                        variant += f'_skew_{r["salts"]}_{r["chunk_size"]}'
            else:
                variant = r["variant"]
            add(suite, source, r, g, variant,
                r.get("median_seconds", r.get("seconds")), g["serial_seconds"], int(r["repeats"]),
                min_seconds=r.get("min_seconds", ""), max_seconds=r.get("max_seconds", ""),
                shuffle_read_bytes=r.get("shuffle_read_bytes", ""),
                shuffle_write_bytes=r.get("shuffle_write_bytes", ""),
                stage_count=r.get("stage_count", ""), task_count=r.get("task_count", ""),
                max_stage_skew=r.get("max_stage_skew", ""))
        for g in graphs.values():
            add(suite, root / folder / "graphs.csv",
                dict(dataset=g["dataset"], triangles=g["triangles"], cores=1, partitions=0),
                g, "serial", g["serial_seconds"], g["serial_seconds"],
                3)

    parallel = root / "results/parallel/summary.csv"
    if parallel.exists():
        for r in read(parallel):
            add("parallel_workspace", parallel, r, r, r["variant"], r["seconds"],
                r["serial_seconds"], int(r["repeats"]),
                **{k: r[k] for k in ("min_seconds", "max_seconds",
                                     "shuffle_read_bytes", "shuffle_write_bytes",
                                     "stage_count", "task_count", "max_stage_skew")})

    def key(r):
        return (r["suite"], r["dataset"], r["variant"], r["partitions"])

    baselines = {}
    for r in rows:
        if r["variant"] != "serial" and r["cores"] == 1:
            if key(r) in baselines:
                raise ValueError(f"Ambiguous parallel baseline: {key(r)}")
            baselines[key(r)] = r["seconds"]
    for r in rows:
        if key(r) in baselines:
            r["parallel_speedup"] = baselines[key(r)] / r["seconds"]
            r["parallel_efficiency"] = r["parallel_speedup"] / r["cores"]
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--output", type=Path, default=Path("results/integrated/performance.csv"))
    args = parser.parse_args()
    rows = integrate(args.root)
    fields = list(dict.fromkeys(k for r in rows for k in r))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)
    print(f"{len(rows)} rows -> {args.output}")


if __name__ == "__main__":
    main()
