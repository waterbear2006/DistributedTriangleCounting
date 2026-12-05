"""验证优化实验的计数、配对重复、Task/Stage 指标及冻结源码。"""

import argparse
import csv
import hashlib
import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import median
from zipfile import ZipFile


def read(path):
    with open(path, newline="", encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


def verify(folder):
    folder = Path(folder)
    env = json.loads((folder / "environment.json").read_text())
    graphs = {r["dataset"]: r for r in read(folder / "graphs.csv")}
    datasets = json.loads((folder / "datasets.json").read_text())
    runs = read(folder / "runs.csv")
    summary = {r["config_id"]: r for r in read(folder / "summary.csv")}
    groups, tasks, stages = defaultdict(list), defaultdict(list), defaultdict(list)
    for row in read(folder / "tasks.csv"):
        tasks[row["run_id"]].append(row)
    for row in read(folder / "stages.csv"):
        stages[row["run_id"]].append(row)
    assert len(summary) == len(datasets) * len(env["partitions"]) * len(env["variants"])
    assert len(runs) == len(summary) * env["repeats"] == env["measured_runs"]
    assert len({r["run_id"] for r in runs}) == len(runs)
    for row in runs:
        assert int(row["triangles"]) == int(graphs[row["dataset"]]["triangles"])
        assert math.isfinite(float(row["seconds"])) and float(row["seconds"]) > 0
        task_rows, stage_rows = tasks[row["run_id"]], stages[row["run_id"]]
        assert len(task_rows) == int(row["task_count"])
        assert len(stage_rows) == int(row["stage_count"])
        for field in ["shuffle_read_bytes", "shuffle_write_bytes"]:
            assert sum(int(t[field]) for t in task_rows) == int(row[field])
            assert sum(int(t[field]) for t in stage_rows) == int(row[field])
        assert sum(t["success"] != "True" for t in task_rows) == int(row["failed_tasks"])
        groups[row["config_id"]].append(row)
    for config, rows in groups.items():
        assert {int(r["repeat"]) for r in rows} == set(range(env["repeats"]))
        assert math.isclose(median(float(r["seconds"]) for r in rows), float(summary[config]["seconds"]))
    for dataset in datasets:
        assert hashlib.sha256(Path(dataset["path"]).read_bytes()).hexdigest() == dataset["sha256"]
        if "expected_triangles" in dataset:
            assert int(graphs[dataset["name"]]["triangles"]) == dataset["expected_triangles"]
    with ZipFile(folder / "source.zip") as archive:
        for name, expected in env["source_sha256"].items():
            assert hashlib.sha256(archive.read(name)).hexdigest() == expected
    result = dict(status="PASS", configurations=len(summary), measured_runs=len(runs),
                  task_records=sum(map(len, tasks.values())), stage_records=sum(map(len, stages.values())),
                  failed_tasks=sum(int(r["failed_tasks"]) for r in runs),
                  retried_stages=sum(int(r["retried_stages"]) for r in runs),
                  checks=["serial triangle count", "paired configurations/repetitions", "runtime medians",
                          "Task/Stage/Run shuffle bytes", "dataset SHA256", "frozen source SHA256"])
    (folder / "audit.json").write_text(json.dumps(result, indent=2) + "\n")
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    verify(parser.parse_args().input)
