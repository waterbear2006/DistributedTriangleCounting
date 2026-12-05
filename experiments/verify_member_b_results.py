"""独立交叉核对实验产物：重复次数、正确性、真实任务指标与源码哈希。"""

import argparse
import csv
import hashlib
import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import median


def read(path):
    with open(path, newline="", encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


def verify(folder):
    folder = Path(folder)
    env = json.loads((folder / "environment.json").read_text())
    graphs = {r["dataset"]: r for r in read(folder / "graphs.csv")}
    runs = read(folder / "runs.csv")
    tasks = read(folder / "tasks.csv")
    stages = read(folder / "stages.csv")
    summaries = {r["config_id"]: r for r in read(folder / "summary.csv")}
    assert len(runs) == env["measured_runs"] == env["configurations"] * env["repeats"]
    assert len({r["run_id"] for r in runs}) == len(runs)
    task_groups, stage_groups, config_groups = defaultdict(list), defaultdict(list), defaultdict(list)
    for row in tasks:
        task_groups[row["run_id"]].append(row)
    for row in stages:
        stage_groups[row["run_id"]].append(row)
    for row in runs:
        assert int(row["triangles"]) == int(graphs[row["dataset"]]["triangles"]), row["run_id"]
        assert math.isfinite(float(row["seconds"])) and float(row["seconds"]) > 0
        config_groups[row["config_id"]].append(row)
        task_list = task_groups[row["run_id"]]
        stage_list = stage_groups[row["run_id"]]
        assert len(task_list) == int(row["task_count"])
        assert len(stage_list) == int(row["stage_count"])
        for field in ["shuffle_read_bytes", "shuffle_write_bytes", "memory_spill_bytes", "disk_spill_bytes"]:
            assert sum(int(t[field]) for t in task_list) == int(row[field]), (row["run_id"], field)
        assert sum(t["success"] != "True" for t in task_list) == int(row["failed_tasks"])
        for field in ["shuffle_read_bytes", "shuffle_write_bytes"]:
            assert sum(int(s[field]) for s in stage_list) == int(row[field])
    assert len(config_groups) == len(summaries) == env["configurations"]
    for config, rows in config_groups.items():
        assert {int(r["repeat"]) for r in rows} == set(range(env["repeats"]))
        assert math.isclose(median(float(r["seconds"]) for r in rows),
                            float(summaries[config]["median_seconds"]), rel_tol=1e-12)
    for source in json.loads((folder / "datasets.json").read_text()):
        assert hashlib.sha256(Path(source["path"]).read_bytes()).hexdigest() == source["sha256"]
    for name, digest in env["source_sha256"].items():
        assert hashlib.sha256(Path(name).read_bytes()).hexdigest() == digest, f"Source changed: {name}"
    audit = dict(status="PASS", configurations=len(config_groups), measured_runs=len(runs),
                 task_records=len(tasks), stage_records=len(stages),
                 failed_tasks=sum(int(r["failed_tasks"]) for r in runs),
                 retried_stages=sum(int(r["retried_stages"]) for r in runs),
                 checked=["triangle counts", "repetitions", "task/stage/run byte totals",
                          "runtime medians", "dataset SHA256", "measurement source SHA256"])
    (folder / "audit.json").write_text(json.dumps(audit, indent=2) + "\n")
    print(json.dumps(audit, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    verify(parser.parse_args().input)
