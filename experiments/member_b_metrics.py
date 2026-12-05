"""按 Spark job group 提取实测 Task/Stage/Shuffle，不用候选量代替字节量。"""

import json
from collections import defaultdict
from statistics import median


def parse_event_log(path):
    stage_groups = {}
    jobs = defaultdict(set)
    successful_jobs = set()
    tasks = []
    stages = {}
    ended = False
    app_id = ""
    with open(path, encoding="utf-8") as stream:
        for line in stream:
            event = json.loads(line)
            kind = event.get("Event")
            if kind == "SparkListenerApplicationStart":
                app_id = event.get("App ID", "")
            elif kind == "SparkListenerApplicationEnd":
                ended = True
            elif kind == "SparkListenerJobStart":
                group = (event.get("Properties") or {}).get("spark.jobGroup.id", "")
                jobs[group].add(event["Job ID"])
            elif kind == "SparkListenerJobEnd":
                if (event.get("Job Result") or {}).get("Result") == "JobSucceeded":
                    successful_jobs.add(event["Job ID"])
            elif kind == "SparkListenerStageSubmitted":
                info = event["Stage Info"]
                key = (info["Stage ID"], info.get("Stage Attempt ID", 0))
                stage_groups[key] = (event.get("Properties") or {}).get("spark.jobGroup.id", "")
            elif kind == "SparkListenerStageCompleted":
                info = event["Stage Info"]
                key = (info["Stage ID"], info.get("Stage Attempt ID", 0))
                stages[key] = info
            elif kind == "SparkListenerTaskEnd":
                key = (event["Stage ID"], event.get("Stage Attempt ID", 0))
                group = stage_groups.get(key, "")
                if not group.startswith("measure:"):
                    continue
                info = event.get("Task Info") or {}
                metrics = event.get("Task Metrics") or {}
                read = metrics.get("Shuffle Read Metrics") or {}
                write = metrics.get("Shuffle Write Metrics") or {}
                tasks.append(dict(
                    run_id=group, app_id=app_id, stage_id=key[0], stage_attempt=key[1],
                    task_id=info.get("Task ID"), partition=info.get("Index"),
                    success=(event.get("Task End Reason") or {}).get("Reason") == "Success",
                    duration_ms=info.get("Finish Time", 0) - info.get("Launch Time", 0),
                    executor_runtime_ms=metrics.get("Executor Run Time", 0),
                    shuffle_read_bytes=read.get("Remote Bytes Read", 0) + read.get("Local Bytes Read", 0),
                    shuffle_write_bytes=write.get("Shuffle Bytes Written", 0),
                    memory_spill_bytes=metrics.get("Memory Bytes Spilled", 0),
                    disk_spill_bytes=metrics.get("Disk Bytes Spilled", 0)))
    if not ended:
        raise ValueError(f"Incomplete Spark application: {path}")
    grouped = defaultdict(list)
    for task in tasks:
        grouped[task["run_id"]].append(task)
    summaries, stage_rows = {}, []
    for group, rows in grouped.items():
        if not jobs[group] or not jobs[group].issubset(successful_jobs):
            raise ValueError(f"Failed or missing jobs in {group}")
        stage_tasks = defaultdict(list)
        for row in rows:
            stage_tasks[(row["stage_id"], row["stage_attempt"])].append(row)
        skews = []
        for key, stage_data in stage_tasks.items():
            info = stages.get(key, {})
            durations = [r["duration_ms"] for r in stage_data if r["success"]]
            mid = median(durations) if durations else 0
            skew = max(durations) / mid if mid else 0
            skews.append(skew)
            stage_rows.append(dict(
                run_id=group, app_id=app_id, stage_id=key[0], stage_attempt=key[1],
                task_count=len(stage_data), failed_tasks=sum(not r["success"] for r in stage_data),
                stage_failed=bool(info.get("Failure Reason")),
                stage_wall_ms=info.get("Completion Time", 0) - info.get("Submission Time", 0),
                median_task_ms=mid, max_task_ms=max(durations, default=0), skew_ratio=skew,
                shuffle_read_bytes=sum(r["shuffle_read_bytes"] for r in stage_data),
                shuffle_write_bytes=sum(r["shuffle_write_bytes"] for r in stage_data)))
        summary = {field: sum(r[field] for r in rows) for field in (
            "executor_runtime_ms", "shuffle_read_bytes", "shuffle_write_bytes",
            "memory_spill_bytes", "disk_spill_bytes")}
        summary.update(task_count=len(rows), stage_count=len(stage_tasks),
                       failed_tasks=sum(not r["success"] for r in rows),
                       max_stage_skew=max(skews, default=0),
                       retried_stages=sum(key[1] > 0 for key in stage_tasks), app_id=app_id)
        summaries[group] = summary
    return summaries, tasks, stage_rows
