
import argparse
import csv
import json

from collections import defaultdict
from pathlib import Path
from statistics import median


def read_events(path):
    """逐行读取 Spark Event Log。"""
    with open(path, "r", encoding="utf-8") as file:
        for line in file:
            if line.strip():
                yield json.loads(line)


def analyze_log(path):
    app_name = ""
    app_id = Path(path).name

    target_stages = set()
    stage_tasks = defaultdict(list)

    completed = False
    triangle_jobs = set()
    successful_jobs = set()

    for event in read_events(path):

        event_type = event.get("Event")

        # 1. 获取 Application 信息
        if event_type == "SparkListenerApplicationStart":
            app_name = event.get("App Name", "")
            app_id = event.get("App ID", app_id)

        # 2. 获取三角形计数任务对应的 Stage
        elif event_type == "SparkListenerJobStart":

            properties = event.get("Properties") or {}

            if properties.get("spark.jobGroup.id") == "triangle":
                triangle_jobs.add(event["Job ID"])
                target_stages.update(
                    event.get("Stage IDs", [])
                )

        elif event_type == "SparkListenerJobEnd":
            result = event.get("Job Result") or {}

            if result.get("Result") == "JobSucceeded":
                successful_jobs.add(event["Job ID"])

        # 3. 记录真正执行的 Stage
        elif event_type == "SparkListenerStageSubmitted":

            properties = event.get("Properties") or {}
            info = event.get("Stage Info") or {}

            if properties.get("spark.jobGroup.id") == "triangle":
                stage_id = info["Stage ID"]
                attempt = info.get("Stage Attempt ID", 0)

                stage_tasks[(stage_id, attempt)]

        # 4. 提取 Task 性能指标
        elif event_type == "SparkListenerTaskEnd":

            key = (
                event["Stage ID"],
                event.get("Stage Attempt ID", 0)
            )

            if key not in stage_tasks:
                continue

            reason = event.get("Task End Reason") or {}

            if reason.get("Reason") != "Success":
                continue

            info = event.get("Task Info") or {}
            metrics = event.get("Task Metrics") or {}

            read = metrics.get("Shuffle Read Metrics") or {}
            write = metrics.get("Shuffle Write Metrics") or {}

            duration = (
                info.get("Finish Time", 0)
                - info.get("Launch Time", 0)
            )

            stage_tasks[key].append({
                "duration": duration,
                "executor_runtime":
                    metrics.get("Executor Run Time", 0),
                "shuffle_read":
                    read.get("Remote Bytes Read", 0)
                    + read.get("Local Bytes Read", 0),
                "shuffle_write":
                    write.get("Shuffle Bytes Written", 0),
                "shuffle_records_read":
                    read.get("Total Records Read", 0),
                "shuffle_records_write":
                    write.get("Shuffle Records Written", 0),
                "memory_spill":
                    metrics.get("Memory Bytes Spilled", 0),
                "disk_spill":
                    metrics.get("Disk Bytes Spilled", 0)
            })

        elif event_type == "SparkListenerApplicationEnd":
            completed = True

    # 排除未完成或执行失败的实验
    if not completed:
        return []

    if not triangle_jobs:
        return []

    if not triangle_jobs.issubset(successful_jobs):
        return []

    # 5. 按 Stage 汇总
    results = []

    for (stage_id, attempt), tasks in sorted(stage_tasks.items()):

        if stage_id not in target_stages or not tasks:
            continue

        durations = [t["duration"] for t in tasks]

        median_duration = median(durations)
        max_duration = max(durations)

        skew_ratio = (
            max_duration / median_duration
            if median_duration > 0 else None
        )

        results.append({
            "application": app_name,
            "app_id": app_id,
            "stage_id": stage_id,
            "stage_attempt": attempt,
            "task_count": len(tasks),
            "min_duration_ms": min(durations),
            "median_duration_ms": median_duration,
            "max_duration_ms": max_duration,
            "skew_ratio": skew_ratio,
            "executor_runtime_ms": sum(
                t["executor_runtime"] for t in tasks
            ),
            "shuffle_read_bytes": sum(
                t["shuffle_read"] for t in tasks
            ),
            "shuffle_write_bytes": sum(
                t["shuffle_write"] for t in tasks
            ),
            "shuffle_records_read": sum(
                t["shuffle_records_read"] for t in tasks
            ),
            "shuffle_records_write": sum(
                t["shuffle_records_write"] for t in tasks
            ),
            "memory_spill_bytes": sum(
                t["memory_spill"] for t in tasks
            ),
            "disk_spill_bytes": sum(
                t["disk_spill"] for t in tasks
            )
        })

    return results


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--log-dir",
        default="results/event_logs"
    )

    parser.add_argument(
        "--output",
        default="results/spark_profile.csv"
    )

    args = parser.parse_args()

    log_dir = Path(args.log_dir)
    results = []

    for path in sorted(log_dir.iterdir()):

        if not path.is_file():
            continue

        if path.name.startswith("."):
            continue

        if path.name.endswith(".inprogress"):
            continue

        print(f"Analyzing: {path.name}")

        try:
            rows = analyze_log(path)
        except (json.JSONDecodeError, UnicodeDecodeError):
            print("  Skipped: invalid event log")
            continue

        if not rows:
            print("  Skipped: no completed triangle jobs")
            continue

        results.extend(rows)

    if not results:
        print("No valid profiling results found.")
        return

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)

    with open(
        output, "w", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(results[0].keys())
        )

        writer.writeheader()
        writer.writerows(results)

    print(f"\nAnalyzed stages: {len(results)}")
    print(f"Results saved to: {output}")


if __name__ == "__main__":
    main()
