
import argparse
from pathlib import Path
from time import perf_counter

from pyspark import SparkConf, SparkContext

from src.wedge import count_triangles


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument("--input", required=True)
    parser.add_argument("--cores", type=int, default=4)
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--keep-ui", action="store_true")

    args = parser.parse_args()

    log_dir = Path("results/event_logs").resolve()
    log_dir.mkdir(parents=True, exist_ok=True)

    dataset = Path(args.input).stem

    conf = (
        SparkConf()
        .setAppName(f"Profile-Wedge-{dataset}")
        .setMaster(f"local[{args.cores}]")
        .set("spark.eventLog.enabled", "true")
        .set("spark.eventLog.dir", log_dir.as_uri())
        .set("spark.eventLog.compress", "false")
        .set("spark.ui.enabled", "true")
    )

    sc = SparkContext(conf=conf)
    sc.setLogLevel("ERROR")

    try:
        # 分布式读取边列表
        edges = (
            sc.textFile(args.input)
            .map(lambda line: tuple(map(int, line.split())))
            .repartition(args.partitions)
            .cache()
        )

        # 提前完成输入数据加载
        sc.setJobGroup("prepare", "Prepare input RDD")
        edge_count = edges.count()
        sc.setLocalProperty("spark.jobGroup.id", None)
        sc.setLocalProperty("spark.job.description", None)
        sc.setLocalProperty("spark.job.interruptOnCancel", None)

        # 标记真正的算法计算任务
        sc.setJobGroup("triangle", "Triangle Counting")

        start = perf_counter()

        triangles = count_triangles(edges)

        elapsed = perf_counter() - start
        sc.setLocalProperty("spark.jobGroup.id", None)
        sc.setLocalProperty("spark.job.description", None)
        sc.setLocalProperty("spark.job.interruptOnCancel", None)

        print(f"Dataset: {dataset}")
        print(f"Edges: {edge_count}")
        print(f"Triangles: {triangles}")
        print(f"Runtime: {elapsed:.6f}s")
        print(f"Application ID: {sc.applicationId}")
        print(f"Event Log: {log_dir}")
        print(f"Spark UI: {sc.uiWebUrl}")

        if args.keep_ui:
            input("Press Enter to stop Spark...")

    finally:
        sc.stop()


if __name__ == "__main__":
    main()
