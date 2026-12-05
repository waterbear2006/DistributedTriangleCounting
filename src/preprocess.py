"""无向简单图输入契约：64 位整数 ID、去自环、规范化、去重。

算法层接收清洗后的 RDD；不要在每次算法计时内重复清洗。
支持 SNAP 的 # 注释、空行、空白分隔，以及行末 # 注释。
"""

import argparse
import json
from numbers import Integral


def normalize_edge(edge):
    if len(edge) != 2:
        raise ValueError(f"Expected two vertex IDs: {edge!r}")
    u, v = edge
    if any(isinstance(x, bool) or not isinstance(x, Integral)
           or not -(1 << 63) <= x < (1 << 63) for x in (u, v)):
        raise ValueError(f"Vertex IDs must be signed 64-bit integers: {edge!r}")
    u, v = int(u), int(v)
    return None if u == v else (min(u, v), max(u, v))


def parse_record(line, invalid="error"):
    """返回有界状态标签，允许分布式统计，不收集原始输入。"""
    if invalid not in ("error", "skip"):
        raise ValueError("invalid must be error or skip")
    content = line.lstrip("\ufeff").split("#", 1)[0].strip()
    if not content:
        return "ignored", None
    try:
        fields = content.split()
        if len(fields) != 2:
            raise ValueError("expected exactly two columns")
        edge = normalize_edge(tuple(int(x) for x in fields))
        return ("self_loop", None) if edge is None else ("edge", edge)
    except (ValueError, TypeError) as exc:
        if invalid == "skip":
            return "invalid", None
        raise ValueError(f"Invalid edge-list record {line[:160]!r}: {exc}") from exc


def clean_local(edges):
    """仅供小图/串行基线使用。"""
    return sorted({e for raw in edges if (e := normalize_edge(raw)) is not None})


def load_local(path, invalid="error"):
    with open(path, encoding="utf-8-sig") as stream:
        return sorted({edge for line in stream
                       for status, edge in [parse_record(line, invalid)]
                       if status == "edge"})


def clean_edges(edges, partitions=None):
    partitions = edges.getNumPartitions() if partitions is None else partitions
    if partitions < 1:
        raise ValueError("partitions must be positive")
    return edges.map(normalize_edge).filter(lambda e: e is not None).distinct(partitions)


def read_edges(sc, path, partitions=8, invalid="error"):
    if partitions < 1 or invalid not in ("error", "skip"):
        raise ValueError("positive partitions and invalid=error|skip required")
    return (sc.textFile(str(path), minPartitions=partitions)
            .map(lambda line: parse_record(line, invalid))
            .filter(lambda record: record[0] == "edge")
            .values().distinct(partitions))


def main():
    from pyspark import SparkConf, SparkContext, StorageLevel
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    parser.add_argument("--output", required=True, help="New Spark output directory")
    parser.add_argument("--master", default=None, help="Omit to honor spark-submit")
    parser.add_argument("--partitions", type=int, default=8)
    parser.add_argument("--invalid", choices=["error", "skip"], default="error")
    args = parser.parse_args()
    if args.partitions < 1:
        parser.error("partitions must be positive")
    conf = SparkConf().setAppName("CleanTriangleInput")
    if args.master:
        conf.setMaster(args.master)
    elif not conf.contains("spark.master"):
        conf.setMaster("local[2]")
    with SparkContext(conf=conf) as sc:
        tagged = sc.textFile(args.input).map(
            lambda line: parse_record(line, args.invalid)
        ).persist(StorageLevel.MEMORY_AND_DISK)
        cleaned = None
        try:
            counts = dict(tagged.keys().countByValue())  # 最多四个状态
            cleaned = tagged.filter(lambda x: x[0] == "edge").values().distinct(
                args.partitions).persist(StorageLevel.MEMORY_AND_DISK)
            counts["unique_edges"] = cleaned.count()
            counts["duplicate_edges"] = counts.get("edge", 0) - counts["unique_edges"]
            cleaned.map(lambda e: f"{e[0]} {e[1]}").saveAsTextFile(args.output)
            print(json.dumps(counts, ensure_ascii=False, sort_keys=True))
        finally:
            if cleaned is not None:
                cleaned.unpersist()
            tagged.unpersist()


if __name__ == "__main__":
    main()
