"""Forward 的独立实验参数与求交任务划分。"""

from dataclasses import dataclass


@dataclass(frozen=True)
class ForwardOptions:
    partitions: int = 8
    ordering: str = "degree"   # degree: (degree, ID); id: ID
    trim: bool = True          # 只传输排序在目标节点之后的邻居
    cache: bool = True         # 复用度数、定向邻接表
    skew: bool = False        # 候选列表切块 + 目标键加盐
    salts: int = 4
    chunk_size: int = 256
    construction: str = "messages"  # messages: 两次邻接聚合；joins: 原始端点 Join
    reuse_partitioner: bool = True  # 目标集合留在已有分区，只重分区求交请求

    def __post_init__(self):
        if self.ordering not in ("degree", "id"):
            raise ValueError("ordering must be degree or id")
        if self.construction not in ("messages", "joins"):
            raise ValueError("construction must be messages or joins")
        if min(self.partitions, self.salts, self.chunk_size) < 1:
            raise ValueError("partitions, salts and chunk_size must be positive")


def make_requests(record, options):
    """每个请求带一份互不重叠的候选片段，不改变三角形计数。

    加盐把同一目标 v 的不同来源/片段分散到不同分区；代价是目标
    F(v) 被复制 salts 份。它不解决单个邻接表本身装不下内存的问题。
    """
    u, neighbors = record
    for i, v in enumerate(neighbors):
        start = i + 1 if options.trim else 0
        if start == len(neighbors):
            continue
        if options.skew:
            for chunk, offset in enumerate(range(start, len(neighbors), options.chunk_size)):
                yield ((v, (u + chunk) % options.salts),
                       neighbors[offset:offset + options.chunk_size])
        else:
            yield v, neighbors[start:]


def make_targets(record, options):
    v, neighbors = record
    members = frozenset(neighbors)
    if options.skew:
        for salt in range(options.salts):
            yield (v, salt), members
    else:
        yield v, members


def intersection_size(record):
    _, (candidates, members) = record
    # 流式成员测试，不构建交集结果；Python int 为任意精度，不会 32 位溢出。
    return sum(1 for w in candidates if w in members)
