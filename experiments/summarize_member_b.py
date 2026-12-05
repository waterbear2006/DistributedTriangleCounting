"""汇总原始重复试验，生成图表和中文实验结果；不填造未测量的数据。"""

import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median

from experiments.run_member_b import write_csv


def read_csv(path):
    with open(path, newline="", encoding="utf-8") as stream:
        return list(csv.DictReader(stream))


def is_base(row):
    return (row["ordering"] == "degree" and row["trim"] == "True"
            and row["cache"] == "True" and row["skew"] == "False"
            and int(row["partitions"]) == 8)


def table(headers, rows):
    return "\n".join(["| " + " | ".join(headers) + " |",
                      "| " + " | ".join(["---"] * len(headers)) + " |"]
                     + ["| " + " | ".join(map(str, row)) + " |" for row in rows])


def summarize(folder):
    folder = Path(folder)
    runs = read_csv(folder / "runs.csv")
    workloads = {r["config_id"]: r for r in read_csv(folder / "workloads.csv")}
    graphs = {r["dataset"]: r for r in read_csv(folder / "graphs.csv")}
    env = json.loads((folder / "environment.json").read_text())
    grouped = defaultdict(list)
    for row in runs:
        grouped[row["config_id"]].append(row)
    summaries = []
    for config, samples in grouped.items():
        if len(samples) != env["repeats"]:
            raise ValueError(f"Missing repetitions for {config}")
        first = samples[0]
        row = {k: first[k] for k in ["config_id", "dataset", "algorithm", "cores", "partitions",
                                     "ordering", "trim", "cache", "skew", "salts", "chunk_size", "triangles"]}
        times = [float(s["seconds"]) for s in samples]
        row.update(repeats=len(times), median_seconds=median(times), min_seconds=min(times),
                   max_seconds=max(times), serial_speedup=float(first["serial_seconds"]) / median(times))
        for field in ["shuffle_read_bytes", "shuffle_write_bytes", "max_stage_skew",
                      "executor_runtime_ms", "task_count", "stage_count"]:
            row[field] = median(float(s[field]) for s in samples)
        row["failed_tasks"] = sum(int(s["failed_tasks"]) for s in samples)
        row["retried_stages"] = sum(int(s["retried_stages"]) for s in samples)
        row.update({k: workloads[config][k] for k in ["forward_wedges", "request_records",
                    "probe_entries", "matched_requests", "max_forward_degree", "probe_partition_max_mean"]})
        summaries.append(row)
    for row in summaries:
        baseline = next((other for other in summaries if other["cores"] == "1" and
                         all(other[k] == row[k] for k in ["dataset", "algorithm", "partitions",
                                                         "ordering", "trim", "cache", "skew"])), None)
        row["parallel_speedup"] = baseline["median_seconds"] / row["median_seconds"] if baseline else ""
        row["parallel_efficiency"] = row["parallel_speedup"] / int(row["cores"]) if baseline else ""
    summaries.sort(key=lambda r: (r["dataset"], r["algorithm"], int(r["cores"]), r["config_id"]))
    write_csv(folder / "summary.csv", summaries)
    baseline = [r for r in summaries if r["cores"] == "4" and is_base(r) and r["dataset"] != "hotspot"]
    pairs = {}
    for r in baseline:
        pairs.setdefault(r["dataset"], {})[r["algorithm"]] = r
    comparisons = []
    for name, pair in pairs.items():
        w, f = pair["wedge"], pair["forward"]
        comparisons.append([name, f"{w['median_seconds']:.4f}", f"{f['median_seconds']:.4f}",
                            f"{w['median_seconds'] / f['median_seconds']:.2f}×",
                            f"{w['shuffle_write_bytes'] / 2**20:.3f}",
                            f"{f['shuffle_write_bytes'] / 2**20:.3f}"])
    ablations = [r for r in summaries if r["dataset"] == "ba_10000" and r["algorithm"] == "forward"
                 and r["cores"] == "4" and r["partitions"] == "8"]
    def label(row):
        if row["ordering"] == "id":
            return "仅 ID 排序"
        if row["trim"] == "False":
            return "关闭候选裁剪"
        if row["cache"] == "False":
            return "关闭内部缓存"
        if row["skew"] == "True":
            return "开启切块和加盐"
        return "默认 Forward"
    report = ["# 成员 B：Forward 与优化实验结果", "",
              f"完成时间（UTC）：{env['completed_utc']}。本报告由原始 CSV 自动生成。", "",
              "## 1. 实验范围与方法", "",
              f"Python {env['python'].split()[0]} / Spark {env['spark_version']} / Java 17 / WSL2。"
              f"共 {env['configurations']} 个配置，每个预热 1 次、正式测量 {env['repeats']} 次；"
              "以下耗时与 Shuffle 均取中位数。完整波动范围见 summary.csv，逐次结果见 runs.csv。", "",
              "计时从已清洗并缓存的输入开始，包括度数计算、边定向、邻接表构建、求交和最终计数；"
              "排除 Spark 启动、输入读取/清洗和缓存释放。每轮重新创建算法内部缓存，未跨轮复用前向邻接表。"
              "输入清洗另见 preprocessing.csv。串行基线包含构建邻接表，但不包含文件读取和清洗。", "",
              "运行在 local[1/2/4] 单机线程模式。并行度实验不是多机或多 Executor 扩展性证明。"
              "同一并行度内以固定随机顺序执行配置；每个配置连续重复三次，不能完全消除时间漂移。", "",
              "## 2. 数据与正确性", "",
              table(["数据", "节点", "清洗后边", "三角形", "去重记录", "自环"],
                    [[n, g["vertices"], g["edges"], g["triangles"], g["duplicate_edges"], g["self_loops"]]
                     for n, g in graphs.items()]), "",
              "全部正式测量均与自主实现的串行算法一致，否则运行器立即失败。"
              "SNAP ca-GrQc 额外核对 48,260 个三角形；压力图按构造有 19,200 个三角形。"
              "图生成只使用 NetworkX 的生成器，没有调用其三角形计数功能。", "",
              "## 3. Wedge 与 Forward（4 核、8 分区）", "",
              table(["数据", "Wedge 秒", "Forward 秒", "Wedge/Forward", "Wedge 写 MiB", "Forward 写 MiB"], comparisons), "",
              "比值大于 1 表示 Forward 更快。Shuffle Read/Write 来自 Event Log 的实际 Task Metrics；"
              "本地模式也有 Shuffle，但不能据此声称发生了相同规模的跨机器网络传输。", "",
              "![算法对比](comparison.png)", "",
              "## 4. 候选量与消融", "",
              table(["数据", "Wedge 候选", "Forward 候选", "减少比例"],
                    [[n, graphs[n]["wedge_candidates"], p["forward"]["forward_wedges"],
                      f"{1 - int(p['forward']['forward_wedges']) / int(graphs[n]['wedge_candidates']):.2%}"]
                     for n, p in pairs.items()]), "",
              table(["BA 10k 配置", "耗时秒", "写 MiB", "候选探测项", "最差阶段 max/median"],
                    [[label(r), f"{r['median_seconds']:.4f}", f"{r['shuffle_write_bytes']/2**20:.3f}",
                      r["probe_entries"], f"{r['max_stage_skew']:.2f}"] for r in ablations]), "",
              "候选量是 Σ C(d⁺(u),2)，probe_entries 是发送的邻居 ID 总项数；"
              "后者在关闭裁剪时增为 Σ d⁺(u)²，两者不能混用。workloads.csv 是小图离线精确结构统计，"
              "不是额外混入计时的 Spark action，也不是实测 Shuffle 字节。", "",
              "## 5. 并行度、分区与负载", "",
              table(["算法", "核数", "耗时秒", "对 1 核加速比", "并行效率"],
                    [[r["algorithm"], r["cores"], f"{r['median_seconds']:.4f}",
                      f"{r['parallel_speedup']:.3f}", f"{r['parallel_efficiency']:.1%}"]
                     for r in summaries if r["dataset"] == "ba_10000" and is_base(r)]), "",
              table(["Forward 分区", "耗时秒", "写 MiB"],
                    [[r["partitions"], f"{r['median_seconds']:.4f}", f"{r['shuffle_write_bytes']/2**20:.3f}"]
                     for r in sorted(summaries, key=lambda x: int(x["partitions"]))
                     if r["dataset"] == "ba_10000" and r["algorithm"] == "forward" and r["cores"] == "4"
                     and r["ordering"] == "degree" and r["trim"] == r["cache"] == "True" and r["skew"] == "False"]), "",
              table(["压力图加盐", "耗时秒", "探测分区 max/mean", "最差阶段任务 max/median", "写 MiB"],
                    [[r["skew"], f"{r['median_seconds']:.4f}", f"{float(r['probe_partition_max_mean']):.2f}",
                      f"{r['max_stage_skew']:.2f}", f"{r['shuffle_write_bytes']/2**20:.3f}"]
                     for r in summaries if r["dataset"] == "hotspot"]), "",
              "BA 图代表自然的度数倾斜。hotspot 是 K(80,240) 加右侧环、ID 乘 8 的对抗性哈希压力图，"
              "故意使未加盐的整数目标键落在一个分区；不能把它当成真实社交网络的性能证明。"
              "加盐只处理最终求交请求的分布，不解决前面度数/邻接表阶段的所有倾斜。", "",
              "![消融与扩展性](optimizations.png)", "",
              "## 6. 有效性边界", "",
              "- 小图中 Spark 调度、Python worker 和多次 Join 成本可能超过候选量减少的收益；不能承诺 Forward 总是更快。",
              "- 度数排序会增加端点度数关联的宽依赖，ID 排序省去这一步，但在 BA 图上可能产生更多候选。",
              "- 缓存有存取与释放成本，加盐会复制目标邻居集合；开关必须按数据和资源实测选择。",
              "- 单个前向邻接表仍需在一个 worker 中容纳，当前实现不声称支持任意超大高度节点。",
              "- 当前数据最大 49,975 条边，属于可复现实验规模；尚未证明百万/亿级图或多机扩展性。",
              f"- 正式试验失败 Task 合计 {sum(r['failed_tasks'] for r in summaries)}，重试 Stage 合计 {sum(r['retried_stages'] for r in summaries)}。"
              "若有重试，Shuffle 汇总包含已执行失败任务的实际代价。", "",
              "## 7. 证据文件", "",
              "`datasets.json`：来源、参数、SHA256；`environment.json`：运行环境及源码哈希；"
              "`graphs.csv`：清洗统计及串行基线；`runs.csv`：逐次测量；`summary.csv`：中位数及加速比；"
              "`tasks.csv` / `stages.csv`：任务与阶段明细；`workloads.csv`：逻辑中间量；"
              "`event_logs/`：原始 Spark 日志（本地保留、不提交 Git）。", ""]
    (folder / "report.md").write_text("\n".join(report), encoding="utf-8")
    plot(folder, pairs, summaries, ablations)
    print(f"Generated summary.csv, report.md and figures in {folder}")


def plot(folder, pairs, summaries, ablations):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    names = list(pairs)
    x = list(range(len(names)))
    fig, axes = plt.subplots(1, 2, figsize=(12, 4.6), layout="constrained")
    for algorithm, offset, color in [("wedge", -.18, "#475569"), ("forward", .18, "#0d9488")]:
        for ax, field, scale in [(axes[0], "median_seconds", 1), (axes[1], "shuffle_write_bytes", 2**20)]:
            ax.bar([v + offset for v in x], [pairs[n][algorithm][field] / scale for n in names],
                   width=.34, label=algorithm.title(), color=color)
    for ax in axes:
        ax.set_xticks(x, names, rotation=25, ha="right")
        ax.spines[["top", "right"]].set_visible(False)
        ax.legend(frameon=False)
        ax.grid(axis="y", alpha=.2)
        ax.set_axisbelow(True)
    axes[0].set_ylabel("Median runtime (seconds)")
    axes[1].set_ylabel("Median Shuffle Write (MiB)")
    fig.suptitle("Measured on Spark local[4], 8 partitions; median of repeated runs")
    fig.savefig(folder / "comparison.png", dpi=180)
    plt.close(fig)
    fig, axes = plt.subplots(1, 3, figsize=(14, 4.6), layout="constrained")
    labels = ["ID order" if r["ordering"] == "id" else "No trim" if r["trim"] == "False"
              else "No cache" if r["cache"] == "False" else "Salt/chunk" if r["skew"] == "True"
              else "Default" for r in ablations]
    axes[0].bar(labels, [r["median_seconds"] for r in ablations], color="#0d9488")
    axes[0].tick_params(axis="x", rotation=35)
    axes[0].set_title("BA 10k: independent ablations")
    axes[0].set_ylabel("Median runtime (seconds)")
    for algorithm, color in [("wedge", "#475569"), ("forward", "#0d9488")]:
        rows = sorted([r for r in summaries if r["dataset"] == "ba_10000"
                       and r["algorithm"] == algorithm and is_base(r)], key=lambda r: int(r["cores"]))
        axes[1].plot([int(r["cores"]) for r in rows], [r["parallel_speedup"] for r in rows],
                     "o-", label=algorithm.title(), color=color)
    axes[1].plot([1, 4], [1, 4], "--", color="#94a3b8", label="Ideal")
    axes[1].set(xlabel="Local worker threads", ylabel="Speedup vs same algorithm on 1 thread", xticks=[1, 2, 4])
    axes[1].legend(frameon=False)
    partition_rows = sorted([r for r in summaries if r["dataset"] == "ba_10000"
                            and r["algorithm"] == "forward" and r["cores"] == "4"
                            and r["ordering"] == "degree" and r["trim"] == r["cache"] == "True"
                            and r["skew"] == "False"], key=lambda r: int(r["partitions"]))
    axes[2].plot([int(r["partitions"]) for r in partition_rows],
                 [r["median_seconds"] for r in partition_rows], "o-", color="#0d9488")
    axes[2].set(xlabel="RDD partitions", ylabel="Median runtime (seconds)", title="BA 10k: Forward on 4 threads")
    for ax in axes:
        ax.spines[["top", "right"]].set_visible(False)
        ax.grid(axis="y", alpha=.2)
        ax.set_axisbelow(True)
    fig.savefig(folder / "optimizations.png", dpi=180)
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", required=True)
    summarize(parser.parse_args().input)
