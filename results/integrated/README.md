# 综合实验口径（阶段一）

运行 `python -m experiments.integrate_results` 重新生成 performance.csv。
本表只汇总已有结果，不产生新的实测数据，不覆盖原始 CSV。

| suite | 来源 | 对比范围 |
|---|---|---|
| a_mac | A 的四个 benchmark CSV | 同一图、同算法、同分区的核数对比 |
| b_original | member_b/full | 原始 Forward 与 Wedge、消融、核数实验 |
| b_pilot | optimization/pilot | BA10k 的四种 Forward 变体与 Wedge |
| b_scale | optimization/scale | 4 核、4 分区的规模实验 |
| b_partitions | optimization/partitions | BA40k 同分区的 Wedge/optimized 配对 |

保留原始数据集名称：A 的 ba_10k 对应 B 的 ba_10000，random 同理；名称对应不代表已经校验跨环境数据文件哈希。
A 的 CSV 未记录重复次数，留空（脚本默认 3 次但无法由 CSV 确认）。A 的 Spark 分区字段为输入分区数，宽依赖未显式传入分区数；B 显式控制宽依赖分区数。
B 的原始 Forward 标为 legacy_degree 等，以免与当前默认 optimized 混淆。
每套 B 实验的串行基准来自其自身 graphs.csv。

## 指标

- seconds：算法运行时间中位数；不包含输入清洗、Spark 启动、缓存预热。
- serial_speedup：同套实验串行时间 / 当前算法时间，小于 1 表示慢于串行。
- parallel_speedup：同套、同图、同算法变体、同分区的 local[1] 耗时 / local[p] 耗时。
- parallel_efficiency：parallel_speedup / cores。
- throughput_edges_per_second：有效无向边数 / 算法时间，是算法处理吞吐量而非磁盘读取速度。
- Shuffle 字节及阶段/任务数量等来自原始 Spark 指标；缺失留空，不当作零。
- 没有对应 local[1] 基准的配置不计算并行加速比与效率。

结构分析另使用 graph_analysis.csv、partition_analysis.csv 和 spark_profile.csv；
最后一份是独立 profiling，不与 benchmark 耗时直接配对。所有 Spark 实验均为 local 模式。

## 下一阶段

BA100k 优化 Forward 固定分区数，补 local[1/2/4]（资源允许再测 8），每配置预热 1 次、正式 3 次。
本表不跨 suite 计算加速比，也不将 A 与 B 的绝对时间直接比较。

新增 parallel_workspace：BA100k optimized Forward，固定 8 分区，1/2/4 核，
三个配置各三次测量；来源 results/parallel/summary.csv。独立 Linux 环境，
串行参考每配置单独测量，禁止与其他 suite 混算。
