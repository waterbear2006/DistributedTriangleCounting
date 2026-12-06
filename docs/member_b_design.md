# 最新 Forward 优化原理与工程实现

本文对应当前 src/forward.py、src/optimization.py 和 src/cli.py。
[课程报告章节](optimization_algorithm_chapter.md)给出完整推导；[复现说明](reproduce.md)给出命令。

## 输入与正确性

输入必须已去自环、规范化、去重。rank(u)=(d(u),u) 是严格全序，F(u) 为 rank 更大的邻居。
T = Σ_(u→v) |F(u)∩F(v)|。三角形 a<b<c 只在 a→b 求交时发现 c，所以不用除以3。
Python int 不会发生固定宽度整数溢出。直接调用算法函数必须自己满足清洗契约，统一入口会自动清洗。

## 变体映射

| variant | construction | reuse_partitioner |
| --- | --- | --- |
| legacy | joins | false |
| messages | messages | false |
| partitioned | joins | true |
| optimized（当前默认） | messages | true |

results/member_b/full 为初始 legacy；experiments.run_member_b 已显式固定历史路径。
其他优化开关独立，四个名字只设置上表两个参数。

## Messages：两轮聚合替换端点度数 Join

旧流程：degree reduce → Join degree(u) → 换键 → Join degree(v) → 定向 → 聚合 F(u)。
新流程：

```text
clean edges
  → 双向邻接记录
  → combineByKey 得到 N(u)，d(u)=len(N(u))
  → 向每个邻居 v 发送 (d(u),u)
  → 按 v combineByKey 得到所有邻居 rank
  → d(v)=收到的消息数
  → 过滤 rank(v)<rank(u)，按 rank 排序，得到 F(v)
```

由于输入是简单图，每个原邻居恰发一条消息，故接收数量就是原图度数，不需要关联独立度数表。
第二轮的度数必须在定向过滤前计算。两种构建方式产生相同 F(u)，只改变执行计划。
每轮消息总量 O(m)，没有收集全局度数表或全图到 Driver。

代码对应 _degree_messages 和 _select_forward。过滤在排序前完成。
保留节点 key 的 mapPartitions 标记 preservesPartitioning=True，随后的 filter 也保留分区。
新版缓存 F(u)；旧版可同时缓存度数表和 F(u)。

## Partitioner 复用：只移动请求

聚合后的 F(u) 已按节点哈希分区。目标用 mapValues(frozenset) 生成，不改变 key 与 partitioner。
请求从来源 u 改为目标 v，所以必须 partitionBy(p)。两边此时具有相同哈希分区器。
PySpark 3.5.3 的 Join 可通过保留分区的 union/groupByKey 就地匹配，不再搬运目标邻接集合。

这里仍有请求 Shuffle，以及前置的邻接聚合；不能称为零 Shuffle。
改变键后不能虚假声明保留原 partitioner，否则会导致跨分区匹配遗漏。
加盐把键改为 (v,salt)，因此自动走常规重新分区路径，复用开关此时不生效。

## 其他开关与代价

| 开关 | 原理 | 交互与边界 |
| --- | --- | --- |
| degree/id | 度数+ID 或纯ID全序 | ID 模式不执行度数构建，construction 不生效 |
| trim | 只发送目标 v 后面的 F(u) 后缀 | F(v) 全大于 v，裁剪不漏计 |
| cache | MEMORY_AND_DISK 缓存复用 RDD | 每轮重建，退出释放；关闭时 Spark 仍可能复用 Shuffle 文件 |
| skew | 不重叠候选切块，按 (v,(u+chunk)%salts) 分发 | 目标复制 salts 份；可能更慢，不能解决所有前置倾斜 |
| partitions | 控制宽依赖分区数 | 太少会溢写，太多会增加短任务 |

不裁剪时传输候选 ID 项数为 Σd⁺(u)²，裁剪后为 ΣC(d⁺(u),2)。
逻辑项数不等于 Shuffle Records 的序列化批次数，更不等于字节数。

## 已有实测与限制

| 同套、同配置实验 | legacy | optimized | 来源 |
| --- | --- | --- | --- |
| BA10k，4核4分区，中位耗时 | 3.4075 s | 1.8551 s | optimization/pilot/summary.csv |
| 同配置任务/阶段 | 36 / 6 | 16 / 4 | 同上 |
| BA100k，499,975边 | 8.3535 s | 4.5962 s | optimization/scale/summary.csv |
| BA200k，999,975边 | 13.9960 s | 9.2648 s | 同上 |
| Enron，183,831边 | 4.3822 s | 2.3139 s | 同上 |

pilot 的 messages-only 为1.7724秒，略快于组合版，不能宣称两个优化的耗时收益总能叠加。
候选规模有 O(m√m) 上界，但这不是 Spark 总耗时界。
新版在过滤前仍需物化完整邻接/邻居 rank 列表，单点内存 O(d(u))；切块只限制最终请求。
全部性能证据来自单机 local 模式，未做多机网络、容错或任意极高度节点验证。

## 统一入口

python main.py 与 python -m src 复用现有算法。serial/all 有 Driver 本地有效边记录上限；
wedge/forward 用 textFile 分布式读图。all 核对每次计数及清洗后的边数/节点数。
ForwardPlan 构建也纳入算法计时，diagnostics 额外 action 单独计时。
seconds、throughput_edges_per_second、serial_speedup 对接 A 的统一指标名；
单次 CLI 没有1核参照，parallel_speedup/parallel_efficiency 置 null，使用 benchmark_parallel 获得配对结果。
输出排他创建，失败不写成功 JSON。旧入口保留兼容。
