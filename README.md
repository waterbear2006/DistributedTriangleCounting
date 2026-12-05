# 基于 Spark 的分布式三角形计数算法设计与优化

使用 **Python 3.10 + PySpark 3.5.3 + Java 17**，通过 Spark RDD 自主实现三角形计数。
没有调用 GraphX、GraphFrames 或 NetworkX 的三角形计数功能。
NetworkX 仅用于人工数据生成，Matplotlib 用于实验图表。

成员 A 的单机/Wedge 实现和历史结果保持原样；成员 B 的新增实现包含：

- 无向简单图清洗：严格校验、64 位节点 ID、去自环、无向边规范化和去重。
- Forward：按 `(度数, ID)` 建立全序，通过分布式邻接集合求交计数。
- 独立开关：度数/ID 排序、候选后缀裁剪、内部缓存、任务切块与目标键加盐、分区数。
- 真实 Spark 测试、SNAP/随机/BA 数据、消融/并行度/分区/负载实验及实际 Shuffle 指标。

## 先看结果

- [成员 B 实验报告（实测结果与图表）](results/member_b/full/report.md)
- [实验结论与答辩摘要（如何解释收益和负收益）](docs/member_b_findings.md)
- [算法原理、正确性证明、优化边界与答辩说明](docs/member_b_design.md)
- [逐次测量](results/member_b/full/runs.csv) / [汇总](results/member_b/full/summary.csv)
- [环境与源码校验](results/member_b/full/environment.json) / [依赖锁定](results/member_b/environment-lock.txt)
- [完整测试记录](results/member_b/verification.txt)
- [命令行清洗与 Forward 验证](results/member_b/cli_verification.txt) / [spark-submit 打包验证](results/member_b/submit_verification.txt)
- [实验结果交叉审计](results/member_b/full/audit.json) / [硬件信息](results/member_b/hardware.txt)

当前实验是 Spark `local[1/2/4]` 的单机并行实验，不能据此宣称获得多机扩展性。
运行规模、候选减少与实际耗时分别报告，优化可能带来负收益。

## 环境

推荐在 Linux 或 Windows 的 WSL2 Ubuntu 中运行，避免原生 Windows Hadoop 工具配置问题。
本次使用 WSL2 Ubuntu 22.04、OpenJDK 17。以下命令在 **WSL Bash** 中执行：

```bash
cd /mnt/d/DistributedTriangleCounting
# 尚未安装 Java/venv 时：sudo apt-get install openjdk-17-jre-headless python3-venv
python3 -m venv ~/.venvs/triangle-counting
source ~/.venvs/triangle-counting/bin/activate
python -m pip install -r requirements.txt
export PYTHONHASHSEED=0
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export SPARK_LOCAL_IP=127.0.0.1  # 仅本机 local 模式；集群不要设置为回环地址
```

精确重建本次依赖可改用 `pip install -r results/member_b/environment-lock.txt`。
所有 `python -m ...` 命令从项目根目录执行。

## 快速运行

```bash
# 生成随机图/BA 图/压力图，并下载 SNAP ca-GrQc；保存 SHA256 清单
python -m experiments.prepare_member_b

# 运行 Forward（自动清洗输入）
python -m src.forward --input data/member_b/ca-GrQc.txt \
  --master 'local[4]' --partitions 8 --diagnostics

# 单独清洗：输出为新的 Spark 目录，包含多个 part-* 文件；不会覆盖现有目录
python -m src.preprocess --input data/member_b/ca-GrQc.txt \
  --output data/member_b/ca-GrQc-clean --master 'local[4]' --partitions 8

# 运行全部正确性测试（包含真实 Spark，约数分钟以内，取决于机器）
PYTHONWARNINGS=ignore::ResourceWarning python -m unittest discover -s tests -v
```

默认遇到非法记录立即失败；只有显式 `--invalid skip` 才跳过非法行。
支持空行、`#` 注释、行末 `#` 注释、空白/Tab 分隔的两列整数；不自动猜测权重或 CSV 格式。
仅在自环中出现的节点清洗后不再出现在边列表；孤立节点不影响三角形计数。

## 复现实验

```bash
# 23 个配置：每个预热一次、正式测量三次。
# 使用新输出目录；程序拒绝覆盖已有测量结果。
python -m experiments.run_member_b --repeats 3 --output results/member_b/reproduction
python -m experiments.summarize_member_b --input results/member_b/reproduction
python -m experiments.verify_member_b_results --input results/member_b/reproduction
```

运行器在每次计数后与串行结果核对。统计包含输入清洗时间、算法时间、Shuffle Read/Write、
任务耗时、阶段耗时、逻辑中间数据规模和失败/重试计数。
输入清洗与算法分开计时；每轮算法内部缓存重新建立，释放不计入算法时间。
逐次测量持续写入 `timings.json`，每个 Spark Context 结束后解析原始 Event Log。

基线输入有默认 200,000 条原始有效边的上限，避免意外把大图加载到 Driver。
这个上限只限制需要串行参照的完整实验运行器；`src.forward` 本身分布式读图，不收集全图。

| 选项 | 默认 | 对比意义 |
| --- | --- | --- |
| `--ordering degree` / `--ordering id` | degree | 度数排序增加关联成本，但通常减少高度节点候选 |
| `--no-trim` | 不启用此参数，即开启裁剪 | 关闭后发送完整 F(u)，仍保证计数正确 |
| `--no-cache` | 不启用此参数，即开启缓存 | 关闭算法内部缓存；实验输入始终统一缓存 |
| `--skew` | 关闭 | 候选切块及目标键加盐，需付出目标集合复制成本 |
| `--chunk-size` / `--salts` | 256 / 4 | 每片候选上限与盐桶数量，仅 `--skew` 生效 |
| `--partitions` | 8 | 显式控制 Forward 的宽依赖分区数 |

上表参数适用于 `python -m src.forward`；完整矩阵由 `experiments/run_member_b.py` 定义。

## 集群入口

Forward 和预处理入口不强制覆盖 `spark-submit` 指定的 master。没有指定 master 时才回退到本地模式。
先将 `src/` 打成包含包目录的 zip，供 Executor 导入：

```bash
python -c 'from pathlib import Path; from zipfile import ZipFile; z=ZipFile("triangle_src.zip", "w"); [z.write(p, str(p)) for p in Path("src").glob("*.py")]; z.close()'
spark-submit --master yarn --deploy-mode client --py-files triangle_src.zip \
  src/forward.py --input hdfs:///graphs/edges.txt --partitions 128
```

要求 Driver/Executor 的 Python 与依赖兼容，输入 URI 对所有 Executor 可访问。
上述为兼容入口示例；本次没有实际多机集群，未验证 YARN 部署。完整实验矩阵有意固定为 local 模式。

## 目录

```text
src/
  serial.py              成员 A：串行 Wedge 基线
  wedge.py               成员 A：Spark Wedge
  preprocess.py          成员 B：统一输入契约与清洗 CLI
  forward.py             成员 B：Forward RDD DAG 与 CLI
  optimization.py        成员 B：参数、后缀裁剪、任务切块、加盐
experiments/
  prepare_member_b.py    人工数据、SNAP 下载、来源与 SHA256
  run_member_b.py        实验矩阵与正确性核对
  member_b_metrics.py    Spark Event Log 指标提取
  summarize_member_b.py  汇总、图表、中文报告
tests/                   原有测试及新增预处理/Forward/指标测试
docs/member_b_design.md  推导、复杂度、实现说明与答辩要点
results/member_b/full/   本次正式实验的原始与汇总证据
```

数据、虚拟环境、原始 Spark Event Log 不提交 Git；来源与校验值、原始测量 CSV、图表和报告保留。
旧的 `experiments.benchmark` / `profile_wedge` 继续服务成员 A 的实验；成员 B 使用新的独立入口。
