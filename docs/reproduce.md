# 数据准备、运行与实验复现

## 1 约定

从仓库根目录在 Linux/WSL Bash 执行，先按 README 激活 Python 虚拟环境并设置 PYTHONHASHSEED=0、PYSPARK_PYTHON。
本地模式可设置 SPARK_LOCAL_IP=127.0.0.1，部署集群时取消该设置。
数据集和原始 Event Log 不随 Git 分发；CSV、清单、源码快照、图表是历史证据。
所有示例的测量输出目录应是新的空目录；已有结果不覆盖，重复执行请换目录名。

## 2 无需下载的算法验证

```bash
python main.py --algorithm all --input tests/fixtures/dirty_triangles.txt \
  --master 'local[2]' --partitions 2 --expected-triangles 2 \
  --output results/reproduction/cli_all.json
python main.py --algorithm forward --input tests/fixtures/dirty_triangles.txt \
  --master 'local[2]' --variant legacy --partitions 2 --expected-triangles 2
PYTHONWARNINGS=ignore::ResourceWarning python -m unittest discover -s tests -v
```

all 默认在同一次运行中测串行/Wedge/Forward，输出三次样本、中位时间、吞吐量和串行加速比。它用于验证与简单比较，不替代完整的随机交错实验矩阵。

## 3 数据准备

```bash
python -m experiments.prepare_member_b
python -m experiments.prepare_optimization
```

| 清单 | 内容 |
| --- | --- |
| results/member_b/datasets.json | 随机/BA 1k与10k、压力图、SNAP ca-GrQc |
| results/optimization/datasets.json | BA10k/40k/100k/200k、random100k、SNAP email-Enron |

synthetic 数据固定 seed=42；最大 BA200k 有999,975条边，random100k与BA100k均499,975条边。
真实数据下载地址分别为 https://snap.stanford.edu/data/ca-GrQc.txt.gz 和 https://snap.stanford.edu/data/email-Enron.txt.gz 。
脚本保存来源和 SHA256。清单生成/下载动作可能写入对应清单；不要用不同生成参数覆盖历史数据后仍引用旧结果。
数据已存在时先核对清单；只有数据内容一致才适合比较算法结果，运行时间不要求逐位一致。

## 4 当前四种 Forward 变体消融

```bash
python -m experiments.benchmark_optimization --datasets ba_10000 \
  --variants wedge legacy messages partitioned optimized --partitions 4 --cores 4 \
  --repeats 3 --output results/reproduction/pilot
python -m experiments.verify_optimization --input results/reproduction/pilot
```

每配置先预热一次，再按固定随机种子逐轮交错配置。旧版 joins/不复用、新版 messages/复用显式设定，不依赖默认值。
运行器保存当前 src/ 与 experiments/ 的 source.zip，verify_optimization 对冻结源码校验，不要求未来工作区一直不变。

## 5 规模与真实图

```bash
python -m experiments.benchmark_optimization \
  --datasets ba_40000 ba_100000 random_100000 ba_200000 email-Enron \
  --variants legacy optimized --partitions 4 --cores 4 --repeats 3 \
  --output results/reproduction/scale
python -m experiments.verify_optimization --input results/reproduction/scale
```

默认串行参照允许最多2,100,000条有效原始记录，先在Driver计算参照，随后释放本地图，再运行Spark。这个实验上限不同于统一CLI的200,000条保护值。
算法本身不收集全图；包含串行基准的实验运行器仍需足够Driver内存。Enron额外核对727,044个三角形。

## 6 Wedge/Forward 相同分区比较

```bash
python -m experiments.benchmark_optimization --datasets ba_40000 \
  --variants wedge optimized --partitions 2 4 8 --cores 4 --repeats 3 \
  --output results/reproduction/partitions
python -m experiments.verify_optimization --input results/reproduction/partitions
```

历史运行中Wedge在少分区配置出现溢写，单轮可能耗时较长。不要把超时/未完成结果记为零，也不要只挑最差Wedge配置计算优势。

## 7 A 的大规模并行度实验

```bash
python -m experiments.benchmark_parallel --cores 1 2 4 --partitions 8 --repeats 3 \
  --output results/reproduction/parallel
```

该脚本校验BA100k数据清单，每个核数使用新的Spark进程与Context，运行optimized，自动执行结果审计。最终summary.csv包含运行时间、吞吐量、串行对比、Spark并行加速比和效率。
仓库 results/parallel 是A的独立Linux环境结果；在本机重跑得到新suite，不能与旧环境混算。

## 8 初始成员B实验（历史版本）

```bash
python -m experiments.run_member_b --repeats 3 --output results/reproduction/original
python -m experiments.summarize_member_b --input results/reproduction/original
python -m experiments.verify_member_b_results --input results/reproduction/original
```

run_member_b 明确固定 construction=joins、reuse_partitioner=False，重跑的是初始实验路径。
verify_member_b_results 校验的是运行当时工作区源码字节，因此应在测量之后、修改代码之前执行。它不适合直接审计已随工程升级改变源码的历史 results/member_b/full：那会报 Source changed，而不是结果本身计数错误。
优化与并行实验采用source.zip快照，可独立审计。检查历史数据必须先准备对应输入；仅git clone没有data，不能直接校验数据SHA256。

## 9 统一指标与图表

```bash
python -m experiments.integrate_results --output results/reproduction/performance.csv
python -m experiments.visualize_results --output results/reproduction/figures
```

这两个脚本读取仓库固定历史suite，汇总/绘制现有记录，不运行新的性能测量，也不会自动摄取reproduction下的新实验。新实验结果先查看自己的summary.csv；如果要纳入新的综合suite，需要显式调整集成源，不能覆盖旧CSV冒充原记录。
A原始Mac、B的WSL及新增Linux并行实验分别保留suite标识。seconds为算法中位时间；吞吐量为有效边/seconds；缺失并行1核参照时指标留空/null。

## 10 结果文件与检查

| 文件 | 用途 |
| --- | --- |
| datasets.json / environment.json | 数据来源、SHA256、环境和配置 |
| source.zip | 优化/并行实验测量时的源码 |
| graphs.csv | 清洗统计、候选量及串行参照 |
| timings.json / runs.csv | 逐次原始时间 / 加上日志指标后的记录 |
| summary.csv | 中位数、波动范围、配置对比 |
| tasks.csv / stages.csv | Shuffle、溢写、任务/阶段耗时 |
| audit.json | 计数、重复次数、三层字节汇总、数据/源码哈希核验 |

Spark启动、输入清洗、缓存释放不在算法时间内；必要的度数/邻接/定向计算在内。诊断统计单独运行。三次测量不是置信区间，只提供样本及范围。

## 11 spark-submit 与旧入口

```bash
python -c 'from pathlib import Path; from zipfile import ZipFile; z=ZipFile("triangle_src.zip","w"); [z.write(p,p.as_posix()) for p in Path("src").glob("*.py")]; z.close()'
spark-submit --master 'local[2]' --py-files triangle_src.zip main.py \
  --algorithm forward --input tests/fixtures/dirty_triangles.txt --partitions 2 --expected-triangles 2
```

不传CLI --master时尊重spark-submit；无任何master配置才回退local[2]。将master改成集群地址并使用共享Hadoop URI是兼容路径示例，不是本项目已经验证过的多机结论。
旧 src.forward CLI、src.preprocess 清洗入口和A的原实验脚本仍保留；推荐以main.py进行新的手动算法运行。
