# 基于 Spark 的分布式三角形计数算法设计与优化

Python + PySpark RDD 自主实现 Serial Wedge、Spark Wedge 和 Forward，不调用图计算库的三角形计数功能。NetworkX 仅用于数据生成。
当前默认 Forward 为 **Messages 定向 + Partitioner 复用 + 候选后缀裁剪**，保留旧实现及独立开关。

## 环境与首次运行

推荐 Linux / WSL2 Ubuntu，Python 3.10、Java 17、PySpark 3.5.3。A 新增的并行实验使用 Python 3.12 / Java 21 的独立 Linux 环境，绝对耗时不可跨环境直接比较。
以下命令为 Bash，在项目根目录执行（Windows 项目路径示例 `/mnt/d/DistributedTriangleCounting`）：

```bash
# 系统未安装时：sudo apt-get install openjdk-17-jre-headless python3-venv
python3 -m venv ~/.venvs/triangle-counting
source ~/.venvs/triangle-counting/bin/activate
python -m pip install -r requirements.txt
export PYTHONHASHSEED=0
export PYSPARK_PYTHON="$VIRTUAL_ENV/bin/python"
export SPARK_LOCAL_IP=127.0.0.1  # 仅本机 local 模式

# 内置小图含重复、反向边和自环，无需下载；三个算法都应返回 2
python main.py --algorithm all --input tests/fixtures/dirty_triangles.txt \
  --master 'local[2]' --partitions 2 --expected-triangles 2
```

纯串行不依赖 PySpark 或 Java：

```bash
python main.py --algorithm serial --input tests/fixtures/dirty_triangles.txt
```

## 统一算法入口

`python main.py` 与 `python -m src` 等价，`python main.py --help` 查看完整参数。
输入自动去自环、规范化、去重；默认非法行报错，显式 `--invalid skip` 可跳过。
支持两列整数、空白/Tab 分隔、空行及 # 注释。节点 ID 限定 signed 64-bit，计数采用任意精度 Python int。

```bash
# data 不随 Git 分发；先生成/下载 ca-GrQc、小图
python -m experiments.prepare_member_b

python main.py --algorithm forward --input data/member_b/ca-GrQc.txt \
  --master 'local[4]' --partitions 4 --variant optimized --diagnostics
python main.py --algorithm forward --input data/member_b/ca-GrQc.txt \
  --master 'local[4]' --partitions 4 --variant legacy
python main.py --algorithm wedge --input data/member_b/ca-GrQc.txt \
  --master 'local[4]' --partitions 4 --output results/my_wedge.json
```

输出 UTF-8 JSON，包含逐次时间与中位数。`--output` 拒绝覆盖已有文件，未指定则打印结果。
`--expected-triangles` 不匹配时返回非零退出码。默认预热一次、测量三次。
serial/all 只接受 Driver 本地文件、gzip 文件或 Spark part-* 目录；Spark 单算法支持 Hadoop URI。
all 模式逐次核对三种算法计数；串行输入有默认上限，确认资源充足后可显式调高。

| Forward 变体 | construction | 复用 partitioner |
| --- | --- | --- |
| legacy | joins | 否 |
| messages | messages | 否 |
| partitioned | joins | 是 |
| optimized（默认） | messages | 是 |

| 参数 | 默认 | 含义 |
| --- | --- | --- |
| --ordering degree/id | degree | 度数+ID / 纯ID全序 |
| --no-trim | 不指定，即开启裁剪 | 关闭候选后缀裁剪 |
| --no-cache | 不指定，即开启缓存 | 关闭算法内部缓存，输入仍统一缓存 |
| --skew | 关闭 | 候选切块及目标加盐 |
| --salts / --chunk-size | 4 / 256 | 盐桶数与候选片段上限 |
| --construction messages/joins | messages | 手动选构建方式；不能与 --variant 同用 |
| --no-reuse-partitioner | 不指定，即开启复用 | 手动关闭复用；不能与 --variant 同用 |
| --partitions | 8 | 显式控制 Spark 算法宽依赖分区 |
| --repeats / --warmups | 3 / 1 | 正式次数/预热次数 |
| --max-serial-edges | 200000 | serial/all 去重前有效边记录上限 |

纯 ID 排序不需要构建度数，construction 此时不影响执行；加盐改变键，自动退回按盐键重新分区。

## 指标与实验入口

统一 CLI 负责算法运行和核对，完整性能矩阵仍由 experiments 提供。

| 指标 | 位置与口径 |
| --- | --- |
| 运行时间 | CLI seconds：算法时间中位数，含邻接构建，不含清洗、预热与缓存释放 |
| 吞吐量 | throughput_edges_per_second = 清洗后边数 / seconds，不是读盘速度 |
| 与单机比较 | --algorithm all：serial_speedup = T_serial / T_algorithm |
| 并行加速比 | benchmark_parallel：同图、变体、分区的 T_local[1] / T_local[p] |
| 并行效率 | 上述加速比除以 p；CLI 缺失1核基准时输出 null |
| Shuffle / 任务差异 | 实验 Event Log → runs.csv、tasks.csv、stages.csv，CLI 不伪造这些指标 |

## 复现路径

详见 [完整复现说明](docs/reproduce.md)。所有实测 Spark 运行均为 local 模式，未验证多机扩展性。

```bash
python -m experiments.prepare_member_b
python -m experiments.prepare_optimization
python -m experiments.benchmark_optimization --datasets ba_10000 \
  --variants wedge legacy messages partitioned optimized --partitions 4 \
  --output results/reproduction/pilot
python -m experiments.verify_optimization --input results/reproduction/pilot
python -m experiments.benchmark_parallel --cores 1 2 4 --partitions 8 --repeats 3 \
  --output results/reproduction/parallel
python -m experiments.integrate_results --output results/reproduction/performance.csv
```

integrate_results 默认读取仓库固定历史目录，不会自动发现 reproduction 下的新测量；新实验查看各自 summary.csv。
不同 suite 不混算加速比。历史结果、源码快照不随当前代码更新而改写。

## 结果与设计

- [统一指标表](results/integrated/performance.csv) / [指标口径](results/integrated/README.md)
- [优化实验汇总](results/optimization/all_summary.csv) / [审计](results/optimization/audit.json)
- [A 补充的并行实验](results/parallel/summary.csv) / [环境说明](results/parallel/README.md)
- [实验图表](results/figures/README.md)
- [最新优化原理与工程说明](docs/member_b_design.md)
- [优化算法设计章节](docs/optimization_algorithm_chapter.md)
- [初始版历史报告](results/member_b/full/report.md)：其中 Forward 为 legacy，不是当前默认版

当前优化版已在 999,975 条边的 BA 图和 Enron 邮件网络上验证，性能结论以对应配置和环境为限。

## 测试与 spark-submit

```bash
PYTHONWARNINGS=ignore::ResourceWarning python -m unittest discover -s tests -v
python -c 'from pathlib import Path; from zipfile import ZipFile; z=ZipFile("triangle_src.zip","w"); [z.write(p,p.as_posix()) for p in Path("src").glob("*.py")]; z.close()'
spark-submit --master 'local[2]' --py-files triangle_src.zip main.py \
  --algorithm forward --input tests/fixtures/dirty_triangles.txt --partitions 2 --expected-triangles 2
```

master 优先级为 CLI --master > spark-submit > local[2]。集群使用共享输入 URI，并取消本机用的 SPARK_LOCAL_IP=127.0.0.1；Driver/Executor Python 需兼容。
实际验证为本机 spark-submit 打包，未验证 YARN 部署。老的 src.forward/src.preprocess 入口仍兼容。

## 目录

```text
main.py / src/__main__.py   统一启动方式
src/cli.py                 清洗、算法调度、计时、JSON、输入上限
src/serial.py, wedge.py     基线算法
src/forward.py             ForwardPlan，两种定向构建路径
src/optimization.py        参数、裁剪、切块、加盐、求交
src/preprocess.py          简单图清洗契约
experiments/               性能矩阵、数据、审计、汇总、图表
tests/fixtures/            可直接运行的小型演示数据
results/                   已记录的实验结果
```
