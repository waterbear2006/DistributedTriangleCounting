# 成员 B 剩余任务验收

本轮基于成员 A 的 `7e05d88` 完成统一 CLI、最新优化原理、README/复现说明和优化算法设计章节。没有改写历史性能实验数据。

## 验证结果

- `tests.txt`：WSL 中完整执行 `python -m unittest discover -s tests -v`，40 项测试全部通过（121.911 秒），包括独立 spark-submit 进程的 master 配置回归测试。
- `serial_without_spark.json`：Windows Python 直接运行纯串行入口，无需启动 Spark，计数为 2。
- `cli_all.json`：统一入口在 `local[2]`、2 分区下，Serial、Wedge、optimized Forward 各预热 1 次、测量 3 次，计数均为 2。
- `cli_legacy.json`：legacy Forward 使用同一输入和测量次数，计数为 2。
- `spark_submit.json`：通过 `--py-files triangle_src.zip main.py` 启动，计数为 2，输出 master 为 `local[1]`，确认入口尊重 spark-submit 配置。
- `checks.json`：上述结果的程序化检查及本轮源码/文档 SHA256。

输入为 `tests/fixtures/dirty_triangles.txt`，含重复边、反向边及自环，清洗后为 4 个节点、5 条边、2 个三角形。JSON 中的小图时间仅用于启动验证，不纳入正式性能结论。

## 实际命令

在仓库根目录、已安装依赖的 WSL 环境中，设置 `PYTHONHASHSEED=0`、`SPARK_LOCAL_IP=127.0.0.1` 和 `PYSPARK_PYTHON` 后运行：

```bash
PYTHONWARNINGS=ignore::ResourceWarning python -m unittest discover -s tests -v
python main.py --algorithm all --input tests/fixtures/dirty_triangles.txt --master 'local[2]' --partitions 2 --expected-triangles 2 --output results/member_b_completion/cli_all.json
python main.py --algorithm forward --variant legacy --input tests/fixtures/dirty_triangles.txt --master 'local[2]' --partitions 2 --expected-triangles 2 --output results/member_b_completion/cli_legacy.json
python -c 'from pathlib import Path; from zipfile import ZipFile; z=ZipFile("triangle_src.zip","w"); [z.write(p,p.as_posix()) for p in Path("src").glob("*.py")]; z.close()'
spark-submit --master 'local[1]' --conf spark.ui.enabled=false --conf spark.ui.showConsoleProgress=false --py-files triangle_src.zip main.py --algorithm forward --input tests/fixtures/dirty_triangles.txt --partitions 2 --expected-triangles 2 --repeats 1 --warmups 0 --output results/member_b_completion/spark_submit.json
```

以上输出已存在；重跑时改用新的输出路径。实际 Spark 为 3.5.3、Java 17，本机打包启动通过不代表完成多机部署验证。

首次打包验证暴露了 JVM 连接前读取 SparkConf 导致提交端 master 被默认值覆盖的问题，原记录保留在 spark_submit_before_fix.json/txt。统一入口现先初始化 gateway，再加载提交配置并判断回退值；独立进程回归测试覆盖该启动顺序。修复后打包重新验证的记录是 spark_submit.json/txt。
