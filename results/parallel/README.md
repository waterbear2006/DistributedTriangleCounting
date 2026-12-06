# BA100k optimized Forward strong scaling

Run from the repository root:

```bash
python -m experiments.benchmark_parallel --cores 1 2 4 --partitions 8 --repeats 3 --output results/parallel_reproduction
```

The script generates only BA100k if missing, verifies its existing manifest SHA256,
runs each core configuration in a fresh Spark context, warms up once, records three
measurements, checks the historical triangle count (4655), and audits task/stage metrics.
The final summary computes speedup against local[1] within this suite, efficiency, and
effective edges per second. Serial reference is measured separately for each core configuration.

Recorded execution environment: Linux workspace, Python 3.12.16, PySpark 3.5.3,
NetworkX 3.2.1, OpenJDK 21. This differs from the earlier Mac and WSL2 runs;
do not compare elapsed times across those environments as controlled speedups.
Spark local mode measures single-host parallelism, not multi-host scaling.
