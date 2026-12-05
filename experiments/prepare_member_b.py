"""生成确定性实验数据，下载 SNAP，记录来源/参数/SHA256。"""

import argparse
import gzip
import hashlib
import json
import urllib.request
from pathlib import Path

import networkx as nx

from experiments.generate_graph import save_graph


SNAP_URL = "https://snap.stanford.edu/data/ca-GrQc.txt.gz"


def prepare(root=Path("data/member_b")):
    root.mkdir(parents=True, exist_ok=True)
    manifest = []
    for n in [1000, 10000]:
        for kind in ["random", "ba"]:
            m = 5 * (n - 5)
            graph = (nx.gnm_random_graph(n, m, seed=42) if kind == "random"
                     else nx.barabasi_albert_graph(n, 5, seed=42))
            path = root / f"{kind}_{n}.txt"
            save_graph(graph, path)
            manifest.append(dict(name=path.stem, path=str(path), source="synthetic",
                                 model=kind, nodes=n, edges=m, k=5, seed=42))
    # 压力图：K(80, 240) + 右侧环。大量求交请求流向同一组目标。
    # 恰有 80*240 个三角形（每条环边与任一左侧点），用于检验加盐。
    graph = nx.complete_bipartite_graph(80, 240)
    graph.add_edges_from((80 + i, 80 + (i + 1) % 240) for i in range(240))
    # 对抗性哈希倾斜：整数 ID 均为 8 的倍数，未加盐时目标集中于一个分区。
    # 明确区分该人工压力图与 BA 图的自然度数倾斜。
    graph = nx.relabel_nodes(graph, lambda node: node * 8)
    path = root / "hotspot.txt"
    save_graph(graph, path)
    manifest.append(dict(name="hotspot", path=str(path), source="synthetic",
                         model="K(80,240)+cycle(240); IDs multiplied by 8", expected_triangles=19200))
    raw = root / "ca-GrQc.txt.gz"
    if not raw.exists():
        with urllib.request.urlopen(SNAP_URL, timeout=90) as response:
            payload = response.read()
        gzip.decompress(payload)  # 校验压缩文件后才保存
        raw.write_bytes(payload)
    path = root / "ca-GrQc.txt"
    path.write_bytes(gzip.decompress(raw.read_bytes()))
    manifest.append(dict(name="ca-GrQc", path=str(path), source=SNAP_URL,
                         page="https://snap.stanford.edu/data/ca-GrQc.html",
                         model="arXiv collaboration network", expected_triangles=48260,
                         compressed_sha256=hashlib.sha256(raw.read_bytes()).hexdigest()))
    for row in manifest:
        row["sha256"] = hashlib.sha256(Path(row["path"]).read_bytes()).hexdigest()
        row["bytes"] = Path(row["path"]).stat().st_size
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", default="results/member_b/datasets.json")
    args = parser.parse_args()
    rows = prepare()
    path = Path(args.output)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(rows, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Prepared {len(rows)} datasets; manifest: {path}")


if __name__ == "__main__":
    main()
