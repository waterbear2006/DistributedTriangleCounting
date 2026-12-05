"""扩展实验输入：20万/50万/100万边及 SNAP 邮件通信图。"""

import gzip
import hashlib
import json
import urllib.request
from pathlib import Path

import networkx as nx

from experiments.generate_graph import save_graph


def main():
    root = Path("data/optimization")
    root.mkdir(parents=True, exist_ok=True)
    manifest = []
    old = Path("data/member_b/ba_10000.txt")
    if not old.exists():
        save_graph(nx.barabasi_albert_graph(10000, 5, seed=42), old)
    manifest.append(dict(name="ba_10000", path=str(old), source="synthetic", nodes=10000, k=5, seed=42))
    for kind, n in [("ba", 40000), ("ba", 100000), ("random", 100000), ("ba", 200000)]:
        path = root / f"{kind}_{n}.txt"
        if not path.exists():
            graph = (nx.barabasi_albert_graph(n, 5, seed=42) if kind == "ba"
                     else nx.gnm_random_graph(n, 5 * (n - 5), seed=42))
            save_graph(graph, path)
            del graph
        manifest.append(dict(name=path.stem, path=str(path), source="synthetic",
                             model=kind, nodes=n, edges=5 * (n - 5), k=5, seed=42))
        print(f"Prepared {path}", flush=True)
    url = "https://snap.stanford.edu/data/email-Enron.txt.gz"
    raw = root / "email-Enron.txt.gz"
    if not raw.exists():
        with urllib.request.urlopen(url, timeout=90) as response:
            data = response.read()
        gzip.decompress(data)
        raw.write_bytes(data)
    path = root / "email-Enron.txt"
    path.write_bytes(gzip.decompress(raw.read_bytes()))
    manifest.append(dict(name="email-Enron", path=str(path), source=url,
                         expected_triangles=727044,
                         compressed_sha256=hashlib.sha256(raw.read_bytes()).hexdigest()))
    for row in manifest:
        row["sha256"] = hashlib.sha256(Path(row["path"]).read_bytes()).hexdigest()
    output = Path("results/optimization/datasets.json")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"Saved {output}")


if __name__ == "__main__":
    main()
