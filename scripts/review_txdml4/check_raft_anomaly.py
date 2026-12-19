#!/usr/bin/env python3
import ast
import json
import sys
from pathlib import Path

d = json.loads(Path(sys.argv[1]).read_text())
a = d["raft"]["anomalies"][0]
s = a.split("raft: final 3-node divergence: ", 1)[1]
nodes = ast.literal_eval(s)
print("node ids:", sorted(nodes))
vals = list(nodes.values())
print("all three node dumps identical:", all(v == vals[0] for v in vals))
for k, v in nodes.items():
    print(f"node {k}: main_rows={len(v[0])} copy_rows={len(v[1])}")
