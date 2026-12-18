#!/usr/bin/env python3
"""Inventory analysis helper for restructure maps (B0).

Reads `split_rs.py inventory` JSON and prints top-level items with sizes,
plus optional keyword-based cluster suggestions. Used to build the
mapping files under tools/restructure/maps/. Not needed by the leader's
rerun (README.md); it exists so the maps are reproducible.
"""
import json
import re
import sys
from collections import Counter, defaultdict

KEYWORDS = [
    ("window", ["window", "frame_", "_frame", "over(", "partition_by"]),
    ("aggregate", ["agg", "group_by", "groupby", "accum", "partial", "finalize"]),
    ("join", ["join", "asof", "merge_join"]),
    ("scan", ["scan", "project", "select", "chunk", "filter", "eval_"]),
    ("set_op", ["union", "intersect", "except", "set_op", "values"]),
    ("dml_insert", ["insert", "upsert", "copy_in"]),
    ("dml_update", ["update", "delete"]),
    ("ddl", ["alter", "create", "drop", "truncate", "ddl"]),
    ("txn", ["tx", "commit", "rollback", "begin", "savepoint", "lock"]),
    ("sample_by", ["sample"]),
    ("latest", ["latest"]),
    ("subquery", ["subquery", "derived", "cte", "recursive"]),
    ("copy", ["copy"]),
    ("cursor", ["cursor", "fetch_", "declare"]),
    ("order_limit", ["order_by", "sort", "topk", "limit", "offset"]),
]


def suggest(name):
    low = name.lower()
    hits = []
    for fam, words in KEYWORDS:
        if any(w in low for w in words):
            hits.append(fam)
    return hits


def main():
    path = sys.argv[1]
    rows = json.loads(open(path, encoding="utf-8").read())
    top = [r for r in rows if r["kind"] != "implmethod"]
    methods = [r for r in rows if r["kind"] == "implmethod"]
    print(f"top-level items: {len(top)}  impl methods: {len(methods)}")
    print("kinds:", dict(Counter(r["kind"] for r in top)))
    print("\nbiggest top-level items:")
    for r in sorted(top, key=lambda r: -r["lines"])[:30]:
        label = r["name"] or r.get("impl_target", "")
        if r["kind"] == "impl":
            label = f"impl {r['trait'] + ' for ' if r['trait'] else ''}{r['impl_target']}"
        print(f"  {r['lines']:6d}  L{r['start_line']:<6d} {r['kind']}:{label} vis={r['visibility']}" + (" cfg" if r["cfg"] else ""))
    impls = [r for r in top if r["kind"] == "impl"]
    print(f"\nimpl blocks: {len(impls)}")
    by_target = defaultdict(int)
    for m in methods:
        by_target[m["impl_target"]] += 1
    for t, c in sorted(by_target.items(), key=lambda kv: -kv[1])[:20]:
        print(f"  {t}: {c} methods")
    if len(sys.argv) > 2 and sys.argv[2] == "list":
        print("\nall top-level items (kind:name lines suggest...):")
        for r in top:
            label = r["name"] or r.get("impl_target", "")
            if r["kind"] == "impl":
                label = f"{r['trait'] + ' for ' if r['trait'] else ''}{r['impl_target']}"
            s = ",".join(suggest(r["name"] + " " + label))
            print(f"{r['kind']}:{label}\t{r['lines']}\t{s}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
