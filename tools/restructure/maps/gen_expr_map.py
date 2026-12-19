#!/usr/bin/env python3
"""Generate maps/expr.toml from inventory JSON for src/sql/expr.rs."""
import json
import sys
from collections import defaultdict

OVERRIDE = {
    "apply_function_scalar": "functions",
    "Expr": "core", "Vector": "vector", "ChunkCol": "vector",
    "ChunkView": "vector", "ScalarRef": "core",
}

RULES = [
    ("group", ["group"]),
    ("eval", ["eval_"]),
    ("scalar", ["binary", "cast", "compare", "cmp_", "arith", "tri"]),
    ("vector", ["vector", "chunk_col", "chunk_view", "bool_col",
                "f64_col", "i64_col", "sub_slice"]),
]

ORDER = ["functions", "scalar", "eval", "group", "vector"]


def classify(name):
    if name in OVERRIDE:
        return OVERRIDE[name]
    low = name.lower()
    for mod, subs in RULES:
        if any(s in low for s in subs):
            return mod
    return "core"


def main():
    rows = json.loads(open(sys.argv[1], encoding="utf-8").read())
    mods = defaultdict(list)
    totals = defaultdict(int)
    for r in rows:
        if r["kind"] in ("use", "mod", "implmethod", "macro"):
            continue
        if r["kind"] == "impl":
            mod = classify(r["impl_target"])
            entry = f"impl:{r['trait'] + ' for ' if r['trait'] else ''}{r['impl_target']}"
        else:
            mod = classify(r["name"])
            entry = f"{r['kind']}:{r['name']}"
        mods[mod].append(entry)
        totals[mod] += r["lines"]
    print(f"core(rest) {totals['core']} lines {len(mods['core'])} items", file=sys.stderr)
    for m in ORDER:
        if m in mods:
            print(f"{m:12s} {totals[m]:6d} lines {len(mods[m])} items", file=sys.stderr)
    out = ['rest = "core"', ""]
    for m in ORDER:
        if m not in mods:
            continue
        out.append(f"[modules.{m}]")
        out.append("items = [")
        for e in mods[m]:
            out.append(f'    "{e}",')
        out.append("]")
        out.append("")
    sys.stdout.write("\n".join(out))


if __name__ == "__main__":
    main()
