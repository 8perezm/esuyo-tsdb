#!/usr/bin/env python3
"""Generate maps/pg_compat.toml from inventory JSON for src/sql/pg_compat.rs."""
import json
import sys
from collections import defaultdict

OVERRIDE = {
    "build_virtual_defs": "virtual_defs",
    "virtual_schema": "virtual_schema",
    "build_compat_views": "virtual_schema",
    "compat_view_schema": "virtual_schema",
    "Engine": "core", "Prepared": "core", "ResultColumnDesc": "core",
}

RULES = [
    ("oids", ["oid"]),
    ("params", ["placeholder", "substitute_params", "dummy_value",
                "parse_one_with_params", "MAX_PLACEHOLDER"]),
    ("expand", ["expand", "factor_alias", "factor_rel", "ea_", "collect_table_aliases", "collect_aliases"]),
    ("correlated", ["corr_", "text_refs_alias"]),
    ("shape", ["shape_", "ShapeTok", "ShapeFrame", "validate_sql_text_shape"]),
    ("walk", ["walk_", "tf_walk", "tvf_stub", "parse_query_sql",
              "collect_children", "expr_child", "validate_query_depth",
              "validate_expr_depth", "MAX_EXPR", "MAX_SET_LEGS"]),
    ("virtual_schema", ["virtual", "catalog_only", "catalog_schema",
                        "catalog_extra", "cte", "render_column_default",
                        "session_txt", "txt"]),
    ("literals", ["interval", "literal", "pg_size", "dir_tree",
                  "table_dir", "array", "any_all", "fold_any", "size_arg",
                  "format_seconds", "format_ts"]),
    ("rewrite", ["rewrite", "generate_series", "stmt_mentions"]),
]

ORDER = ["oids", "params", "expand", "correlated", "shape", "walk",
         "virtual_defs", "virtual_schema", "literals", "rewrite"]


def classify(name):
    if name in OVERRIDE:
        return OVERRIDE[name]
    low = name.lower()
    for mod, subs in RULES:
        if any(s in low for s in subs):
            return mod
    return None


def main():
    rows = json.loads(open(sys.argv[1], encoding="utf-8").read())
    mods = defaultdict(list)
    totals = defaultdict(int)
    for r in rows:
        if r["kind"] in ("use", "mod", "implmethod"):
            continue
        if r["kind"] == "impl":
            mod = classify(r["impl_target"]) or "core"
            entry = f"impl:{r['trait'] + ' for ' if r['trait'] else ''}{r['impl_target']}"
        else:
            mod = classify(r["name"]) or "core"
            entry = f"{r['kind']}:{r['name']}"
        mods[mod].append(entry)
        totals[mod] += r["lines"]
    print(f"core(rest) {totals['core']} lines {len(mods['core'])} items", file=sys.stderr)
    for m in ORDER:
        if m in mods:
            print(f"{m:16s} {totals[m]:6d} lines {len(mods[m])} items", file=sys.stderr)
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
