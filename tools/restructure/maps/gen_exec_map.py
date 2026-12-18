#!/usr/bin/env python3
"""Generate maps/exec.toml from `split_rs.py inventory` JSON for
src/sql/exec.rs. Ordered name rules (first match wins), by item name so
the map survives small edits; unmatched items fall to rest (core) and
are listed by the tool. Prints per-module line totals to stderr.

Module rationale is documented in docs/restructure/exec-split-map.md.
"""
import json
import sys
from collections import defaultdict

OVERRIDE = {
    "compute_window_column_fast": "window_fast",
    "append_partitioned": "dml_insert",
    "raft_append_partitioned": "dml_insert",
    "execute_plan": "entry",
    "execute_query": "entry",
    "execute_values": "set_ops",
    "push_typed": "agg_kernel",
    "merge_agg": "agg_state",
    "sum_long_f64_const_filtered": "agg_state",
    "try_order_stats_direct": "select_filter",
    "try_distinct_symbol_direct": "agg_exec",
    "try_plain_relation_result": "relation",
    "execute_source": "scan",
    "finalize_direct_chunks": "agg_exec",
    "apply_fast_cast": "project",
    "FastCast": "project",
    "FastValue": "project",
    "FastText": "project",
    "execute_repair": "maint",
    "remove_table_everywhere": "ddl",
    "resolve_target_indexes": "ddl",
    "unique_index_defs": "ddl",
    "partitions_with_rows": "scan",
    "estimate_table_rows": "scan",
    "sym_bucket_interval": "scan",
    "identity_symbol_segments": "select_filter",
    "repl_wal_ready": "txn",
    "wait_layout_settled": "maint",
    "whole_partition_proof": "capture",
    "extract_col_keys": "relation",
    "coalesce_using_column": "join",
    "stream_key_mode": "join",
    "wire_oids_for_query": "core",
    "explain_index_line": "core",
    "expr_uses_sequence": "core",
    "format_pg_array_literal": "core",
    "finalize_task_outputs": "agg_exec",
    "ColStats": "select_filter",
    "Pruning": "select_filter",
    "BARS_FASTPATH_ENABLED": "core",
    "BARS_FASTPATH_HITS": "core",
    "set_bars_fastpath_enabled": "core",
    "bars_fastpath_enabled": "core",
    "bars_fastpath_hits": "core",
    "reset_bars_fastpath_hits": "core",
    "note_bars_fastpath_hit": "core",
    "StreamUnit": "cursor",
    "KeyCol": "relation",
    "ProbeCol": "gather",
    "BuildTable": "relation",
    "GatheredCol": "gather",
    "TaskOutput": "relation",
    "PackedKey": "relation",
    "RawScalar": "values",
    "WjOwner": "join_window", "WjSpec": "join_window",
    "WjSeg": "join_window", "WjKind": "join_window",
    "WjOwnedData": "join_window", "WjPart": "join_window",
    "WjKeyOut": "join_window", "WjSlice": "join_window",
    "WjCursor": "join_window", "WjOwnedCol": "join_window",
    "WjOwnedPart": "join_window", "WjKernel": "join_window",
    "WjDq": "join_window",
    "WinCol": "window_state", "WArg": "window_state",
    "WState": "window_state", "WVal": "window_state",
    "ArgCol": "window_state", "arg_col": "window_state",
    "ntile_bucket": "window_state",
    "CopyTxState": "copy", "FastCursor": "cursor",
    "SingleTable": "scan", "PartitionedColumns": "scan",
    "AsofSeq": "join_asof", "RangeKey": "join_asof",
    "RelCol": "join",
    "OsCollector": "core", "FxHasher": "core",
    "OsKind": "core", "Entry": "core",
    "MaskPred": "agg_kernel", "FusedPred": "select_filter",
    "SymConst": "select_filter",
    "NumGidKey": "agg_group", "MultiGroupKey": "agg_group",
    "NkAcc": "agg_state", "NkColKind": "agg_state",
    "TypedGroupMeta": "agg_kernel", "SingleSlot": "agg_state",
    "NumSumState": "agg_state",
}

RULES = [
    ("sample_fill", ["fill", "finish_sample", "zoned_"]),
    ("sample_by", ["sample"]),
    ("latest_on", ["latest"]),
    ("join_window", ["window_join", "windowjoin", "wj"]),
    ("join_asof", ["asof"]),
    ("cursor", ["cursor"]),
    ("copy", ["copy"]),
    ("capture", ["captured", "capture", "patch", "successor"]),
    ("maint", ["seal", "vacuum", "compress", "backup"]),
    ("ddl", ["alter", "create", "drop", "truncate", "ddl", "rename",
             "reindex"]),
    ("dml_insert", ["insert", "upsert", "on_conflict"]),
    ("dml_delete", ["delete"]),
    ("dml_update", ["update"]),
    ("dml_mutation", ["mutation", "returning"]),
    ("txn", ["commit_", "lock_", "raft_", "abort_tx", "savepoint",
             "rollback", "explicit_tx", "_txn", "txn_"]),
    ("set_ops", ["setop", "set_op", "union", "intersect", "except"]),
    ("join", ["join"]),
    ("window_state", ["wstate", "win_", "wnum", "warg", "wval", "wf_"]),
    ("window", ["window"]),
    ("agg_state", ["welford", "median", "num_", "acc", "minmax",
                   "first_last", "count_star"]),
    ("agg_exec", ["parted_direct", "try_agg", "direct_agg", "finalize"]),
    ("agg_group", ["group_", "grouped", "_gids", "gid_", "_gid",
                   "dense_sym"]),
    ("agg_slice", ["kern_"]),
    ("agg_kernel", ["agg", "kernel", "accum", "distinct", "typed",
                    "partial"]),
    ("gather", ["gather_", "gathered", "probe"]),
    ("relation", ["relcol", "result_column", "relation",
                  "slice_result", "append_result", "compact_result",
                  "append_slice", "build_table", "key_col",
                  "task_output", "rel_key", "rel_slice", "rel_float",
                  "rel_", "compare_key", "cmp_direct", "extract_col"]),
    ("project", ["rewrite", "remap_expr", "project", "projection",
                 "eval_", "expr_"]),
    ("select_filter", ["where_mask", "fused", "conjunct", "prun",
                       "selection", "sort", "topk", "order", "stats"]),
    ("values", ["raw_", "_value", "value_to", "_scalar", "scalar",
                "literal_", "column_data", "column_", "convert_slice",
                "clone_result", "touch_slice", "push_slice",
                "slice_columns"]),
    ("scan", ["scan", "select", "materialize", "chunk", "fast",
              "source"]),
]


def classify(name):
    if name in OVERRIDE:
        return OVERRIDE[name]
    if name.startswith("Wj"):
        return "join_window"
    if name.startswith("nk_"):
        return "agg_exec"
    low = name.lower()
    for mod, subs in RULES:
        if any(s in low for s in subs):
            return mod
    return None


ORDER = ["entry", "scan", "select_filter", "project", "values",
         "relation", "gather", "agg_kernel", "agg_state", "agg_exec",
         "agg_group", "agg_slice", "window", "window_state",
         "window_fast", "join", "join_asof", "join_window", "set_ops",
         "capture", "dml_insert", "dml_delete", "dml_update",
         "dml_mutation", "ddl", "maint", "txn", "sample_by",
         "sample_fill", "latest_on", "copy", "cursor"]


def main():
    rows = json.loads(open(sys.argv[1], encoding="utf-8").read())
    mods = defaultdict(list)
    totals = defaultdict(int)
    rest_items = []
    for r in rows:
        if r["kind"] in ("use", "mod", "implmethod"):
            continue
        if r["kind"] == "impl":
            mod = classify(r["impl_target"]) or classify(
                f"{r['trait']} for {r['impl_target']}")
            entry = (f"impl:{r['trait'] + ' for ' if r['trait'] else ''}"
                     f"{r['impl_target']}")
            if mod is None:
                mod = "core"
                rest_items.append(entry)
            mods[mod].append(entry)
            totals[mod] += r["lines"]
            continue
        mod = classify(r["name"])
        entry = f"{r['kind']}:{r['name']}"
        if mod is None:
            mod = "core"
            rest_items.append(entry)
        mods[mod].append(entry)
        totals[mod] += r["lines"]
    seen = [m for m in ORDER if m in mods] + [m for m in mods if m not in ORDER]
    print(f"core(rest)             {totals['core']:6d} lines  {len(mods['core'])} items", file=sys.stderr)
    for m in seen:
        print(f"{m:20s} {totals[m]:6d} lines  {len(mods[m])} items", file=sys.stderr)
    print(f"TOTAL {sum(totals.values())}", file=sys.stderr)
    biggest = defaultdict(list)
    for r in rows:
        if r["kind"] in ("use", "mod"):
            continue
        nm = r["name"] or r["impl_target"]
        mod = classify(r["impl_target"]) if r["kind"] == "impl" else classify(nm)
        biggest[mod or "core"].append((r["lines"], nm))
    for m in ["core"] + seen:
        top = sorted(biggest.get(m, []), reverse=True)[:6]
        print(f"  {m}: " + ", ".join(f"{n}:{l}" for l, n in top), file=sys.stderr)
    out = ['rest = "core"', ""]
    for m in seen:
        if m == "core":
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
