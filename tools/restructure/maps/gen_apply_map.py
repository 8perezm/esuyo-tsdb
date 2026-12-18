#!/usr/bin/env python3
"""Generate maps/apply.toml from inventory JSON for src/repl/apply.rs.
The 5282-line `impl Engine` is split by method (see docs/restructure/)."""
import json
import sys
from collections import defaultdict

APPLY_CORE = {
    "apply_kind_locked", "apply_log_record_inner_impl",
    "apply_log_record", "apply_log_record_inner",
    "apply_log_record_locked", "apply_log_record_locked_from_wal",
    "load_replay_scope",
}
TX_DML = {
    "apply_tx_dml_commit", "apply_update_commit", "apply_delete_commit",
    "apply_delete_commit_marker", "apply_batch_entries_locked",
    "apply_append", "pipeline_submit_insert", "pipeline_finish_insert",
    "pipeline_finish_insert_inner", "reconstruct_delete_staging_from_wal",
    "prevalidate_batch_layouts", "preflight_appends",
    "log_and_apply", "log_and_apply_locked", "log_and_apply_batch_locked",
}
WAL_HEAL = {
    "heal_excess_rows_beyond_log", "replay_wal",
    "rollback_failed_leader_record", "advance_heal_proof",
    "clear_heal_proof_for_kind", "torn_tail_healable",
    "startup_heal_candidate", "stored_row_keys", "stored_row_keys_cached",
    "verify_sealed_body", "verify_sealed_overlap",
    "verify_overlapping_prefix", "sealed_parted_index",
    "sealed_parted_index_compute", "append_target_matching",
    "record_creates_table", "layout_mismatch",
}

ORDER = ["apply_core", "tx_dml", "wal_heal"]


def main():
    rows = json.loads(open(sys.argv[1], encoding="utf-8").read())
    mods = defaultdict(list)
    totals = defaultdict(int)
    for r in rows:
        if r["kind"] in ("use", "mod", "implmethod"):
            continue
        if r["kind"] == "impl" and r["impl_target"] == "Engine" and not r["trait"]:
            mods["apply_core"].append("impl:Engine")
            totals["apply_core"] += 0  # method lines counted below
            continue
        if r["kind"] == "impl":
            mods["core"].append(
                f"impl:{r['trait'] + ' for ' if r['trait'] else ''}{r['impl_target']}")
            totals["core"] += r["lines"]
            continue
        mods["core"].append(f"{r['kind']}:{r['name']}")
        totals["core"] += r["lines"]
    for m in rows:
        if m["kind"] != "implmethod" or m["impl_target"] != "Engine":
            continue
        mod = "apply_core"
        if m["name"] in TX_DML:
            mod = "tx_dml"
        elif m["name"] in WAL_HEAL:
            mod = "wal_heal"
        mods[mod].append(f"impl:Engine.{m['name']}")
        totals[mod] += m["lines"]
    print(f"core(rest) {totals['core']} lines {len(mods['core'])} items", file=sys.stderr)
    for m in ORDER:
        print(f"{m:12s} {totals[m]:6d} lines {len(mods[m])} items", file=sys.stderr)
    out = ['rest = "core"', ""]
    for m in ORDER:
        out.append(f"[modules.{m}]")
        out.append("items = [")
        for e in mods[m]:
            out.append(f'    "{e}",')
        out.append("]")
        out.append("")
    sys.stdout.write("\n".join(out))


if __name__ == "__main__":
    main()
