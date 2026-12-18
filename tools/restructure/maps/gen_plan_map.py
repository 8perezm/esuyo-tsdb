#!/usr/bin/env python3
"""Generate maps/plan.toml from inventory JSON for src/sql/plan.rs.
ExprPlanner (4283 lines) is split by method; see docs/restructure/."""
import json
import sys
from collections import defaultdict

# ExprPlanner method -> module
METHODS = {}
for _m in ("plan_scalar_function", "plan_function", "plan_udf_call"):
    METHODS[_m] = "functions"
for _m in ("plan_window_inner", "resolve_window_spec_inner",
           "resolve_window_spec", "register_window", "plan_window"):
    METHODS[_m] = "window"
for _m in ("plan_aggregate", "plan_ext_aggregate",
           "plan_financial_aggregate", "register_aggregate"):
    METHODS[_m] = "expr_plan"

OVERRIDE = {
    "ExprPlanner": "expr_plan", "PlanCtx": "core", "ScopeAssigner": "select",
    "SourcePlan": "select", "SelectPlan": "select", "FromPlan": "select",
    "plan_statement": "core", "plan_query": "core",
    "plan_udf_table_factor": "functions", "plan_scalar_udf_factor": "functions",
    "plan_check_def": "ddl", "plan_check_expr": "ddl",
    "evaluate_alter_default": "ddl", "eval_alter_default": "ddl",
    "shift_expr_columns": "rewrite",
    "expr_contains_subquery": "select",
    "attach_lock_specs": "select",
    "apply_outer_order_limit": "select",
    "validate_grouped": "select",
    "plan_generated_expr": "ddl",
    "check_table_function_outputs": "builtins",
    "fixup_table_function_outputs": "builtins",
    "rewrite_scalar_placeholders": "functions",
}

RULES = [
    ("window", ["window"]),
    ("ddl", ["alter", "create", "drop", "truncate", "check_def",
             "check_expr"]),
    ("dml", ["insert", "on_conflict", "delete", "update", "returning"]),
    ("setops", ["values", "set_op", "union"]),
    ("builtins", ["builtin"]),
    ("functions", ["function", "udf"]),
    ("rewrite", ["rewrite", "qualify", "flatten_group", "replace_",
                 "transform_grouped", "refresh_referenced", "alias"]),
    ("expr_types", ["fold_", "coerce", "comparable", "unify_types",
                    "numeric", "arith_result", "is_numeric", "require_",
                    "is_textish", "is_timestampish", "array_oid",
                    "array_elem", "array_arg", "array_result", "flip_",
                    "is_float", "const_decimal", "number_literal",
                    "avg_result", "wrap_filter", "filter_count"]),
    ("select", ["select", "table_factor", "table_with_joins",
                "from_clause", "scope"]),
]

ORDER = ["select", "ddl", "dml", "functions", "builtins", "expr_plan",
         "expr_types", "window", "rewrite", "setops"]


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
        if r["kind"] in ("use", "mod"):
            continue
        if r["kind"] == "implmethod":
            continue
        if r["kind"] == "impl":
            tgt = r["impl_target"]
            if tgt == "ExprPlanner":
                for mname, mod in METHODS.items():
                    mods[mod].append(f"impl:ExprPlanner.{mname}")
                # remaining methods -> expr_plan
                known = {m["name"] for m in rows
                         if m["kind"] == "implmethod"
                         and m["impl_target"] == "ExprPlanner"}
                for mname in sorted(known - set(METHODS)):
                    mods["expr_plan"].append(f"impl:ExprPlanner.{mname}")
                totals["functions"] += sum(
                    m["lines"] for m in rows if m["kind"] == "implmethod"
                    and m["impl_target"] == "ExprPlanner"
                    and METHODS.get(m["name"]) == "functions")
                totals["window"] += sum(
                    m["lines"] for m in rows if m["kind"] == "implmethod"
                    and m["impl_target"] == "ExprPlanner"
                    and METHODS.get(m["name"]) == "window")
                totals["expr_plan"] += sum(
                    m["lines"] for m in rows if m["kind"] == "implmethod"
                    and m["impl_target"] == "ExprPlanner"
                    and METHODS.get(m["name"]) != "functions"
                    and METHODS.get(m["name"]) != "window")
                continue
            mod = classify(tgt) or "core"
            entry = (f"impl:{r['trait'] + ' for ' if r['trait'] else ''}{tgt}")
            mods[mod].append(entry)
            totals[mod] += r["lines"]
            continue
        mod = classify(r["name"]) or "core"
        mods[mod].append(f"{r['kind']}:{r['name']}")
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
