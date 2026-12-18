"""Re-run the round-1 harness and report, per finding H1..H12, whether the
divergences that defined the finding are still present against this build.

The round-1 modules are imported from the sibling scripts/review_constraints/
directory; ports are taken from PG_PORT / ES_PORT.
"""
import json
import os
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.abspath(os.path.join(HERE, "..", "review_constraints")))

import targeted  # noqa: E402
import copy_probes  # noqa: E402


# finding -> list of (producer, case-name, description)
FINDING_CASES = {
    "H2": [("targeted", "update_generated_default", "generated SET DEFAULT recompute")],
    "H3": [("targeted", "rename_table_enforcement", "RENAME TABLE carries enforcement"),
           ("targeted", "rename_column_expr_updates", "rename col+table expr updates")],
    "H4": [("targeted", "add_column_volatile_not_null", "volatile DEFAULT fills existing rows")],
    "H5": [("targeted", "add_column_check_new_col", "ADD COLUMN CHECK on new col")],
    "H6": [("targeted", "types_boundaries", "NaN semantics")],
    "H7": [("targeted", "upsert_proposed_invalid", "UPSERT with generated col"),
           ("copy", "keyed_upsert_generated", "keyed UPSERT generated")],
    "H8": [("targeted", "drop_column_generated_cascade", "DROP COLUMN CASCADE")],
    "H9": [("targeted", "catalog_rich", "rich catalog"),
           ("targeted", "check_constraints_rows_direct", "check_constraints rows")],
    "H10": [("targeted", "generated_chain_and_volatile", "generated chain/volatile rules"),
            ("targeted", "check_expr_restrictions", "CHECK expression restrictions"),
            ("targeted", "default_naming_collisions", "constraint naming")],
    "H11": [("targeted", "alter_add_constraint_validation_errors", "ALTER validation errors"),
            ("targeted", "alter_type_constrained", "ALTER TYPE with constraints"),
            ("copy", "copy_generated_explicit_column", "COPY names generated col")],
}


def collect_divergences(report):
    """Return list of short strings describing every DIVERGE marker."""
    out = []
    for step in report.get("steps", []):
        if "DIVERGE" in step:
            out.append("step:%s:%s" % (step.get("label"), step["DIVERGE"]))
    for q in report.get("queries", []):
        if "DIVERGE" in q:
            out.append("query:%s:%s" % (q.get("label"), q["DIVERGE"]))
    for k in ("copy", "insert", "action", "rows", "count"):
        if k in report:
            v = report[k]
            # copy probes store pg/es dicts; detect allow/deny or sqlstate mismatch
            for sub in (v if isinstance(v, dict) else {}).values():
                if isinstance(sub, dict) and "pg" in sub and "es" in sub:
                    pg, es = sub["pg"], sub["es"]
                    if not isinstance(pg, dict) or not isinstance(es, dict):
                        continue
                    if pg.get("ok") != es.get("ok"):
                        out.append("%s:allow/deny" % k)
                    elif not pg.get("ok") and pg.get("sqlstate") != es.get("sqlstate"):
                        out.append("%s:sqlstate %s/%s" % (k, pg.get("sqlstate"), es.get("sqlstate")))
    for step in report.get("steps", []):
        # copy-probe style steps embed pg/es directly
        if isinstance(step, dict) and "pg" in step and "es" in step:
            pg, es = step["pg"], step["es"]
            if not isinstance(pg, dict) or not isinstance(es, dict):
                continue
            if pg.get("ok") != es.get("ok"):
                out.append("step:%s:allow/deny" % step.get("label"))
            elif not pg.get("ok") and pg.get("sqlstate") != es.get("sqlstate"):
                out.append("step:%s:sqlstate %s/%s" % (step.get("label"), pg.get("sqlstate"), es.get("sqlstate")))
    return out


def main():
    pg, es = None, None
    try:
        pg, es = targeted.connect_pair()
        targeted.reset_pg_public(pg)
    except Exception as e:  # noqa: BLE001
        print(json.dumps({"error": "connect failed: %r" % (e,)}))
        return 1
    finally:
        if pg:
            pg.close()
        if es:
            es.close()

    reports = {}
    tmap = {}
    for name, fn in targeted.CASES.items():
        try:
            tmap[("targeted", name)] = fn()
        except Exception as e:  # noqa: BLE001
            tmap[("targeted", name)] = {"case": name, "error": repr(e)}
    pg, es = None, None
    try:
        pg, es = copy_probes.connect_pair()
        copy_probes.reset_pg_public(pg)
    finally:
        if pg:
            pg.close()
        if es:
            es.close()
    for fn in copy_probes.CASES:
        try:
            tmap[("copy", fn.__name__)] = fn()
        except Exception as e:  # noqa: BLE001
            tmap[("copy", fn.__name__)] = {"case": fn.__name__, "error": repr(e)}

    summary = {}
    for finding, cases in FINDING_CASES.items():
        entries = []
        for producer, name, desc in cases:
            rep = tmap.get((producer, name), {})
            divs = collect_divergences(rep)
            entries.append({"case": name, "desc": desc,
                            "divergences": divs, "error": rep.get("error")})
        summary[finding] = entries

    # total divergence count across all round-1 cases
    all_div = Counter()
    for (producer, name), rep in tmap.items():
        for d in collect_divergences(rep):
            all_div[name] += 1

    raw = {}
    for (producer, name), rep in tmap.items():
        raw[producer + ":" + name] = rep
    out = {"summary": summary, "total_divergences": sum(all_div.values()),
           "per_case": dict(all_div), "raw": raw}
    print(json.dumps(out, indent=1, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
