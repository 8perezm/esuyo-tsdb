#!/usr/bin/env python3
"""Round-2: automatically classify ALL round-1 'unexplained' final diffs.

Reproduces the round-1 differential deterministically (seed 8675309,
3,100 scenarios) using the same generator as review_txdml3/diff_mine.py, but
records EVERY final-state mismatch (round 1 capped examples at 25, leaving
46 of the 57 unexplained diffs uninspected). Each retained scenario carries
its full statement-by-statement results, so an independent classifier can
assign every one to bug / declared deviation / PG-specific (with cascade
attribution) without manual inspection.

Run on the Linux server:
  PYTHONPATH=$HOME/bench/pyclient:$PWD/scripts \\
  TXDML_ESUYO_BIN=<bin> python3 scripts/review_txdml4/classify_diffs.py \\
    --scenarios 3100 --seed 8675309 --out ...classify-report.json
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE.parent / "review_txdml3"))
import diff_mine as dm  # noqa: E402
from txdml.common import exec_sql, start_esuyo, start_pg  # noqa: E402

# Ports chosen to avoid the soak (21750-21753) and round-1 (216xx) ranges.
PG_PORT = 21770
ESUYO_PORT = 21771


def reclassify_step(step, rp, re):
    """Return a precise class for one diverging statement, or None if benign.

    rp/re are (status, code_or_rows, msg) triples produced by dm.run().
    """
    sup = step.upper()
    if rp[0] == re[0] == "ok":
        if sup.startswith("SELECT") and dm.norm_final(rp[1]) != dm.norm_final(re[1]):
            return "bug"
        return None
    # Isolation-level cosmetic deviation (declared 3.10). PG rejects a SET
    # after a query with 25001; esuyo accepts it anywhere.
    if sup.startswith("SET TRANSACTION") or sup.startswith("SHOW TRANSACTION"):
        return "declared"
    # Deferred-unique / NOT NULL: PG raises at the statement, esuyo at COMMIT.
    if rp[0] == "err" and re[0] == "ok" and rp[1] in ("23505", "23502"):
        return "declared"
    if re[0] == "err" and rp[0] == "ok" and re[1] in ("23505", "23502"):
        return "declared"
    if rp[0] == "err" and re[0] == "err" and rp[1] in ("23505", "23502") and re[1] in ("23505", "23502"):
        return "declared"
    # Pre-existing esuyo limitations (not txdml bugs).
    if re[0] == "err" and "multiple source rows match" in (re[2] or ""):
        return "pg_specific"
    if re[0] == "err" and re[1] == "0A000" and "unsupported" in (re[2] or "").lower():
        return "pg_specific"
    if rp[0] == "err" and re[0] == "err" and rp[1] != re[1]:
        # Different error codes for a construct one engine does not support.
        return "pg_specific"
    # Aborted-state fallout after an earlier divergence.
    if rp[1] == "25P02" or re[1] == "25P02":
        return "cascade"
    # Everything else: genuine unexplained mismatch.
    return "bug"


def classify_scenario(rec):
    """Return (class, reasons) for one retained final-diff scenario."""
    steps = rec["steps"]
    srs = rec["stmt_results"]
    if any(s.upper().startswith(("CREATE", "ALTER", "DROP", "TRUNCATE")) for s in steps):
        return "declared_publish_first_ddl", [("ddl", "publish-first DDL in block")]
    reasons = []
    for step, rp, re in srs:
        c = reclassify_step(step, rp, re)
        if c is not None and c != "cascade":
            reasons.append((c, step, rp[:2], re[:2]))
    classes = {r[0] for r in reasons}
    if "bug" in classes:
        return "bug", reasons
    if "declared" in classes:
        return "declared", reasons
    if "pg_specific" in classes:
        return "pg_specific", reasons
    # Only cascade statements diverged, with no identified root cause.
    casc = [(step, rp, re) for step, rp, re in srs
            if reclassify_step(step, rp, re) == "cascade"]
    if casc:
        return "bug_unrooted_cascade", [(step, rp[:2], re[:2]) for step, rp, re in casc]
    return "bug_no_stmt_divergence", [("final", rec["pg"], rec["esuyo"])]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenarios", type=int, default=3100)
    ap.add_argument("--seed", type=int, default=8675309)
    ap.add_argument("--pg-port", type=int, default=PG_PORT)
    ap.add_argument("--esuyo-port", type=int, default=ESUYO_PORT)
    ap.add_argument("--work-dir", type=Path,
                    default=Path.home() / "bench/wt-review-txdml3-srv/classify-runs")
    ap.add_argument("--out", type=Path,
                    default=HERE / "results" / "classify-report.json")
    a = ap.parse_args()
    a.out.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(a.seed)
    import shutil
    wd = a.work_dir
    shutil.rmtree(wd, ignore_errors=True)
    wd.mkdir(parents=True)

    pg = start_pg(wd / "pg", a.pg_port)
    es = start_esuyo(wd / "esuyo", a.esuyo_port, ready_timeout=90)
    retained = []
    counts = {"total": 0, "final_match": 0, "final_diff_publish_first_DDL": 0,
              "final_diff_pg_specific": 0, "final_diff_unexplained": 0,
              "scenario_errors": 0, "restarts": 0}
    t0 = time.time()
    try:
        c0 = pg.connect(autocommit=True)
        for ddl in dm.DDL_PG:
            dm.run(c0, ddl)
        c0.close()
        c0 = es.connect(autocommit=True)
        for ddl in dm.DDL_ESUYO:
            dm.run(c0, ddl)
        c0.close()
        for sc in range(a.scenarios):
            counts["total"] += 1
            pc = pg.connect(autocommit=True)
            ec = es.connect(autocommit=True)
            op = pg.connect(autocommit=True)
            oe = es.connect(autocommit=True)
            fc = None
            try:
                data = dm.make_data(rng)
                dm.setup(pc, data)
                dm.setup(ec, data)
                steps = dm.gen_program(rng)
                commit = rng.random() < 0.80
                dm.run(pc, "BEGIN")
                dm.run(ec, "BEGIN")
                mid_diff = False
                pg_spec = False
                srs = []
                for step in steps:
                    rp = dm.run(pc, step)
                    re = dm.run(ec, step)
                    srs.append([step, rp, re])
                    # Use round-1's ORIGINAL classifier for bucketing so the
                    # same 57 scenarios land in "unexplained"; the improved
                    # reclassify_step is applied only afterwards.
                    c = dm.classify(step, rp, re)
                    if c in ("pg_specific", "declared"):
                        pg_spec = True
                    if not step.upper().startswith(("CREATE", "ALTER", "DROP")) and rng.random() < 0.15:
                        a1 = dm.run(op, "SELECT COUNT(*) FROM tk")
                        a2 = dm.run(oe, "SELECT COUNT(*) FROM tk")
                        if a1[0] == "ok" and a2[0] == "ok" and a1[1] != a2[1]:
                            mid_diff = True
                tail = "COMMIT" if commit else "ROLLBACK"
                cp = dm.run(pc, tail)
                ce = dm.run(ec, tail)
                srs.append([tail, cp, ce])
                fp = dm.final_state(pc)
                fc = es.connect(autocommit=True)
                fe = dm.final_state(fc)
                if fp != fe or mid_diff:
                    has_ddl = any(s.upper().startswith(("CREATE", "ALTER", "DROP", "TRUNCATE")) for s in steps)
                    if has_ddl:
                        counts["final_diff_publish_first_DDL"] += 1
                    elif pg_spec:
                        counts["final_diff_pg_specific"] += 1
                    else:
                        counts["final_diff_unexplained"] += 1
                        retained.append({"scenario": sc, "kind": "final_state",
                                         "pg": fp, "esuyo": fe, "mid_diff": mid_diff,
                                         "steps": steps, "commit": commit,
                                         "stmt_results": srs, "setup_data": data})
                else:
                    counts["final_match"] += 1
            except Exception as exc:  # noqa: BLE001
                counts["scenario_errors"] += 1
            finally:
                for cn in (pc, ec, op, oe, fc):
                    if cn is not None:
                        try:
                            cn.close()
                        except Exception:
                            pass
            if sc and sc % 500 == 0:
                import socket
                for _att in range(4):
                    try:
                        es.stop()
                        for _w in range(60):
                            with socket.socket() as sk:
                                if sk.connect_ex(("127.0.0.1", a.esuyo_port)) != 0:
                                    break
                            time.sleep(0.5)
                        es = start_esuyo(wd / "esuyo", a.esuyo_port,
                                         data_dir=wd / "esuyo" / "esuyo-data",
                                         extra=es.extra, log_name=es.log.name,
                                         ready_timeout=90)
                        counts["restarts"] += 1
                        break
                    except Exception:
                        time.sleep(2)
            if (sc + 1) % 500 == 0:
                print(f"  {sc+1}/{a.scenarios} t={time.time()-t0:.0f}s {counts}", flush=True)
    finally:
        try:
            es.stop()
        except Exception:
            pass
        try:
            pg.stop()
        except Exception:
            pass

    class_counts = {}
    class_examples = {}
    for rec in retained:
        cls, reasons = classify_scenario(rec)
        class_counts[cls] = class_counts.get(cls, 0) + 1
        entry = {"scenario": rec["scenario"], "reasons": reasons[:20],
                 "pg": rec["pg"], "esuyo": rec["esuyo"], "steps": rec["steps"]}
        class_examples.setdefault(cls, []).append(entry)
    result = {"seed": a.seed, "scenarios": a.scenarios, "counts": counts,
              "retained_unexplained": len(retained),
              "class_counts": class_counts, "class_examples": class_examples,
              "elapsed_s": round(time.time() - t0, 1)}
    a.out.write_text(json.dumps(result, indent=2, default=str))
    print(json.dumps({"counts": counts, "retained_unexplained": len(retained),
                      "class_counts": class_counts}, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
