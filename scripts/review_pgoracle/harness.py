"""Driver for differential testing of esuyo against a real PostgreSQL oracle.

Run on the Linux benchmark host (see README.md / docs/review-pgoracle.md):

    export PYTHONPATH="$HOME/bench/pyclient:$PWD/scripts"
    python -m review_pgoracle.harness \
        --pg-port 19700 --esuyo-port 19710 --cases 250 --out report.json \
        --minimize --max-report 60

Two long-lived connections are kept; tables are recreated per case.  Every
statement on either server is bounded by SIGALRM so one hang cannot stall the
run.  Only the findings are recorded; the leader commits the harness.
"""

from __future__ import annotations

import argparse
import json
import re
import signal
import sys
import time
from pathlib import Path
from typing import Any

import psycopg

from . import compare as C
from . import dataset as D
from . import queries as Q

QUERY_TIMEOUT = 15.0
SETUP_TIMEOUT = 30.0

# Documented deviations from PostgreSQL (owner decisions + known
# limitations, see USER-GUIDE "Numeric and serial deviations").
# This list is copied into every report for context only: it does
# NOT reclassify counts, so a remaining difference in these areas
# still shows up in the A/B/C/D numbers.
DEVIATIONS = [
    {"area": "float NaN", "reason": "NaN stored to a column becomes NULL (kdb+ sentinel semantics); 'NaN'::double precision likewise. Documented deviation, not a defect."},
    {"area": "unspecified ordering", "reason": "string_agg/array_agg without ORDER BY, GROUPING SETS/ROLLUP row order and ORDER BY ties are unspecified in PostgreSQL; order may differ."},
    {"area": "WITH RECURSIVE", "reason": "not implemented (0A000); plain WITH is supported. Known limitation."},
    {"area": "stddev/variance result type", "reason": "returns double precision for integer/numeric inputs; PostgreSQL returns numeric. Documented deviation."},
    {"area": "TEXT column OID", "reason": "TEXT table columns report varchar OID (storage conflates TEXT/VARCHAR/SYMBOL); text expressions report text OID 25."},
    {"area": "upper/lower locale", "reason": "engine applies Unicode case mapping; a C-locale PostgreSQL oracle folds ASCII only."},
    {"area": "date +/- interval range", "reason": "result is a timestamp bounded by the engine's nanosecond range (1678-2262); wider PG results error."},
]


class _Timeout(Exception):
    pass


def _alarm(signum, frame):
    raise _Timeout()


def _timed(fn, secs):
    signal.setitimer(signal.ITIMER_REAL, secs)
    try:
        return fn()
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)


def dsn_pg(port: int) -> str:
    return f"host=127.0.0.1 port={port} dbname=postgres user=miguel"


def dsn_es(port: int) -> str:
    return f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo"


def execute(cur, sql: str) -> dict:
    try:
        cur.execute(sql)
        if cur.description is None:
            return {"ok": True, "rows": [], "oids": [], "err": None, "state": None}
        rows = [tuple(r) for r in cur.fetchall()]
        oids = [d.type_code for d in cur.description]
        return {"ok": True, "rows": rows, "oids": oids, "err": None, "state": None}
    except BaseException as e:  # noqa: BLE001
        return {"ok": False, "rows": [], "oids": [], "err": str(e).splitlines()[0][:300],
                "state": C.sqlstate(e)}


def setup(cur, ds: D.Dataset) -> None:
    for sql in D.create_sql() + D.insert_sql(ds) + D.ddl_dml():
        r = execute(cur, sql)
        if not r["ok"]:
            raise RuntimeError(f"setup failed: {sql[:80]}: {r['err']}")


def pattern(sql: str) -> str:
    return re.sub(r"\b\d+\b", "#", sql).strip()


def fmt_rows(rows) -> str:
    if not rows:
        return "(empty)"
    return "\n".join("\t".join(C.norm(v)[0] + ":" + str(v) for v in r) for r in rows[:20])


# ---------------------------------------------------------------------------
# Minimization: shrink the row set of a failing (A/B) case to a tiny repro.
# ---------------------------------------------------------------------------

def _fails(pg_cur, es_cur, sql, ordered, reset_dml, ds) -> bool:
    try:
        _timed(lambda: setup(pg_cur, ds), SETUP_TIMEOUT)
        _timed(lambda: setup(es_cur, ds), SETUP_TIMEOUT)
        p = _timed(lambda: execute(pg_cur, sql), QUERY_TIMEOUT)
        e = _timed(lambda: execute(es_cur, sql), QUERY_TIMEOUT)
        return C.classify(p, e, ordered)["class"] in ("A", "B")
    except BaseException:
        return False


def minimize(pg_cur, es_cur, ds: D.Dataset, query: Q.Query) -> dict:
    if not ds.rows:
        return {"rows": 0, "note": "already empty"}
    # Try progressively larger prefixes, then a single-row suffix, until the
    # failure reproduces; keep the smallest row count.
    n = len(ds.rows)
    candidates = [[r] for r in ds.rows[:8]] + [ds.rows[:k] for k in (1, 2, 3, 4, 6, 8, n)]
    best = None
    for cand in candidates:
        if not cand:
            continue
        trial = D.Dataset(ds.seed, [dict(r, id=i + 1) for i, r in enumerate(cand)])
        if _fails(pg_cur, es_cur, query.sql, query.ordered, query.reset_dml, trial):
            best = trial
            break
    if best is None:
        return {"rows": n, "note": "not reproducible in isolation"}
    return {"rows": len(best.rows), "sql": query.sql,
            "row_sql": [D.row_sql(r) for r in best.rows],
            "pg": "see finding", "es": "see finding"}


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pg-port", type=int, default=19700)
    ap.add_argument("--esuyo-port", type=int, default=19710)
    ap.add_argument("--cases", type=int, default=250)
    ap.add_argument("--start", type=int, default=0)
    ap.add_argument("--out", default="pgoracle-report.json")
    ap.add_argument("--minimize", action="store_true")
    ap.add_argument("--max-report", type=int, default=60)
    ap.add_argument("--quick", action="store_true", help="single case, verbose")
    args = ap.parse_args(argv)

    signal.signal(signal.SIGALRM, _alarm)
    report = {
        "pg_port": args.pg_port, "esuyo_port": args.esuyo_port,
        "cases": args.cases, "start": args.start,
        "counts": {"queries": 0, "A": 0, "B": 0, "C": 0, "D": 0,
                   "OK": 0, "KNOWN": 0, "errors": 0},
        "findings": [], "known": [], "errors": [],
        "deviations": DEVIATIONS,
    }
    seen = set()
    out_path = Path(args.out)
    t0 = time.time()

    with psycopg.connect(dsn_pg(args.pg_port), autocommit=True) as pgc, \
         psycopg.connect(dsn_es(args.esuyo_port), autocommit=True) as esc:
        pg_cur, es_cur = pgc.cursor(), esc.cursor()
        for case in range(args.start, args.start + args.cases):
            ds = D.gen_dataset(case)
            try:
                _timed(lambda: setup(pg_cur, ds), SETUP_TIMEOUT)
                _timed(lambda: setup(es_cur, ds), SETUP_TIMEOUT)
            except BaseException as e:  # noqa: BLE001
                report["errors"].append({"case": case, "error": str(e)[:300]})
                report["counts"]["errors"] += 1
                continue

            for query in Q.gen_queries(case):
                if query.reset_dml:
                    for sql in D.ddl_dml():  # DROP + CREATE + INSERT
                        execute(pg_cur, sql)
                        execute(es_cur, sql)
                p = _timed(lambda: execute(pg_cur, query.sql), QUERY_TIMEOUT)
                e = _timed(lambda: execute(es_cur, query.sql), QUERY_TIMEOUT)
                cls = C.classify(p, e, query.ordered)
                k = cls["class"]
                if k == "A" and query.category == "format":
                    k = "D"  # pure text-rendering difference
                report["counts"]["queries"] += 1

                if query.known:
                    if k not in ("OK",):
                        report["counts"]["KNOWN"] += 1
                        if len(report["known"]) < args.max_report:
                            report["known"].append({"case": case, "category": query.category,
                                                    "name": query.name, "class": k,
                                                    "sql": query.sql, "detail": cls["detail"]})
                    else:
                        report["counts"]["OK"] += 1
                    continue
                if k == "OK":
                    report["counts"]["OK"] += 1
                    continue

                report["counts"][k] = report["counts"].get(k, 0) + 1
                key = (k, query.category, pattern(query.sql))
                if key in seen:
                    continue
                seen.add(key)
                if len(report["findings"]) >= args.max_report:
                    continue
                rec = {
                    "class": k, "category": query.category, "name": query.name,
                    "case": case, "sql": query.sql, "detail": cls["detail"],
                    "pg_state": p.get("state"), "es_state": e.get("state"),
                    "pg": fmt_rows(p["rows"]) if p["ok"] else f"ERROR {p['state']}: {p['err']}",
                    "es": fmt_rows(e["rows"]) if e["ok"] else f"ERROR {e['state']}: {e['err']}",
                }
                if args.minimize and k in ("A", "B"):
                    rec["minimal"] = minimize(pg_cur, es_cur, ds, query)
                report["findings"].append(rec)

            if (case - args.start + 1) % 25 == 0:
                c = report["counts"]
                print(f"case {case-args.start+1}/{args.cases} "
                      f"q={c['queries']} A={c['A']} B={c['B']} C={c['C']} "
                      f"D={c['D']} KNOWN={c['KNOWN']} t={time.time()-t0:.0f}s", flush=True)
                out_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")

    out_path.write_text(json.dumps(report, indent=2, default=str), encoding="utf-8")
    print("SUMMARY", json.dumps(report["counts"]), f"elapsed={time.time()-t0:.0f}s", flush=True)
    print(f"report -> {out_path}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
