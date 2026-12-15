"""Randomised differential harness: esuyo (feat/correlated) vs real PostgreSQL 18.

Run on the Linux benchmark host:

    export PYTHONPATH="$HOME/bench/pyclient:$HOME/bench/wt-review-correlated"
    python3 -m harness.harness --cases 12 --out runs/run1.jsonl

The harness keeps two loopback connections, recreates identical tiny tables
for every (seed, query) pair, executes the query on both, and appends every
classification to a JSONL file immediately so partial results survive.
Every statement is bounded by SIGALRM.  Wrong answers are greedily minimised
by deleting rows from the tables while the difference persists.
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from pathlib import Path

import psycopg

try:
    from . import compare as C
    from . import dataset as D
    from . import queries as Q
except ImportError:  # flat layout
    import compare as C
    import dataset as D
    import queries as Q

QUERY_TIMEOUT = 8.0
SETUP_TIMEOUT = 20.0


class _Timeout(Exception):
    pass


def _alarm(signum, frame):
    raise _Timeout()


def timed(cur, sql: str, secs: float) -> dict:
    signal.setitimer(signal.ITIMER_REAL, secs)
    t0 = time.time()
    try:
        cur.execute(sql)
        if cur.description is None:
            out = {"ok": True, "rows": [], "oids": [], "err": None,
                   "state": None, "ms": (time.time() - t0) * 1000}
        else:
            rows = [tuple(r) for r in cur.fetchall()]
            oids = [d.type_code for d in cur.description]
            out = {"ok": True, "rows": rows, "oids": oids, "err": None,
                   "state": None, "ms": (time.time() - t0) * 1000}
        return out
    except BaseException as e:  # noqa: BLE001
        return {"ok": False, "rows": [], "oids": [], "err":
                str(e).splitlines()[0][:400] if not isinstance(e, _Timeout) else "TIMEOUT",
                "state": C.sqlstate(e), "ms": (time.time() - t0) * 1000}
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)


def setup_both(pgc, esc, ds: D.Dataset) -> str | None:
    for sql in D.all_setup_sql(ds):
        for label, cur in (("PG", pgc), ("ES", esc)):
            r = timed(cur, sql, SETUP_TIMEOUT)
            if not r["ok"]:
                return f"{label} setup failed on {sql[:70]!r}: {r['err']}"
    return None


def run_pair(pgc, esc, q: dict, ordered: bool) -> dict:
    pg = timed(pgc, q["sql"], QUERY_TIMEOUT)
    es = timed(esc, q["sql"], QUERY_TIMEOUT)
    cls = C.classify(pg, es, ordered)
    if cls["class"] == "B" and q.get("refused") and C.state_class(es["state"]) == "0A":
        cls["class"] = "REFUSED_OK"
        cls["detail"] = f"documented refusal, clean 0A: {es['err']}"
    elif cls["class"] == "B" and q.get("refused") and C.state_class(es["state"]) != "0A":
        cls["class"] = "REFUSED_BAD_CODE"
    return cls, pg, es


def minimise(pgc, esc, q: dict, ds: D.Dataset) -> D.Dataset:
    """Greedily delete rows while the wrong answer persists."""
    cur_ds = ds.clone()
    for _ in range(6):
        changed = False
        for t in ("o", "i", "o2", "i2"):
            rows = cur_ds.tables[t]
            if not rows:
                continue
            for idx in range(len(rows) - 1, -1, -1):
                trial = cur_ds.clone()
                del trial.tables[t][idx]
                err = setup_both(pgc, esc, trial)
                if err:
                    continue
                cls, _, _ = run_pair(pgc, esc, q, q["ordered"])
                if cls["class"] in ("A", "B", "C", "D", "REFUSED_BAD_CODE"):
                    cur_ds = trial
                    changed = True
        if not changed:
            break
    return cur_ds


def minimal_data(ds: D.Dataset) -> dict:
    return {t: [tuple(r[c] for c in D.COLUMNS) for r in ds.tables[t]]
            for t in ("o", "i", "o2", "i2") if ds.tables[t]}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--pg-port", type=int, default=19900)
    ap.add_argument("--es-port", type=int, default=19910)
    ap.add_argument("--cases", type=int, default=12, help="number of seeds")
    ap.add_argument("--start-seed", type=int, default=0)
    ap.add_argument("--out", default="findings.jsonl")
    ap.add_argument("--group", default=None, help="only this query group")
    ap.add_argument("--minimise", action="store_true")
    ap.add_argument("--quiet", action="store_true")
    ap.add_argument("--limit", type=int, default=0, help="max queries per seed")
    args = ap.parse_args()

    pg = psycopg.connect(f"host=127.0.0.1 port={args.pg_port} dbname=postgres user=miguel",
                         autocommit=True)
    es = psycopg.connect(f"host=127.0.0.1 port={args.es_port} dbname=esuyo user=esuyo",
                         autocommit=True)
    pgc, esc = pg.cursor(), es.cursor()

    specs = Q.QUERIES
    if args.group:
        specs = [q for q in specs if q["group"] == args.group]
    if args.limit:
        specs = specs[:args.limit]
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text("")

    counts: dict[str, int] = {}
    started = time.time()
    for seed in range(args.start_seed, args.start_seed + args.cases):
        ds = D.gen_dataset(seed)
        for qi, q in enumerate(specs):
            err = setup_both(pgc, esc, ds)
            if err:
                rec = dict(seed=seed, name=q["name"], cls="SETUP_ERR", detail=err)
                with out.open("a", encoding="utf-8") as f:
                    f.write(json.dumps(rec, default=str) + "\n")
                counts["SETUP_ERR"] = counts.get("SETUP_ERR", 0) + 1
                continue
            cls, pg_r, es_r = run_pair(pgc, esc, q, q["ordered"])
            c = cls["class"]
            counts[c] = counts.get(c, 0) + 1
            rec = dict(seed=seed, name=q["name"], group=q["group"], cls=c,
                       detail=cls["detail"], sql=q["sql"], ordered=q["ordered"],
                       refused=q.get("refused", False),
                       pg_ms=round(pg_r["ms"], 2), es_ms=round(es_r["ms"], 2),
                       pg_state=pg_r["state"], es_state=es_r["state"])
            if "pg_rows" in cls:
                rec["pg_rows"] = cls["pg_rows"]
                rec["es_rows"] = cls["es_rows"]
                rec["pg_n"] = cls["pg_n"]
                rec["es_n"] = cls["es_n"]
            if c in ("A", "B", "C", "REFUSED_BAD_CODE") and args.minimise:
                try:
                    mds = minimise(pgc, esc, q, ds)
                    rec["minimal_data"] = minimal_data(mds)
                    rec["minimal_rows"] = sum(len(mds.tables[t]) for t in mds.tables)
                except BaseException as e:  # noqa: BLE001
                    rec["minimise_error"] = str(e)[:200]
            with out.open("a", encoding="utf-8") as f:
                f.write(json.dumps(rec, default=str) + "\n")
            if not args.quiet and c not in ("OK", "REFUSED_OK", "D"):
                print(f"[{seed}/{qi}] {c:16s} {q['name']:28s} {cls['detail'][:100]}",
                      flush=True)
        if not args.quiet:
            print(f"seed {seed} done: {counts} elapsed {time.time()-started:.1f}s",
                  flush=True)

    summary = dict(counts=counts, total=sum(counts.values()),
                   elapsed_s=round(time.time() - started, 1),
                   specs=len(specs), out=str(out))
    out.with_suffix(".summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary), flush=True)
    pg.close(); es.close()


if __name__ == "__main__":
    main()
