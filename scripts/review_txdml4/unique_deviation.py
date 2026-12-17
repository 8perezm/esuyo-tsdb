#!/usr/bin/env python3
"""Task 5: what a typical ORM sees for a duplicate INSERT inside a block.

Runs the same flow side by side on PG 18.7 and esuyo, using psycopg with
autocommit=False (the ORM default):

  BEGIN; INSERT dup (catch); INSERT other; COMMIT (catch);
  SELECT after commit (catch); ROLLBACK (catch); SELECT after rollback (catch).

Records exact SQLSTATE / messages at each step and the final committed rows,
so the deviation and its client-impact can be documented precisely.
"""
from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from txdml.common import start_esuyo, start_pg  # noqa: E402

WDP = Path.home() / "bench/wt-review-txdml3-srv/unique-dev-pg"
WDE = Path.home() / "bench/wt-review-txdml3-srv/unique-dev-es"
for wd in (WDP, WDE):
    shutil.rmtree(wd, ignore_errors=True)
pg = start_pg(WDP, 21782)
es = start_esuyo(WDE, 21783, ready_timeout=90)


def code(exc):
    return getattr(exc, "sqlstate", None) or type(exc).__name__


def flow(srv):
    c = srv.connect(autocommit=False)
    c.execute("DROP TABLE IF EXISTS uq")
    c.execute("CREATE TABLE uq(id BIGINT PRIMARY KEY, v BIGINT, s TEXT)")
    c.execute("INSERT INTO uq VALUES (1,1,'orig')")
    c.commit()
    steps = {}

    def do(name, sql):
        try:
            cur = c.execute(sql)
            rows = [tuple(r) for r in cur.fetchall()] if cur.description else None
            steps[name] = {"status": "ok", "rows": rows}
        except Exception as exc:  # noqa: BLE001
            steps[name] = {"status": "err", "code": code(exc), "msg": str(exc)[:160]}

    do("begin", "BEGIN")
    do("insert_duplicate_id1", "INSERT INTO uq VALUES (1,999,'dup')")
    do("insert_other_id2", "INSERT INTO uq VALUES (2,2,'other')")
    do("commit", "COMMIT")
    do("select_after_failed_commit", "SELECT id,v,s FROM uq ORDER BY id")
    do("rollback", "ROLLBACK")
    do("select_after_rollback", "SELECT id,v,s FROM uq ORDER BY id")
    do("insert_id3_after_rollback", "INSERT INTO uq VALUES (3,3,'after')")
    do("commit2", "COMMIT")
    obs = srv.connect(autocommit=True)
    final = [tuple(r) for r in obs.execute("SELECT id,v,s FROM uq ORDER BY id").fetchall()]
    obs.close()
    c.close()
    return steps, final


try:
    pg_steps, pg_final = flow(pg)
    es_steps, es_final = flow(es)
    out = {"pg": {"steps": pg_steps, "final": pg_final},
           "esuyo": {"steps": es_steps, "final": es_final},
           "final_equal": pg_final == es_final}
    (HERE / "results").mkdir(exist_ok=True)
    (HERE / "results/unique-deviation.json").write_text(json.dumps(out, indent=2, default=str))
    print(json.dumps(out, indent=2, default=str), flush=True)
finally:
    es.stop()
    pg.stop()
