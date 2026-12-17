#!/usr/bin/env python3
"""Quick probe: COPY FROM STDIN inside an explicit transaction (round 2)."""
import sys
from pathlib import Path
import shutil

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from txdml.common import start_esuyo  # noqa: E402

wd = Path.home() / "bench/wt-review-txdml3-srv/probe"
shutil.rmtree(wd, ignore_errors=True)
es = start_esuyo(wd, 21750, ready_timeout=60)
try:
    c = es.connect(autocommit=True)
    c.execute("CREATE TABLE cp(k BIGINT, v BIGINT, s TEXT)")
    c.execute("BEGIN")
    c.execute("INSERT INTO cp VALUES (1,1,'a')")
    try:
        with c.cursor() as cur:
            with cur.copy("COPY cp(k,v,s) FROM STDIN") as cp:
                cp.write("2\t2\tb\n3\t3\tc\n")
        print("COPY_OK staged", flush=True)
    except Exception as e:  # noqa: BLE001
        print("COPY_ERR", type(e).__name__, str(e)[:200], flush=True)
    own = [tuple(r) for r in c.execute("SELECT k,v,s FROM cp ORDER BY k").fetchall()]
    o = es.connect(autocommit=True)
    obs = [tuple(r) for r in o.execute("SELECT k,v,s FROM cp ORDER BY k").fetchall()]
    print("own", own, "obs", obs, flush=True)
    c.execute("COMMIT")
    print("after", [tuple(r) for r in o.execute("SELECT k,v,s FROM cp ORDER BY k").fetchall()], flush=True)
    c.close()
    o.close()
finally:
    es.stop()
