#!/usr/bin/env python3
"""Probe: is COPY into an unkeyed table rolled back with the block?"""
import sys
from pathlib import Path
import shutil

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from txdml.common import start_esuyo  # noqa: E402

wd = Path.home() / "bench/wt-review-txdml3-srv/probe_cr"
shutil.rmtree(wd, ignore_errors=True)
es = start_esuyo(wd, 21750, ready_timeout=60)
try:
    c = es.connect(autocommit=True)
    c.execute("CREATE TABLE cp(k BIGINT, v BIGINT, s TEXT)")
    o = es.connect(autocommit=True)

    def show(tag):
        print(tag, [tuple(r) for r in o.execute("SELECT k,v,s FROM cp ORDER BY s").fetchall()], flush=True)

    # Case 1: COPY then ROLLBACK
    c.execute("BEGIN")
    c.execute("INSERT INTO cp VALUES (1,1,'a')")
    with c.cursor() as cur:
        with cur.copy("COPY cp(k,v,s) FROM STDIN") as cp:
            cp.write("2\t2\tb\n3\t3\tc\n")
    show("after COPY (own-side observer)")
    c.execute("ROLLBACK")
    show("after ROLLBACK")

    # Case 2: COPY alone then ROLLBACK
    c.execute("BEGIN")
    with c.cursor() as cur:
        with cur.copy("COPY cp(k,v,s) FROM STDIN") as cp:
            cp.write("4\t4\td\n")
    c.execute("ROLLBACK")
    show("after COPY-alone ROLLBACK")

    # Case 3: COPY then COMMIT
    c.execute("BEGIN")
    with c.cursor() as cur:
        with cur.copy("COPY cp(k,v,s) FROM STDIN") as cp:
            cp.write("5\t5\te\n")
    c.execute("COMMIT")
    show("after COPY COMMIT")
    c.close(); o.close()
finally:
    es.stop()
