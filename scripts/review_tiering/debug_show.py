import os, sys, pathlib, shutil, time
sys.path.insert(0, os.path.dirname(__file__))
import tiering_review as tr
BIN = os.path.expanduser("~/bench/wt-review-tiering/target/debug/esuyo-server")
work = pathlib.Path(os.path.expanduser("~/bench/wt-review-tiering/dbg-show"))
if work.exists(): shutil.rmtree(work)
s = tr.Server("dbgshow", BIN, work / "hot", {"warm": work / "warm"})
s.start()
try:
    tr.q_server(s, tr.CREATE_TRADES)
    tr.seed(s, "2026-12-11", 0, 10, 0)
    tr.q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm")
    for sql in ["SHOW TIERS", "SET TIER POLICY warm AFTER '1 days'", "SHOW TIERS"]:
        try:
            print(sql, "->", tr.q_server(s, sql))
        except Exception as e:
            print(sql, "-> ERR", str(e).splitlines()[0])
    print("policy file", (work / "hot" / ".tier-policy").exists())
finally:
    s.stop()
