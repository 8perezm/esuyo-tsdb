import os, sys, time, pathlib, shutil, subprocess
sys.path.insert(0, os.path.dirname(__file__))
import tiering_review as tr

BIN = os.path.expanduser("~/bench/wt-review-tiering/target/debug/esuyo-server")
for case in sys.argv[1:]:
    if case == "pol":
        work = pathlib.Path(os.path.expanduser("~/bench/wt-review-tiering/dbg-pol"))
        if work.exists(): shutil.rmtree(work)
        s = tr.Server("dbgpol", BIN, work / "hot", {"warm": work / "warm", "cold": work / "cold"},
                      extra=["--tier-policy-scan-secs", "1"])
        s.start()
        try:
            print("create", tr.q_server(s, tr.CREATE_TRADES))
            tr.seed(s, "2024-01-01", 0, 5, 0)
            r = tr.q_server(s, "SET TIER POLICY warm AFTER '30 days', cold AFTER '365 days'")
            print("set policy result", r)
            print("files", [p.name for p in (work / "hot").iterdir()])
            print("policy file", (work / "hot" / ".tier-policy").read_text() if (work / "hot" / ".tier-policy").exists() else None)
            time.sleep(3)
            print("tiers", tr.q_server(s, "SELECT partition, tier FROM pg_tier_partitions"))
            print("locations", (work / "hot" / ".tier-locations").read_text() if (work / "hot" / ".tier-locations").exists() else None)
            print("log", s.log_text())
        finally:
            s.stop()
    elif case == "rel":
        work = pathlib.Path(os.path.expanduser("~/bench/wt-review-tiering/dbg-rel"))
        if work.exists(): shutil.rmtree(work)
        work.mkdir(parents=True)
        cwdA = work / "cwdA"; cwdB = work / "cwdB"; cwdA.mkdir(); cwdB.mkdir()
        hot = work / "hot"
        s3 = tr.Server("relA", BIN, hot, {"warm": "relwarm"}, cwd=str(cwdA))
        s3.start()
        try:
            tr.q_server(s3, tr.CREATE_TRADES)
            tr.seed(s3, "2026-12-11", 0, 30, 0)
            print("move", tr.q_server(s3, "MOVE PARTITION '2026-12-11' TO TIER warm"))
            print("after s3 move cwdA exists", (cwdA / "relwarm" / "2026.12.11").exists(),
                  "cwdB exists", (cwdB / "relwarm" / "2026.12.11").exists())
        finally:
            s3.stop()
        (cwdB / "relwarm").mkdir(exist_ok=True)
        print("after mkdir cwdB", tr.tree_listing(cwdB / "relwarm") if (cwdB / "relwarm").exists() else None)
        s4 = tr.Server("relB", BIN, hot, {}, cwd=str(cwdB))
        s4.start()
        try:
            print("after s4 start cwdA", tr.tree_listing(cwdA / "relwarm")[:5], "cwdB", tr.tree_listing(cwdB / "relwarm")[:5])
            print("query", tr.q_server(s4, "SELECT COUNT(*) FROM trades"))
            print("after s4 query cwdA", tr.tree_listing(cwdA / "relwarm")[:5], "cwdB", tr.tree_listing(cwdB / "relwarm")[:5])
            print("tiers", tr.q_server(s4, "SELECT partition, tier FROM pg_tier_partitions"))
        finally:
            s4.stop()
