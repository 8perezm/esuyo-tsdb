#!/usr/bin/env python3
import sys, pathlib, os
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import review2 as R
BIN = os.path.expanduser("~/bench/wt-review-tiering2/target/release/esuyo-server")
root = pathlib.Path(os.path.expanduser("~/bench/wt-review-tiering2/work-alt"))
hot, warm = root/"hot", root/"warm"
s = R.Server("alt2", BIN, hot, {"warm": warm}, port=19444)
s.start()
try:
    try: print("after restart select", R.q_server(s, "SELECT COUNT(*) FROM trades"))
    except Exception as e: print("after restart select ERR", str(e).splitlines()[0])
    try:
        R.q_server(s, "MOVE PARTITION '2026-12-12' TO TIER hot")
        print("move back ok")
    except Exception as e: print("move back ERR", str(e).splitlines()[0])
    try: print("after move back select", R.q_server(s, "SELECT COUNT(*) FROM trades"))
    except Exception as e: print("after move back select ERR", str(e).splitlines()[0])
finally:
    s.stop()
