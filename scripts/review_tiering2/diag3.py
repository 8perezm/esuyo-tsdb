#!/usr/bin/env python3
import sys, pathlib, shutil, os, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import review2 as R
BIN = os.path.expanduser("~/bench/wt-review-tiering2/target/release/esuyo-server")
root = pathlib.Path(os.path.expanduser("~/bench/wt-review-tiering2/work-txmove"))
shutil.rmtree(root, ignore_errors=True)
hot, warm = root / "hot", root / "warm"
s = R.Server("txm", BIN, hot, {"warm": warm}, port=19434)
s.start()
try:
    R.q_server(s, R.CREATE_TRADES)
    R.seed(s, "2026-12-11", 0, 1000, 0)
    print("persistent MOVE sequence test", flush=True)
    c = s.connect(autocommit=True)
    for i, tgt in enumerate(["warm", "hot", "warm"]):
        try:
            cur = c.execute(f"MOVE PARTITION '2026-12-11' TO TIER {tgt}")
            print("  move", i, tgt, "ok", cur.statusmessage, flush=True)
        except Exception as e:
            print("  move", i, tgt, "ERR", str(e).splitlines()[0], flush=True)
    c.close()
    # move back hot for tx test
    R.q_server(s, "MOVE PARTITION '2026-12-11' TO TIER hot")
    print("tx+move test", flush=True)
    c = s.connect(autocommit=False)
    c.execute("BEGIN")
    c.execute("INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'TX', 1.0, 7777777)")
    print("  tx insert ok", flush=True)
    c.execute("SAVEPOINT a")
    c.execute("UPDATE trades SET px = 2.0 WHERE qty = 7777777")
    print("  tx update ok", flush=True)
    res = {}
    def mover():
        try:
            R.q_server(s, "MOVE PARTITION '2026-12-11' TO TIER warm", timeout=20)
            res["move"] = "ok"
        except Exception as e:
            res["move"] = str(e).splitlines()[0]
    mt = threading.Thread(target=mover)
    mt.start()
    time.sleep(1.0)
    try:
        c.execute("ROLLBACK TO a")
        print("  rollback to ok", flush=True)
        c.execute("COMMIT")
        print("  commit ok", flush=True)
    except Exception as e:
        print("  tx ERR", str(e).splitlines()[0], flush=True)
    mt.join(timeout=25)
    print("  mover:", res, flush=True)
    c.close()
    time.sleep(1)
    for table in ["trades"]:
        try:
            print("  count", R.q_server(s, f"SELECT COUNT(*) FROM {table}"), flush=True)
            print("  row", R.q_server(s, "SELECT ts, sym, px, qty FROM trades WHERE qty=7777777"), flush=True)
        except Exception as e:
            print("  query ERR", str(e).splitlines()[0], flush=True)
    print("  tiers", R.q_server(s, "SELECT partition, tier FROM pg_tier_partitions WHERE partition='2026.12.11'"), flush=True)
    print("  hot files", sorted(p.name for p in (hot/"2026.12.11"/"trades").glob("*")) if (hot/"2026.12.11"/"trades").exists() else None, flush=True)
    print("  warm files", sorted(p.name for p in (warm/"2026.12.11"/"trades").glob("*")) if (warm/"2026.12.11"/"trades").exists() else None, flush=True)
    print("log tail", s.log_text()[-500:].replace("\n", " | "), flush=True)
finally:
    s.stop()
