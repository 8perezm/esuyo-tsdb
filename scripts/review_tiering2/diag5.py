#!/usr/bin/env python3
import sys, pathlib, shutil, os, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import review2 as R
BIN = os.path.expanduser("~/bench/wt-review-tiering2/target/release/esuyo-server")

def run(tag, nworkers, with_tx, with_select, dur=8):
    root = pathlib.Path(os.path.expanduser(f"~/bench/wt-review-tiering2/work-{tag}"))
    shutil.rmtree(root, ignore_errors=True)
    hot, warm = root / "hot", root / "warm"
    s = R.Server(tag, BIN, hot, {"warm": warm}, port=19436)
    s.start()
    try:
        R.q_server(s, R.CREATE_TRADES)
        R.seed(s, "2026-12-11", 0, 3000, 0)
        stop = threading.Event()
        errs = []
        oks = [0]
        moves = [0]
        lock = threading.Lock()
        cnt = [0]
        def worker(k):
            try:
                c = s.connect(autocommit=True, options="-c statement_timeout=5000")
                while not stop.is_set():
                    with lock:
                        cnt[0] += 1; q = cnt[0]
                    op = q % 3
                    try:
                        if with_tx and op == 0:
                            c.execute("BEGIN")
                            c.execute(f"INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'W', 1.0, {1000000+q})")
                            c.execute("SAVEPOINT sp")
                            c.execute(f"UPDATE trades SET px = 2.0 WHERE qty = {1000000+q}")
                            c.execute("ROLLBACK TO sp")
                            c.execute("COMMIT")
                        elif with_select and op == 1:
                            c.execute("SELECT COUNT(*), SUM(qty) FROM trades")
                        else:
                            c.execute(f"INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'W', 1.0, {1000000+q})")
                        with lock: oks[0] += 1
                    except Exception as e:
                        with lock: errs.append(str(e).splitlines()[0])
                        if with_tx and op == 0:
                            try: c.execute("ROLLBACK")
                            except Exception: pass
                c.close()
            except Exception as e:
                with lock: errs.append("CONN:" + str(e).splitlines()[0])
        def mover():
            i = 0
            while not stop.is_set():
                try:
                    R.q_server(s, f"MOVE PARTITION '2026-12-11' TO TIER {'warm' if i % 2 == 0 else 'hot'}", timeout=5)
                    with lock: moves[0] += 1
                except Exception as e:
                    with lock: errs.append("M:" + str(e).splitlines()[0])
                i += 1
        th = [threading.Thread(target=worker, args=(k,), daemon=True) for k in range(nworkers)]
        mt = threading.Thread(target=mover, daemon=True)
        for t in th: t.start()
        mt.start()
        time.sleep(dur)
        stop.set()
        for t in th + [mt]:
            t.join(timeout=8)
        from collections import Counter
        cc = Counter(errs)
        print(tag, "ok", oks[0], "moves", moves[0], "errs", len(errs), dict(list(cc.items())[:5]), flush=True)
    finally:
        s.stop()

run("f64notx", 64, False, True, 8)
run("f64tx", 64, True, True, 8)
run("f16tx", 16, True, True, 8)
