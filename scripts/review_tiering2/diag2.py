#!/usr/bin/env python3
import sys, pathlib, shutil, os, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import review2 as R
BIN = os.path.expanduser("~/bench/wt-review-tiering2/target/release/esuyo-server")

def run(tag, nworkers, persistent, tx, dur=8):
    root = pathlib.Path(os.path.expanduser(f"~/bench/wt-review-tiering2/work-fd2-{tag}"))
    shutil.rmtree(root, ignore_errors=True)
    hot, warm = root / "hot", root / "warm"
    s = R.Server("fd", BIN, hot, {"warm": warm}, port=19433)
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
                c = s.connect(autocommit=True, options="-c statement_timeout=5000") if persistent else None
                while not stop.is_set():
                    with lock:
                        cnt[0] += 1; q = cnt[0]
                    try:
                        if tx:
                            c.execute("BEGIN")
                            c.execute(f"INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'W', 1.0, {1000000+q})")
                            c.execute("SAVEPOINT sp")
                            c.execute(f"UPDATE trades SET px = 2.0 WHERE qty = {1000000+q}")
                            c.execute("ROLLBACK TO sp")
                            c.execute("COMMIT")
                        elif persistent:
                            c.execute(f"INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'W', 1.0, {1000000+q})")
                        else:
                            R.q_server(s, f"INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'W', 1.0, {1000000+q})", timeout=5)
                        with lock: oks[0] += 1
                    except Exception as e:
                        with lock: errs.append(str(e).splitlines()[0])
                        if tx:
                            try: c.execute("ROLLBACK")
                            except Exception: pass
                if c: c.close()
            except Exception as e:
                with lock: errs.append("CONN:" + str(e).splitlines()[0])
        def mover():
            i = 0
            c = s.connect(autocommit=True, options="-c statement_timeout=5000")
            while not stop.is_set():
                try:
                    c.execute(f"MOVE PARTITION '2026-12-11' TO TIER {'warm' if i % 2 == 0 else 'hot'}")
                    with lock: moves[0] += 1
                except Exception as e:
                    with lock: errs.append("M:" + str(e).splitlines()[0])
                i += 1
            c.close()
        th = [threading.Thread(target=worker, args=(k,), daemon=True) for k in range(nworkers)]
        mt = threading.Thread(target=mover, daemon=True)
        t0 = time.time()
        for t in th: t.start()
        mt.start()
        time.sleep(dur)
        stop.set()
        for t in th + [mt]:
            t.join(timeout=10)
        print(tag, "ok", oks[0], "moves", moves[0], "errs", len(errs), errs[:3], flush=True)
    finally:
        s.stop()

run("newconn64", 64, False, False)
run("pers64", 64, True, False)
run("pers8", 8, True, False)
run("tx16", 16, True, True)
