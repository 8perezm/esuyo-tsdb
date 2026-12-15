#!/usr/bin/env python3
import sys, pathlib, shutil, os, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import review2 as R
BIN = os.path.expanduser("~/bench/wt-review-tiering2/target/release/esuyo-server")

def run(nworkers, do_tx, dur=4, use_q=True):
    tag = f"tx{nworkers}"
    root = pathlib.Path(os.path.expanduser(f"~/bench/wt-review-tiering2/work-{tag}"))
    shutil.rmtree(root, ignore_errors=True)
    hot, warm = root / "hot", root / "warm"
    s = R.Server(tag, BIN, hot, {"warm": warm}, port=19435)
    s.start()
    try:
        R.q_server(s, R.CREATE_TRADES)
        R.seed(s, "2026-12-11", 0, 3000, 0)
        stop = threading.Event()
        errs = []
        oks = [0]
        lock = threading.Lock()
        cnt = [0]
        def worker(k):
            try:
                c = s.connect(autocommit=True, options="-c statement_timeout=5000")
                while not stop.is_set():
                    with lock:
                        cnt[0] += 1; q = cnt[0]
                    try:
                        if do_tx:
                            c.execute("BEGIN")
                            c.execute(f"INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'W', 1.0, {1000000+q})")
                            c.execute("SAVEPOINT sp")
                            c.execute(f"UPDATE trades SET px = 2.0 WHERE qty = {1000000+q}")
                            c.execute("ROLLBACK TO sp")
                            c.execute("COMMIT")
                        else:
                            R.q_server(s, f"INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'W', 1.0, {1000000+q})", timeout=5)
                        with lock: oks[0] += 1
                    except Exception as e:
                        with lock: errs.append(str(e).splitlines()[0])
                        if do_tx:
                            try: c.execute("ROLLBACK")
                            except Exception: pass
                            break
                c.close()
            except Exception as e:
                with lock: errs.append("CONN:" + str(e).splitlines()[0])
        def mover():
            i = 0
            while not stop.is_set():
                try:
                    R.q_server(s, f"MOVE PARTITION '2026-12-11' TO TIER {'warm' if i % 2 == 0 else 'hot'}", timeout=5)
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
        print(tag, "tx" if do_tx else "ins", "ok", oks[0], "errs", len(errs), errs[:4], flush=True)
    finally:
        s.stop()

run(16, True, 4)
run(16, False, 4)
