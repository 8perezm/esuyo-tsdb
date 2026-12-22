#!/usr/bin/env python3
import sys, pathlib, shutil, os, threading, time
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import review2 as R
BIN = os.path.expanduser("~/bench/wt-review-tiering2/target/release/esuyo-server")
root = pathlib.Path(os.path.expanduser("~/bench/wt-review-tiering2/work-fence-diag"))
shutil.rmtree(root, ignore_errors=True)
hot, warm = root / "hot", root / "warm"
s = R.Server("fd", BIN, hot, {"warm": warm}, port=19432)
s.start()
try:
    R.q_server(s, R.CREATE_TRADES)
    R.seed(s, "2026-12-11", 0, 3000, 0)
    stop = threading.Event()
    errs = []
    oks = [0]
    lock = threading.Lock()
    cnt = [0]
    moves = [0]
    def writer(k):
        while not stop.is_set():
            with lock:
                cnt[0] += 1; q = cnt[0]
            try:
                R.q_server(s, f"INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'W', 1.0, {1000000+q})", timeout=5)
                with lock: oks[0] += 1
            except Exception as e:
                with lock: errs.append(str(e).splitlines()[0])
    def mover():
        i = 0
        while not stop.is_set():
            try:
                R.q_server(s, f"MOVE PARTITION '2026-12-11' TO TIER {'warm' if i % 2 == 0 else 'hot'}", timeout=5)
                with lock: moves[0] += 1
            except Exception as e:
                with lock: errs.append("M:" + str(e).splitlines()[0])
            i += 1
    th = [threading.Thread(target=writer, args=(k,), daemon=True) for k in range(8)]
    mt = threading.Thread(target=mover, daemon=True)
    t0 = time.time()
    for t in th: t.start()
    mt.start()
    time.sleep(10)
    stop.set()
    for t in th + [mt]:
        t.join(timeout=10)
    print("ok inserts", oks[0], "moves", moves[0], "errs", len(errs), errs[:5], flush=True)
    print("count", R.q_server(s, "SELECT COUNT(*) FROM trades")[0][0], flush=True)
finally:
    s.stop()
