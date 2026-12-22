#!/usr/bin/env python3
import sys, pathlib, shutil, os, time
sys.path.insert(0, str(pathlib.Path(__file__).parent))
import review2 as R
BIN = os.path.expanduser("~/bench/wt-review-tiering2/target/release/esuyo-server")
root = pathlib.Path(os.path.expanduser("~/bench/wt-review-tiering2/work-snapboot"))
shutil.rmtree(root, ignore_errors=True)
root.mkdir(parents=True)
sec = root / "secret.txt"; sec.write_text("review-secret-123\n")
lhot, lwarm = root/"lhot", root/"lwarm"
fhot, fwarm = root/"fhot", root/"fwarm"
lp = 19440; lr = 19441; fp = 19442; fr = 19443
l = R.Server("l", BIN, lhot, {"warm": lwarm}, port=lp, extra=[
    "--role","leader","--repl-listen",f"127.0.0.1:{lr}",
    "--cluster-secret-file",str(sec),"--node-id","leader"])
l.start()
try:
    R.q_server(l, R.CREATE_TRADES)
    R.seed(l, "2026-12-11", 0, 500, 0)
    R.q_server(l, "MOVE PARTITION '2026-12-11' TO TIER warm")
    print("leader tier", R.q_server(l, "SELECT partition,tier FROM pg_tier_partitions WHERE partition='2026.12.11'"), flush=True)
    f = R.Server("f", BIN, fhot, {"warm": fwarm}, port=fp, extra=[
        "--role","replica","--follow",f"127.0.0.1:{lr}",
        "--repl-listen",f"127.0.0.1:{fr}",
        "--cluster-secret-file",str(sec),"--node-id","follower"])
    f.start()
    try:
        t0=time.time(); ok=False
        while time.time()-t0 < 30:
            try:
                n = R.q_server(f, "SELECT COUNT(*) FROM trades")[0][0]
                if n == 500: ok=True; break
            except Exception: pass
            time.sleep(0.2)
        print("bootstrap ok", ok, "count", R.q_server(f,"SELECT COUNT(*) FROM trades"), flush=True)
        ld = R.table_digest(l, "trades"); fd = R.table_digest(f, "trades")
        print("digests equal", ld == fd, ld[0], fd[0], flush=True)
        print("follower tiers", R.q_server(f, "SELECT partition,tier FROM pg_tier_partitions WHERE partition='2026.12.11'"), flush=True)
        print("follower stray", R.stray_state(fhot) + R.stray_state(fwarm) + R.journals(fhot), flush=True)
        print("follower log", f.log_text()[-400:].replace("\n"," | "), flush=True)
    finally:
        f.stop()
finally:
    l.stop()
