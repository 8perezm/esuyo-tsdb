#!/usr/bin/env python3
"""Single-run variant of review_backup4/stress_nasty.py that PRESERVES the
server log (the original deletes the work dir, log included, in `finally`)
and keeps the data dir when poisoning is detected. One run per invocation;
loop externally to measure the baseline poison rate.

Env: ESUYO_BIN, RB_PORT0 (default 21400), RB_ROOT (per-run parent,
default /dev/shm/fix-backup5-run), NASTY_ROUNDS (default 200),
NASTY_ALLOW_CORRUPT (default 1 -> BACKUP TO ... ALLOW CORRUPT).
Exit code: 0 clean, 2 poisoned, 1 other failure.
"""
import os
import re
import shutil
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "review_backup4"))
sys.path.insert(0, os.path.join(HERE, "..", "review_backup"))
import rb4_util as U  # noqa: F401,E402
from rb4_util import Server, cli_verify  # noqa: E402
from rb4_util import rb  # noqa: E402

RUN = sys.argv[1] if len(sys.argv) > 1 else "0"
ROOT = os.environ.get("RB_ROOT", "/dev/shm/fix-backup5-run")
BASE = os.path.join(ROOT, f"run-{RUN}")
ROUNDS = int(os.environ.get("NASTY_ROUNDS", "200"))
ALLOW = os.environ.get("NASTY_ALLOW_CORRUPT", "1") == "1"


def main():
    shutil.rmtree(BASE, ignore_errors=True)
    os.makedirs(BASE)
    work = os.path.join(BASE, "nasty")
    os.makedirs(work)
    rb.ROOT = work
    s = Server("nasty", data_dir=os.path.join(work, "data")).start()
    stop = threading.Event()
    errs = []
    nfail = 0
    details = []
    try:
        c = s.conn()
        cur = c.cursor()
        cur.execute(rb.CREATE_T)
        for i in range(100):
            rb.ins_t(cur, i)
        cur.execute("SEAL TABLE t")
        cur.execute("CREATE TABLE u (id LONG, v LONG)")
        for i in range(50):
            cur.execute("INSERT INTO u VALUES (%s, %s)", (i, i))
        cur.execute("CREATE TABLE w (id LONG, sym SYMBOL, v LONG) CLUSTER BY (sym)")
        for i in range(50):
            cur.execute("INSERT INTO w VALUES (%s, %s, %s)", (i, f"S{i % 3}", i))
        c.close()

        def writer(wid):
            try:
                cc = s.conn()
                cu = cc.cursor()
                n = 500_000 + wid * 100_000
                while not stop.is_set():
                    ops = [
                        lambda: rb.ins_t(cu, n),
                        lambda: cu.execute(
                            "UPDATE t SET qty = qty + 1 WHERE sym = 'S1'"
                        ),
                        lambda: cu.execute("DELETE FROM t WHERE qty = %s", (n,)),
                        lambda: cu.execute("INSERT INTO u VALUES (%s, %s)", (n, n)),
                        lambda: cu.execute("DELETE FROM u WHERE id = %s", (n - 1,)),
                        lambda: cu.execute(
                            "INSERT INTO w VALUES (%s, %s, %s)", (n, f"S{n % 3}", n)
                        ),
                        lambda: cu.execute("DELETE FROM w WHERE id = %s", (n - 2,)),
                    ]
                    for op in ops:
                        try:
                            op()
                        except Exception:
                            pass
                    n += 1
            except Exception as e:
                if not stop.is_set():
                    errs.append(f"w{wid}: {str(e)[:800]}")

        def sealer():
            try:
                cc = s.conn()
                cu = cc.cursor()
                n = 0
                while not stop.is_set():
                    try:
                        cu.execute("SEAL TABLE w")
                        cu.execute("CREATE TABLE scratch (id LONG, v LONG)")
                        cu.execute("INSERT INTO scratch VALUES (%s, %s)", (n, n))
                        cu.execute("DROP TABLE scratch")
                    except Exception as e:
                        errs.append(f"sealer: {str(e)[:800]}")
                    n += 1
                    time.sleep(0.02)
            except Exception as e:
                if not stop.is_set():
                    errs.append(f"sealer-outer: {str(e)[:800]}")

        threads = [threading.Thread(target=writer, args=(i,), daemon=True) for i in range(2)]
        threads.append(threading.Thread(target=sealer, daemon=True))
        for t in threads:
            t.start()
        time.sleep(0.5)
        import psycopg

        bc = psycopg.connect(
            host="127.0.0.1", port=s.port, user="esuyo", dbname="esuyo",
            autocommit=True, connect_timeout=10,
        )
        bcur = bc.cursor()
        t0 = time.time()
        if ROUNDS == 0:
            # No-backup control: same writer/sealer churn, no BACKUP loop.
            time.sleep(12)
        for i in range(ROUNDS):
            dest = os.path.join(work, f"bk-{i}")
            try:
                suffix = " ALLOW CORRUPT" if ALLOW else ""
                bcur.execute(f"BACKUP TO '{dest}'{suffix}")
                bcur.fetchall()
            except Exception as e:
                nfail += 1
                if len(details) < 5:
                    details.append(f"i={i}: {str(e)[:400]}")
                continue
            vok, vout = cli_verify(dest, deep=(i % 10 == 0))
            if not vok:
                nfail += 1
                if len(details) < 5:
                    details.append(f"i={i} verify failed: {vout[:300]}")
            shutil.rmtree(dest, ignore_errors=True)
        dur = time.time() - t0
        stop.set()
        for t in threads:
            t.join(timeout=5)
        # Probe: a fresh write must succeed on a healthy node.
        try:
            pc = s.conn(); pcu = pc.cursor()
            pcu.execute("SEAL TABLE w")
            pc.close()
        except Exception as e:
            errs.append(f"probe: {str(e)[:800]}")
        time.sleep(0.3)
        log = s.read_log()
        # Preserve the log BEFORE any cleanup (the whole point).
        with open(os.path.join(BASE, "server.log"), "w") as f:
            f.write(log)
        badlog = [
            ln for ln in log.splitlines()
            if "online backup source check" in ln
            and re.search(r"corrupt_files=[1-9]", ln)
        ]
        hit_lines = [
            ln for ln in log.splitlines()
            if "poison" in ln or "apply failed" in ln or "outcome unknown" in ln
        ]
        poisoned = (
            "apply state poisoned" in log
            or any("apply state poisoned" in e for e in errs)
        )
        ok = nfail == 0 and not badlog and not errs and not poisoned
        print(
            f"RESULT nasty-loop run={RUN} {'PASS' if ok else 'FAIL'} "
            f"poisoned={poisoned} rounds={ROUNDS} allow={ALLOW} dur={dur:.1f}s "
            f"fail={nfail} details={details} errs={errs[:4]} "
            f"corrupt_log_lines={badlog[:2]} hit_lines={hit_lines[:6]}",
            flush=True,
        )
        return 2 if poisoned else (0 if ok else 1)
    finally:
        stop.set()
        try:
            s.stop()
        except Exception:
            pass
        # Re-copy log after stop (in case buffered), keep work dir if poisoned.
        try:
            src_log = os.path.join(work, "nasty", "server.log")
            if os.path.isfile(src_log):
                shutil.copyfile(src_log, os.path.join(BASE, "server.log"))
        except Exception:
            pass
        # Caller decides deletion of BASE; keep everything for inspection.


if __name__ == "__main__":
    sys.exit(main())
