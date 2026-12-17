#!/usr/bin/env python3
"""Nastier churn variant of stress_and_sql.py (round-5 HIGH A guard).

The original 200-backup stress churns INSERT/UPDATE/DELETE on sealed
and open tables. This variant additionally churns SEAL cycles and
CREATE/DROP TABLE cycles on *other* tables while backups run: the
snapshot cut must never false-refuse a healthy backup because a
generation flipped or a table was dropped behind the copy, and the
staged source scan must verdict live-missing files from generations
replaced after the cut as unverified, never corrupt.

Run (laptop):
  ESUYO_BIN=.../esuyo-server RB_PORT0=20845 \
  RB_ROOT=/dev/shm/review-backup4-run/stress-nasty \
  PYTHONPATH=$HOME/bench/pyclient python3 stress_nasty.py
"""
import os
import re
import shutil
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rb4_util as U  # noqa: F401,E402
from rb4_util import Server, cli_verify, report, run_cli  # noqa: E402
from rb4_util import rb  # noqa: E402

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup4-run/stress-nasty")
os.makedirs(ROOT, exist_ok=True)
rb.ROOT = os.path.join(ROOT, "srv")
os.makedirs(rb.ROOT, exist_ok=True)

ROUNDS = int(os.environ.get("NASTY_ROUNDS", "200"))


def main():
    work = os.path.join(ROOT, "nasty")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    rb.ROOT = work
    s = Server("nasty", data_dir=os.path.join(work, "data")).start()
    stop = threading.Event()
    errs = []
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
                    # Individual ops may lose a seal race ("changed
                    # layout during DELETE; retry") — transient and
                    # expected under seal churn. The backup verdicts
                    # are the hard failure signal, not writer retries.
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
                    errs.append(f"w{wid}: {str(e)[:120]}")

        def sealer():
            try:
                cc = s.conn()
                cu = cc.cursor()
                n = 0
                while not stop.is_set():
                    cu.execute("SEAL TABLE w")
                    cu.execute("CREATE TABLE scratch (id LONG, v LONG)")
                    cu.execute("INSERT INTO scratch VALUES (%s, %s)", (n, n))
                    cu.execute("DROP TABLE scratch")
                    n += 1
                    time.sleep(0.02)
            except Exception as e:
                if not stop.is_set():
                    errs.append(f"sealer: {str(e)[:120]}")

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
        nfail = 0
        details = []
        t0 = time.time()
        for i in range(ROUNDS):
            dest = os.path.join(work, f"bk-{i}")
            try:
                bcur.execute(f"BACKUP TO '{dest}'")
                bcur.fetchall()
            except Exception as e:
                nfail += 1
                if len(details) < 5:
                    details.append(f"i={i}: {str(e)[:200]}")
                continue
            vok, vout = cli_verify(dest, deep=(i % 10 == 0))
            if not vok:
                nfail += 1
                if len(details) < 5:
                    details.append(f"i={i} verify failed: {vout[:160]}")
            shutil.rmtree(dest, ignore_errors=True)
        dur = time.time() - t0
        stop.set()
        for t in threads:
            t.join(timeout=5)
        log = s.read_log()
        badlog = [
            ln for ln in log.splitlines()
            if "online backup source check" in ln
            and re.search(r"corrupt_files=[1-9]", ln)
        ]
        ok = nfail == 0 and not badlog and not errs
        report(
            "stress-nasty", "churn-delete-update-seal-drop",
            "PASS" if ok else "FAIL",
            f"rounds={ROUNDS} dur={dur:.1f}s fail={nfail} details={details} "
            f"writer_errs={errs[:3]} corrupt_log_lines={badlog[:3]}",
        )
        return 0 if ok else 1
    finally:
        stop.set()
        try:
            s.stop()
        except Exception:
            pass
        shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
