#!/usr/bin/env python3
"""Ordinary psycopg script with autocommit OFF, end to end.

This is the usage pattern review requirement 6 asks to lock down:
a stock psycopg3 connection (autocommit off — every statement runs
inside a transaction block until commit/rollback) creating two
tables, inserting into both, selecting them back, deleting,
updating, and committing; plus rollback and error variants.

Spawns a standalone ``esuyo-server`` on loopback, runs the checks,
and exits non-zero on the first failure. Requires psycopg (on the
bench host: ``PYTHONPATH=~/bench/pyclient``).

Usage:
    PYTHONPATH=~/bench/pyclient python3 scripts/psycopg_tx_check.py \
        --bin ~/bench/wt-transactions/target/debug/esuyo-server \
        --work-dir ~/bench/psycopg-tx-check --port 28765
"""

import argparse
import os
import shutil
import subprocess
import sys
import time


def wait_pg(port, proc, timeout_s=60.0):
    import psycopg

    deadline = time.time() + timeout_s
    last_exc = None
    while time.time() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("server exited rc={} (see log in work-dir)".format(proc.returncode))
        try:
            c = psycopg.connect(
                "host=127.0.0.1 port={} user=esuyo dbname=esuyo connect_timeout=5".format(port),
                autocommit=True,
            )
            try:
                c.execute("SELECT 1").fetchone()
            finally:
                c.close()
            return
        except Exception as e:  # server not up yet
            last_exc = e
            time.sleep(0.1)
    raise RuntimeError("server never came up on {}: {}".format(port, last_exc))


def check(cond, what):
    if not cond:
        raise AssertionError("CHECK FAILED: {}".format(what))
    print("ok: {}".format(what))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--work-dir", required=True)
    ap.add_argument("--port", type=int, default=28765)
    ap.add_argument("--keep", action="store_true", help="keep server data dir")
    args = ap.parse_args()

    import psycopg

    if os.path.isdir(args.work_dir):
        shutil.rmtree(args.work_dir)
    os.makedirs(args.work_dir)
    log_path = os.path.join(args.work_dir, "server.log")
    log = open(log_path, "wb")
    proc = subprocess.Popen(
        [args.bin, "--data-dir", os.path.join(args.work_dir, "data"),
         "--listen", "127.0.0.1:{}".format(args.port),
         "--auth", "trust", "--user", "esuyo", "--wal-sync", "batch"],
        stdout=log, stderr=log, env=os.environ.copy(),
    )
    dsn = "host=127.0.0.1 port={} user=esuyo dbname=esuyo connect_timeout=5".format(args.port)
    try:
        wait_pg(args.port, proc)

        observer = psycopg.connect(dsn, autocommit=True)

        # ---- commit variant: the whole ordinary script in one block ----
        notices = []
        conn = psycopg.connect(dsn, autocommit=False)  # autocommit OFF
        conn.add_notice_handler(lambda diag: notices.append(diag.message_primary))
        cur = conn.cursor()
        cur.execute("CREATE TABLE t1 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        cur.execute("CREATE TABLE t2 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        cur.execute("INSERT INTO t1 VALUES (%s, %s, %s, %s)",
                    ("2026-12-11 10:00:00", "AAA", 1.5, 10))
        cur.execute("INSERT INTO t2 VALUES (%s, %s, %s, %s)",
                    ("2026-12-11 10:00:00", "BBB", 2.5, 20))
        # Select them back inside the block: read-your-own-writes.
        cur.execute("SELECT sym, px FROM t1")
        row = cur.fetchone()
        check(row == ("AAA", 1.5), "own select t1 inside block: {!r}".format(row))
        cur.execute("SELECT COUNT(*) FROM t2")
        check(cur.fetchone()[0] == 1, "own count t2 inside block")
        # Invisible to the observer until commit.
        check(observer.execute("SELECT COUNT(*) FROM t1").fetchone()[0] == 0,
              "observer sees nothing before commit")
        # Delete and update inside the block are transactional: visible
        # to this session immediately, invisible to the observer until
        # COMMIT, and no legacy "not covered" warning is emitted.
        cur.execute("DELETE FROM t2 WHERE sym = 'BBB'")
        cur.execute("UPDATE t1 SET px = 7.5 WHERE sym = 'AAA'")
        check(not any(("UPDATE" in n or "DELETE" in n) and "not covered" in n
                      for n in notices),
              "no non-transactional DML warning: {!r}".format(notices))
        cur.execute("SELECT px FROM t1 WHERE sym = 'AAA'")
        check(cur.fetchone() == (7.5,), "own UPDATE read-your-own-writes")
        cur.execute("SELECT COUNT(*) FROM t2")
        check(cur.fetchone()[0] == 0, "own DELETE read-your-own-writes")
        check(observer.execute("SELECT px FROM t1 WHERE sym = 'AAA'").fetchone() is None,
              "observer t1 still invisible after in-block UPDATE")
        check(observer.execute("SELECT COUNT(*) FROM t2").fetchone()[0] == 0,
              "observer t2 still invisible after in-block DELETE")
        conn.commit()
        check(observer.execute("SELECT px FROM t1 WHERE sym = 'AAA'").fetchone() == (7.5,),
              "observer sees updated t1 after commit")
        cur.execute("SELECT sym, px FROM t1")
        check(cur.fetchone() == ("AAA", 7.5), "t1 after commit (own conn)")
        check(observer.execute("SELECT COUNT(*) FROM t1").fetchone()[0] == 1,
              "observer t1 after commit")
        check(observer.execute("SELECT COUNT(*) FROM t2").fetchone()[0] == 0,
              "observer t2 after commit (row deleted in block)")

        # ---- rollback variant ----
        cur.execute("INSERT INTO t1 VALUES ('2026-12-12 10:00:00', 'CCC', 3.5, 30)")
        cur.execute("INSERT INTO t2 VALUES ('2026-12-12 10:00:00', 'DDD', 4.5, 40)")
        conn.rollback()
        check(observer.execute("SELECT COUNT(*) FROM t1").fetchone()[0] == 1,
              "rollback variant t1")
        check(observer.execute("SELECT COUNT(*) FROM t2").fetchone()[0] == 0,
              "rollback variant t2")

        # ---- error variant: failed block, COMMIT discards all ----
        cur.execute("INSERT INTO t1 VALUES ('2026-12-13 10:00:00', 'EEE', 5.5, 50)")
        try:
            cur.execute("INSERT INTO t1 VALUES ('2026-12-13 10:00:01', 'FFF', 'not-a-double', 60)")
            raise AssertionError("bad insert unexpectedly succeeded")
        except psycopg.Error:
            pass
        # Committing a failed transaction must discard the staged
        # EEE row (server answers ROLLBACK), never publish a prefix.
        try:
            conn.commit()
        except psycopg.Error:
            conn.rollback()
        check(observer.execute("SELECT COUNT(*) FROM t1").fetchone()[0] == 1,
              "failed-COMMIT variant discarded staged rows")
        conn.close()
        observer.close()
        print("PASS: psycopg autocommit-off script (commit/rollback/error)")
        return 0
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=15)
        log.close()
        if not args.keep:
            shutil.rmtree(args.work_dir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
