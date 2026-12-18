#!/usr/bin/env python3
"""Corrupt-column-file stress: concurrent appenders + readers (+ optional
CPU burners) against one server. Counts reader-visible
"corrupt column file" errors, which must be ZERO after the soak2 fix.

Usage: stress_readers.py <port> <seconds> <burners>
Prints counts: appends_ok appends_err reads_ok corrupt_reads other_read_errs.
"""
import subprocess
import sys
import threading
import time

import psycopg

PORT = int(sys.argv[1])
SECS = float(sys.argv[2]) if len(sys.argv) > 2 else 180
BURNERS = int(sys.argv[3]) if len(sys.argv) > 3 else 0
STOP = threading.Event()
COUNTS = {"app_ok": 0, "app_err": 0, "read_ok": 0, "corrupt": 0, "read_err": 0}
LOCK = threading.Lock()
NEXT = [1]


def bump(k):
    with LOCK:
        COUNTS[k] += 1


def conn():
    c = psycopg.connect(f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo "
                        f"password=SoakPassw0rd! connect_timeout=10", autocommit=True)
    with c.cursor() as cur:
        cur.execute("SET statement_timeout = '60s'")
    return c


def appender(wid):
    c = None
    while not STOP.is_set():
        try:
            if c is None:
                c = conn()
            with LOCK:
                i = NEXT[0]
                NEXT[0] += 4
            vals = ",".join(
                f"('2026-12-11 10:{(i+k)%60:02d}:00',{i+k},'AAPL',{i+k}.5,{i+k},{(i+k)*10})"
                for k in range(4))
            c.execute(f"INSERT INTO m VALUES {vals}")
            bump("app_ok")
        except Exception as e:
            bump("app_err")
            print(f"appender{wid} err: {str(e)[:200]}", flush=True)
            try:
                if c: c.close()
            except Exception:
                pass
            c = None
            time.sleep(0.2)


def reader(wid):
    c = None
    while not STOP.is_set():
        try:
            if c is None:
                c = conn()
            with c.cursor() as cur:
                cur.execute("SELECT id, qty, amt FROM m ORDER BY id DESC LIMIT 50")
                cur.fetchall()
            bump("read_ok")
        except Exception as e:
            msg = str(e)
            if "corrupt column file" in msg.lower():
                bump("corrupt")
                print(f"reader{wid} CORRUPT: {msg[:250]}", flush=True)
            else:
                bump("read_err")
                print(f"reader{wid} err: {msg[:200]}", flush=True)
            try:
                if c: c.close()
            except Exception:
                pass
            c = None
            time.sleep(0.2)


def main():
    c = conn()
    c.execute("CREATE TABLE IF NOT EXISTS m (ts TIMESTAMP, id BIGINT, sym SYMBOL, px DOUBLE, qty BIGINT, amt BIGINT)")
    c.close()
    burners = []
    for _ in range(BURNERS):
        burners.append(subprocess.Popen(
            [sys.executable, "-c", "import time\nt=time.time()\nwhile time.time()-t<1e9:\n pass"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
    threads = []
    for i in range(3):
        t = threading.Thread(target=appender, args=(i,), daemon=True); t.start(); threads.append(t)
    for i in range(3):
        t = threading.Thread(target=reader, args=(i,), daemon=True); t.start(); threads.append(t)
    print(f"stress running {SECS}s port={PORT} burners={BURNERS}", flush=True)
    time.sleep(SECS)
    STOP.set()
    for b in burners:
        b.terminate()
    time.sleep(1)
    print(f"STRESS RESULT {COUNTS} next_id={NEXT[0]}", flush=True)
    return 0 if COUNTS["corrupt"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
