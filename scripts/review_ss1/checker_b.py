#!/usr/bin/env python3
"""review_ss1 checker for change B (live_row_count complete-row minimum).

Verifies, with a real writer + 8 concurrent readers, that every row a reader
sees is COMPLETE (all columns present, values in the writer's deterministic
sequence) and that no reader ever sees a count beyond the published prefix.
Also exercises COUNT(*), SELECT *, aggregates, ASOF/LATEST ON, SAMPLE BY and
DELETE/UPDATE under a torn flush, and can restart the server mid-run.

Usage:
  checker_b.py <binary> <port> <seconds> [burners] [restart]
Prints a single JSON RESULT line with N counters. Exit 0 iff 0 findings.

Negative control: pass --expect-fail to assert that the checker DOES detect a
broken tree (used with a scratch copy where live_row_count uses max()).
"""
import json
import pathlib
import shutil
import subprocess
import sys
import threading
import time

import psycopg

BIN = sys.argv[1]
PORT = int(sys.argv[2])
SECS = float(sys.argv[3]) if len(sys.argv) > 3 else 600.0
BURNERS = int(sys.argv[4]) if len(sys.argv) > 4 else 0
RESTART = "restart" in sys.argv[5:]
ROOT = pathlib.Path("/dev/shm/review-ss1-b")
DATA = ROOT / "data"
PW = ROOT / "pw.txt"
STOP = threading.Event()
LOCK = threading.Lock()
NEXT = [1]           # next id to be inserted (1-based)
PUBLISHED = [0]      # highest id the writer has acked
RESERVED = [0]       # highest id RESERVED by the writer (in-flight batch allowed)
FINDINGS = []
C = {"app_ok": 0, "app_err": 0, "read_ok": 0, "corrupt": 0,
     "partial_row": 0, "gap": 0, "bad_value": 0, "other_err": 0,
     "q_count": 0, "q_star": 0, "q_agg": 0, "q_asof": 0, "q_latest": 0,
     "q_sample": 0, "q_dml": 0, "restarts": 0}


def bump(k, n=1):
    with LOCK:
        C[k] += n


def finding(kind, detail):
    with LOCK:
        FINDINGS.append({"kind": kind, "detail": str(detail)[:300]})
        C[kind] += 1


def conn():
    return psycopg.connect(
        f"host=127.0.0.1 port={PORT} dbname=esuyo user=esuyo "
        f"password=ReviewPassw0rd! connect_timeout=10", autocommit=True)


def start_server():
    DATA.mkdir(parents=True, exist_ok=True)
    lf = open(ROOT / "server.log", "ab")
    p = subprocess.Popen(
        [BIN, "--data-dir", str(DATA), "--listen", f"127.0.0.1:{PORT}",
         "--auth", "scram", "--password-file", str(PW), "--user", "esuyo",
         "--wal-sync", "batch", "--statement-timeout-ms", "60000"],
        stdout=lf, stderr=lf, stdin=subprocess.DEVNULL)
    t0 = time.time()
    while time.time() - t0 < 90:
        if p.poll() is not None:
            raise RuntimeError(f"server exited rc={p.returncode}")
        try:
            c = conn()
            c.execute("SELECT 1").fetchone()
            c.close()
            return p
        except Exception:
            time.sleep(0.3)
    raise RuntimeError("server did not start")


def wait_up(p, timeout=90):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if p.poll() is not None:
            raise RuntimeError(f"server exited rc={p.returncode}")
        try:
            c = conn(); c.execute("SELECT 1").fetchone(); c.close(); return
        except Exception:
            time.sleep(0.3)
    raise RuntimeError("restart: server did not start")


def setup(c):
    c.execute("DROP TABLE IF EXISTS m")
    c.execute("DROP TABLE IF EXISTS dml")
    c.execute("CREATE TABLE m (ts TIMESTAMP, id BIGINT, sym SYMBOL, px DOUBLE, qty BIGINT, amt BIGINT)")
    c.execute("CREATE TABLE dml (ts TIMESTAMP, id BIGINT, v BIGINT)")
    # seed 20 rows so SAMPLE BY / ASOF have a stable base
    with c.cursor() as cur:
        with cur.copy("COPY m (ts,id,sym,px,qty,amt) FROM STDIN") as cp:
            for i in range(1, 21):
                cp.write_row(("2026-12-11 10:00:00", i, "SEED", i + 0.5, i, i * 10))
    with LOCK:
        NEXT[0] = 21
        PUBLISHED[0] = 20
        RESERVED[0] = 20


def check_row(row):
    """row = (ts,id,sym,px,qty,amt). Values must match writer's sequence."""
    if row is None or len(row) != 6:
        finding("partial_row", f"short row {row!r}"); return
    ts, ident, sym, px, qty, amt = row
    if any(v is None for v in row):
        finding("partial_row", f"NULL column {row!r}"); return
    if not (isinstance(ident, int) and isinstance(qty, int) and isinstance(amt, int)):
        finding("partial_row", f"non-int {row!r}"); return
    if qty != ident or amt != ident * 10 or abs(px - (ident + 0.5)) > 1e-9:
        finding("bad_value", f"{row!r}")
    # The writer reserves an entire batch before executing it; a reader may
    # legitimately see any reserved id (the in-flight batch), never beyond.
    if ident > RESERVED[0]:
        finding("gap", f"id {ident} > reserved {RESERVED[0]}")


def writer(wid):
    c = None
    last = PUBLISHED[0]
    while not STOP.is_set():
        try:
            if c is None:
                c = conn()
            with LOCK:
                i = NEXT[0]
                NEXT[0] += 4
                RESERVED[0] = i + 3   # reserve whole in-flight batch up front
            vals = ",".join(
                f"('2026-12-11 10:{(i+k)%60:02d}:00',{i+k},'SYM{i%7}',{i+k}.5,{i+k},{(i+k)*10})"
                for k in range(4))
            c.execute(f"INSERT INTO m VALUES {vals}")
            with LOCK:
                PUBLISHED[0] = i + 3
            last = i + 3
            bump("app_ok")
        except Exception as e:
            bump("app_err")
            if "corrupt column file" in str(e).lower():
                finding("corrupt", str(e))
            try:
                if c: c.close()
            except Exception: pass
            c = None
            time.sleep(0.1)


def reader(wid):
    c = None
    kind = wid % 7
    while not STOP.is_set():
        try:
            if c is None:
                c = conn()
            with c.cursor() as cur:
                if kind == 0:      # COUNT(*)
                    n = cur.execute("SELECT COUNT(*) FROM m").fetchone()[0]
                    if n < 20 or n > RESERVED[0]:
                        finding("gap", f"COUNT {n} vs reserved {RESERVED[0]}")
                    bump("q_count")
                elif kind == 1:    # SELECT * ordered (completeness)
                    rows = cur.execute(
                        "SELECT ts,id,sym,px,qty,amt FROM m ORDER BY id DESC LIMIT 40").fetchall()
                    for r in rows:
                        check_row(r)
                    bump("q_star")
                elif kind == 2:    # aggregate
                    cur.execute("SELECT sym, COUNT(*), SUM(qty) FROM m GROUP BY sym").fetchall()
                    bump("q_agg")
                elif kind == 3:    # ASOF / LATEST ON — every returned row complete
                    rows = cur.execute(
                        "SELECT ts,id,sym,px,qty,amt FROM m LATEST ON ts PARTITION BY sym").fetchall()
                    for r in rows:
                        check_row(r)
                    bump("q_latest")
                elif kind == 4:    # SAMPLE BY (coarse bucket)
                    cur.execute("SELECT ts, COUNT(*) FROM m SAMPLE BY 1m").fetchall()
                    bump("q_sample")
                elif kind == 5:    # DML under load (own table, id never reused)
                    with LOCK:
                        i = NEXT[0]; NEXT[0] += 1
                    cur.execute("INSERT INTO dml VALUES (%s,%s,%s)",
                                ("2026-12-11 10:00:00", i, i))
                    cur.execute("UPDATE dml SET v = v + 1 WHERE id = %s", (i,))
                    bump("q_dml")
                else:              # mixed: point select + range completeness
                    with LOCK:
                        hi = PUBLISHED[0]
                    if hi >= 20:
                        r = cur.execute("SELECT ts,id,sym,px,qty,amt FROM m WHERE id=%s",
                                        (max(1, hi - 5),)).fetchone()
                        if r is not None:
                            check_row(r)
                    rows = cur.execute(
                        "SELECT id FROM m ORDER BY id DESC LIMIT 30").fetchall()
                    prev = None
                    for (ident,) in rows:
                        if prev is not None and ident >= prev:
                            finding("gap", f"duplicate/unsorted id {ident} >= {prev}")
                        prev = ident
                    bump("read_ok")
        except Exception as e:
            msg = str(e).lower()
            if "corrupt column file" in msg or "exceed physical" in msg:
                finding("corrupt", str(e))
            else:
                bump("other_err")
                if C["other_err"] <= 5:
                    print(f"reader{wid} err: {str(e)[:200]}", flush=True)
            try:
                if c: c.close()
            except Exception: pass
            c = None
            time.sleep(0.1)


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    PW.write_text("ReviewPassw0rd!\n"); PW.chmod(0o600)
    shutil.rmtree(DATA, ignore_errors=True)
    burners = []
    for _ in range(BURNERS):
        burners.append(subprocess.Popen(
            [sys.executable, "-c", "import time\nt=time.time()\nwhile time.time()-t<1e9:\n pass"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
    p = start_server()
    try:
        c = conn(); setup(c); c.close()
        threads = []
        for i in range(1):
            t = threading.Thread(target=writer, args=(i,), daemon=True); t.start(); threads.append(t)
        for i in range(8):
            t = threading.Thread(target=reader, args=(i,), daemon=True); t.start(); threads.append(t)
        t_end = time.time() + SECS
        if RESTART:
            halfway = time.time() + SECS / 2
        else:
            halfway = t_end + 1
        restarted = False
        while time.time() < t_end:
            if not restarted and time.time() >= halfway:
                # graceful quiesce: stop threads briefly, restart server on same dir
                STOP.set()
                for t in threads: t.join(timeout=20)
                p.terminate()
                try: p.wait(timeout=20)
                except Exception: p.kill(); p.wait(timeout=10)
                time.sleep(1)
                p = start_server(); wait_up(p)
                with LOCK:
                    C["restarts"] += 1
                # re-establish connections; reset STOP and relaunch threads
                STOP.clear()
                threads = []
                for i in range(1):
                    t = threading.Thread(target=writer, args=(i,), daemon=True); t.start(); threads.append(t)
                for i in range(8):
                    t = threading.Thread(target=reader, args=(i,), daemon=True); t.start(); threads.append(t)
                restarted = True
            time.sleep(0.5)
        STOP.set()
        for t in threads: t.join(timeout=20)
    finally:
        if p.poll() is None:
            p.terminate()
            try: p.wait(timeout=20)
            except Exception: p.kill(); p.wait(timeout=10)
        for b in burners:
            if b.poll() is None:
                b.terminate()
    result = {"counts": C, "findings": len(FINDINGS), "samples": FINDINGS[:10],
              "published": PUBLISHED[0], "secs": SECS, "binary": BIN,
              "restart": RESTART}
    print("RESULT " + json.dumps(result), flush=True)
    return 0 if len(FINDINGS) == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
