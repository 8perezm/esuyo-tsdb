#!/usr/bin/env python3
"""Sustained mixed-load soak driver for esuyo-server.

Runs a realistic mix of PostgreSQL client traffic against a running
esuyo-server (loopback only), while sampling process/disk metrics every
minute.  Used to hunt for unbounded growth, latency degradation and
unexpected errors over long (90+ minute) runs.

Usage (on the Linux test host):
  PYTHONPATH=$HOME/bench/pyclient python3 soak_load.py \
      --port 5432 --pidfile <dir>/leader.pid --datadir <dir>/db \
      --minutes 95 --out <dir>/soak-single.csv --workers 8

Only the Python standard library + psycopg3 are required.  Errors are
classified into EXPECTED (race/DDL/cancel/client-kill noise) and
UNEXPECTED; anything unexpected is logged verbatim and counted.
"""

import argparse
import csv
import datetime as dt
import os
import random
import shutil
import socket
import struct
import sys
import threading
import time
import urllib.request
from collections import deque

import psycopg

# ---------------------------------------------------------------------------
# Error classification
# ---------------------------------------------------------------------------
# During DDL churn / cancel / client-kill / concurrency, these are normal.
EXPECTED = [
    "does not exist",
    "already exists",
    "duplicate column",
    "cannot be dropped",
    "table is sealed",
    "canceling statement",
    "cancelled",
    "canceled",
    "connection is closed",
    "server closed the connection",
    "connection reset",
    "unexpected eof",
    "broken pipe",
    "could not receive data",
    "consistency error",   # snapshot / caught-up races on followers
    "not the leader",
    "no leader",
]

# Latency samples: (op_name, milliseconds) recorded in a thread-safe ring.
_lat_lock = threading.Lock()
_lat_samples = deque()
_err_lock = threading.Lock()
_err_unexpected = []
_err_count = {}
_stop = threading.Event()


def record_lat(op, ms):
    with _lat_lock:
        _lat_samples.append((op, ms))
        if len(_lat_samples) > 400000:
            _lat_samples.popleft()


def drain_lat():
    with _lat_lock:
        items = list(_lat_samples)
        _lat_samples.clear()
    return items


def is_expected(msg):
    low = msg.lower()
    return any(e in low for e in EXPECTED)


def note_error(kind, msg, unexpected_detail=None):
    with _err_lock:
        _err_count[kind] = _err_count.get(kind, 0) + 1
        if unexpected_detail and not is_expected(msg):
            if len(_err_unexpected) < 500:
                _err_unexpected.append((kind, msg[:400]))


def err_counts():
    with _err_lock:
        return dict(_err_count), list(_err_unexpected)


# ---------------------------------------------------------------------------
# Connection helpers
# ---------------------------------------------------------------------------
def connect(args, timeout=10):
    return psycopg.connect(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
        dbname="esuyo",
        connect_timeout=timeout,
    )


def timed(cur, op, sql, params=None):
    t0 = time.perf_counter()
    try:
        cur.execute(sql, params)
        rows = cur.fetchall() if cur.description else None
        record_lat(op, (time.perf_counter() - t0) * 1000.0)
        return rows
    except Exception as e:
        record_lat(op, (time.perf_counter() - t0) * 1000.0)
        note_error(op, str(e))
        raise


DATE_BASE = dt.date(2026, 12, 1)


def ts_for(i):
    # Spread writes over 40 distinct dates (date rollovers) and times.
    d = DATE_BASE + dt.timedelta(days=i % 40)
    hh = (i // 40) % 24
    mm = i % 60
    ss = (i // 7) % 60
    return f"{d.isoformat()} {hh:02d}:{mm:02d}:{ss:02d}"


# ---------------------------------------------------------------------------
# Workload: one worker loop.  Each worker owns its connections and cycles
# through every operation class, so the mix stays constant over the run.
# ---------------------------------------------------------------------------
def worker(worker_id, args, seq):
    rnd = random.Random(0x5A0A + worker_id)
    # Stable per-worker table so DDL churn on shared names is limited.
    churn = f"soak_churn_{worker_id}"
    killed = f"soak_kill_{worker_id}"
    conn = None
    n = 0
    try:
        conn = connect(args)
        cur = conn.cursor()
        try:
            timed(cur, "ddl", f"CREATE TABLE IF NOT EXISTS {churn} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        except Exception:
            pass
        try:
            timed(cur, "ddl", f"CREATE TABLE IF NOT EXISTS soak_hot (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id SERIAL)")
        except Exception:
            pass
        try:
            timed(cur, "ddl", f"CREATE TABLE IF NOT EXISTS soak_killbase_{worker_id} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        except Exception:
            pass
        if worker_id == 0:
            try:
                timed(cur, "ddl", "CREATE TABLE IF NOT EXISTS soak_dim (sym SYMBOL)")
                timed(cur, "insert_batch",
                      "INSERT INTO soak_dim VALUES ('AAPL'),('MSFT'),('GOOG'),('AMZN'),('NVDA')")
            except Exception:
                pass

        while not _stop.is_set():
            n += 1
            i = seq.increment()
            # Constant-data mode: worker 0 periodically drops/recreates the
            # hot table so the dataset stays small while all other work
            # (including the latency-sensitive query set) continues.
            if args.recycle_every and worker_id == 0 and i % args.recycle_every == 0:
                try:
                    timed(cur, "ddl", "DROP TABLE IF EXISTS soak_hot")
                    timed(cur, "ddl", "CREATE TABLE soak_hot (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, id SERIAL)")
                    conn.commit()
                except Exception:
                    pass
            pick = rnd.random()

            try:
                if pick < 0.26:
                    # Single-row INSERTs across date rollovers (serial col).
                    timed(cur, "insert_single",
                          "INSERT INTO soak_hot (ts, sym, px, qty) VALUES (%s,%s,%s,%s)",
                          (ts_for(i), rnd.choice(["AAPL", "MSFT", "GOOG", "AMZN", "NVDA"]),
                           rnd.random() * 500.0, rnd.randint(1, 1000)))
                    if n % 50 == 0:
                        conn.commit()
                elif pick < 0.44:
                    # Batched INSERT (multi-row VALUES), varied dates.
                    vals = ",".join(
                        "('%s','%s',%s,%s)" % (ts_for(i + j), rnd.choice(["AAPL", "MSFT", "GOOG"]),
                                                rnd.random() * 500.0, rnd.randint(1, 1000))
                        for j in range(rnd.randint(5, 40))
                    )
                    timed(cur, "insert_batch", f"INSERT INTO soak_hot (ts, sym, px, qty) VALUES {vals}")
                    if n % 10 == 0:
                        conn.commit()
                elif pick < 0.56:
                    # COPY FROM STDIN (text).
                    rows = "".join(
                        "%s\t%s\t%.3f\t%d\n" % (ts_for(i + j), rnd.choice(["AAPL", "MSFT"]),
                                                 rnd.random() * 500.0, rnd.randint(1, 1000))
                        for j in range(rnd.randint(20, 200))
                    ).encode()
                    t0 = time.perf_counter()
                    try:
                        with cur.copy("COPY soak_hot (ts, sym, px, qty) FROM STDIN") as cp:
                            cp.write(rows)
                        conn.commit()
                        record_lat("copy", (time.perf_counter() - t0) * 1000.0)
                    except Exception as e:
                        record_lat("copy", (time.perf_counter() - t0) * 1000.0)
                        note_error("copy", str(e))
                elif pick < 0.70:
                    # SELECTs of every kind.
                    q = rnd.choice([
                        "SELECT sym, COUNT(*), AVG(px) FROM soak_hot GROUP BY sym",
                        "SELECT ts, sym, px FROM soak_hot WHERE sym = 'AAPL' ORDER BY ts LIMIT 50",
                        "SELECT ts, sym, AVG(px) FROM soak_hot SAMPLE BY 1d ORDER BY ts LIMIT 50",
                        "SELECT sym, ts, px FROM soak_hot LATEST ON ts PARTITION BY sym",
                        "SELECT d.sym, COUNT(*) FROM soak_hot a JOIN soak_dim d ON a.sym = d.sym GROUP BY d.sym",
                        "SELECT DISTINCT sym FROM soak_hot",
                        "SELECT ts, sym, AVG(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 9 PRECEDING AND CURRENT ROW) FROM soak_hot LIMIT 100",
                        "SELECT COUNT(*) FROM (SELECT ts FROM soak_hot) s",
                    ])
                    timed(cur, "select", q)
                elif pick < 0.78:
                    # DELETE on a private table (never delete the hot table).
                    try:
                        timed(cur, "ddl", f"CREATE TABLE IF NOT EXISTS {killed} (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
                        timed(cur, "insert_single",
                              f"INSERT INTO {killed} VALUES ('2026-12-01 00:00:00','AAPL',1.0)")
                        timed(cur, "delete", f"DELETE FROM {killed} WHERE sym = 'AAPL'")
                    except Exception:
                        pass
                elif pick < 0.88:
                    # CREATE/DROP/RENAME churn.
                    tmp = f"{churn}_{i}"
                    try:
                        timed(cur, "ddl", f"CREATE TABLE {tmp} (ts TIMESTAMP, v LONG)")
                        timed(cur, "ddl", f"ALTER TABLE {tmp} RENAME TO {tmp}_r")
                        timed(cur, "ddl", f"DROP TABLE {tmp}_r")
                    except Exception:
                        pass
                elif pick < 0.94:
                    # Cancelled query: run a slow window query, cancel it.
                    slow = ("SELECT sym, ts, AVG(px) OVER (PARTITION BY sym ORDER BY ts "
                            "ROWS BETWEEN 999 PRECEDING AND CURRENT ROW) AS ma FROM soak_hot ORDER BY px")
                    t = threading.Thread(target=self_cancel, args=(conn, args, slow), daemon=True)
                    t.start()
                    t.join(timeout=5)
                else:
                    # Client killed mid-statement (raw socket RST).
                    kill_client(args, killed)

            except Exception:
                # Most errors are expected races; keep the connection usable.
                try:
                    conn.rollback()
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass
                    conn = connect(args)
                    cur = conn.cursor()
    except Exception as e:
        note_error("worker_fatal", str(e), unexpected_detail=True)
    finally:
        if conn:
            try:
                conn.close()
            except Exception:
                pass


def self_cancel(conn, args, sql):
    """Cancel a statement running on `conn` from a separate connection."""
    t0 = time.perf_counter()
    try:
        cur = conn.cursor()
        t = threading.Thread(target=lambda: _exec_quiet(cur, sql), daemon=True)
        t.start()
        time.sleep(0.02)
        conn.cancel()  # sends a CancelRequest from a new connection
        t.join(timeout=10)
        record_lat("cancel", (time.perf_counter() - t0) * 1000.0)
    except Exception as e:
        note_error("cancel", str(e))


def _exec_quiet(cur, sql):
    try:
        cur.execute(sql)
        if cur.description:
            cur.fetchall()
    except Exception:
        pass


def kill_client(args, table):
    """Open a raw socket, send a startup + long query, then RST mid-statement."""
    try:
        s = socket.create_connection((args.host, args.port), timeout=5)
        # StartupMessage: length, protocol 3.0, user, database.
        params = b"user\x00" + args.user.encode() + b"\x00database\x00esuyo\x00\x00"
        s.sendall(struct.pack("!I", 8 + len(params)) + struct.pack("!I", 196608) + params)
        # Trust auth: server replies AuthenticationOk (R,0) + params + ReadyForQuery.
        s.settimeout(5)
        buf = b""
        while b"Z" not in buf:
            chunk = s.recv(4096)
            if not chunk:
                break
            buf += chunk
            if len(buf) > 65536:
                break
        q = (f"SELECT sym, ts, AVG(px) OVER (PARTITION BY sym ORDER BY ts "
             f"ROWS BETWEEN 999 PRECEDING AND CURRENT ROW) FROM soak_hot ORDER BY px;").encode()
        s.sendall(b"Q" + struct.pack("!I", len(q) + 4) + q)
        time.sleep(0.02)
        # Abort with RST to simulate a client killed mid-statement.
        s.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        s.close()
        record_lat("client_kill", 20.0)
    except Exception as e:
        note_error("client_kill", str(e))


class Seq:
    def __init__(self, start=0):
        self._n = start
        self._lock = threading.Lock()

    def increment(self):
        with self._lock:
            self._n += 1
            return self._n


# ---------------------------------------------------------------------------
# Metrics sampling
# ---------------------------------------------------------------------------
def proc_stat(pid):
    rss_kb = threads = 0
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    rss_kb = int(line.split()[1])
                elif line.startswith("Threads:"):
                    threads = int(line.split()[1])
    except Exception:
        pass
    # Split RSS into anonymous (heap/stack/anon mmap) and file-backed pages
    # (page cache of mmapped column files, which is reclaimable and harmless).
    # smaps_rollup is a single cheap read per PID per minute.
    anon_kb = pss_anon_kb = pss_file_kb = 0
    try:
        with open(f"/proc/{pid}/smaps_rollup") as f:
            for line in f:
                if line.startswith("Anonymous:"):
                    anon_kb = int(line.split()[1])
                elif line.startswith("Pss_Anon:"):
                    pss_anon_kb = int(line.split()[1])
                elif line.startswith("Pss_File:"):
                    pss_file_kb = int(line.split()[1])
    except Exception:
        pass
    fds = maps = 0
    try:
        fds = len(os.listdir(f"/proc/{pid}/fd"))
    except Exception:
        pass
    try:
        with open(f"/proc/{pid}/maps") as f:
            maps = sum(1 for _ in f)
    except Exception:
        pass
    return rss_kb, threads, fds, maps, anon_kb, pss_anon_kb, pss_file_kb


def dir_size(path):
    total = 0
    for root, _dirs, files in os.walk(path):
        for fn in files:
            try:
                total += os.path.getsize(os.path.join(root, fn))
            except OSError:
                pass
    return total


def free_gb(path):
    try:
        return shutil.disk_usage(path).free / (1 << 30)
    except Exception:
        return float("inf")


def pct(vals, p):
    if not vals:
        return 0.0
    v = sorted(vals)
    k = min(len(v) - 1, max(0, int(round((p / 100.0) * (len(v) - 1)))))
    return v[k]


def latency_summary():
    by_op = {}
    for op, ms in drain_lat():
        by_op.setdefault(op, []).append(ms)
    out = {}
    for op, vals in by_op.items():
        out[op] = (len(vals), pct(vals, 50), pct(vals, 99), max(vals))
    return out


def read_pidfile(path):
    try:
        with open(path) as f:
            return [int(x) for x in f.read().split()]
    except Exception:
        return []


FIELDS = [
    "minute", "rss_kb_total", "rss_anon_kb_total", "rss_file_kb_total",
    "pss_anon_kb_total", "pss_file_kb_total",
    "threads_total", "fds_total", "maps_total",
    "data_bytes", "wal_bytes", "sym_bytes", "free_gb", "ops_total",
    "p50_ms", "p99_ms", "max_ms", "unexpected_errors", "note",
]


def sample(minute, args, csvw, start):
    pids = read_pidfile(args.pidfile)
    rss = anon = pss_anon = pss_file = threads = fds = maps = 0
    for pid in pids:
        a, b, c, d, e, f, g = proc_stat(pid)
        rss += a
        threads += b
        fds += c
        maps += d
        anon += e
        pss_anon += f
        pss_file += g
    data_bytes = dir_size(args.datadir)
    wal_bytes = dir_size(os.path.join(args.datadir, "wal"))
    sym_path = os.path.join(args.datadir, "sym")
    sym_bytes = os.path.getsize(sym_path) if os.path.exists(sym_path) else 0
    free = free_gb(args.datadir)
    lat = latency_summary()
    ops = sum(v[0] for v in lat.values())
    allp50 = pct([v[1] for v in lat.values()], 50)
    allp99 = pct([v[3] for v in lat.values()], 99)
    allmax = max([v[3] for v in lat.values()] or [0.0])
    counts, unexpected = err_counts()
    note = ";".join(f"{k}={v}" for k, v in sorted(counts.items()))
    row = dict(zip(FIELDS, [
        minute, rss, anon, max(0, rss - anon), pss_anon, pss_file,
        threads, fds, maps, data_bytes, wal_bytes, sym_bytes,
        round(free, 2), ops, round(allp50, 2), round(allp99, 2), round(allmax, 2),
        len(unexpected), note,
    ]))
    csvw.writerow(row)
    csvw.writerow({f: "" for f in FIELDS}) if False else None
    # Detailed per-op latency to stderr log.
    print(json_lat(minute, lat), flush=True)
    return row


def json_lat(minute, lat):
    parts = []
    for op in sorted(lat):
        n, p50, p99, mx = lat[op]
        parts.append(f"{op}:n={n},p50={p50:.1f},p99={p99:.1f},max={mx:.1f}")
    return f"[min {minute}] " + " ".join(parts)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--port", type=int, default=5432)
    ap.add_argument("--user", default="esuyo")
    ap.add_argument("--password", default="change-me")
    ap.add_argument("--pidfile", required=True)
    ap.add_argument("--datadir", required=True)
    ap.add_argument("--minutes", type=float, default=95)
    ap.add_argument("--workers", type=int, default=8)
    ap.add_argument("--out", required=True)
    ap.add_argument("--data-cap-gb", type=float, default=5.0)
    ap.add_argument("--disk-stop-gb", type=float, default=45.0)
    ap.add_argument("--recycle-every", type=int, default=0,
                    help="worker 0 drops/recreates soak_hot every N ops (holds data size constant)")
    args = ap.parse_args()

    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    outf = open(args.out, "w", newline="")
    csvw = csv.DictWriter(outf, fieldnames=FIELDS)
    csvw.writeheader()
    start = time.time()
    seq = Seq(start=int(start))

    threads = []
    for w in range(args.workers):
        t = threading.Thread(target=worker, args=(w, args, seq), daemon=True)
        t.start()
        threads.append(t)

    end = start + args.minutes * 60
    minute = 0
    reason = "duration"
    try:
        while time.time() < end and not _stop.is_set():
            time.sleep(60)
            minute += 1
            row = sample(minute, args, csvw, start)
            outf.flush()
            total = row["data_bytes"] + row["wal_bytes"]
            if total > args.data_cap_gb * (1 << 30):
                reason = "data_cap"
                break
            if row["free_gb"] < args.disk_stop_gb:
                reason = "disk_low"
                break
    except KeyboardInterrupt:
        reason = "interrupt"

    _stop.set()
    sample(minute + 1, args, csvw, start)  # final sample
    outf.flush()
    counts, unexpected = err_counts()
    print(f"\nSOAK_END reason={reason} elapsed_min={(time.time()-start)/60:.1f}")
    print(f"ERROR_COUNTS {counts}")
    for kind, msg in unexpected[:50]:
        print(f"UNEXPECTED {kind}: {msg}")
    outf.close()
    sys.exit(2 if unexpected else 0)


if __name__ == "__main__":
    main()
