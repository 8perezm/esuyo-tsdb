#!/usr/bin/env python3
"""Acceptance runner: correctness vs pandas oracle, scale timings,
feed-handler-under-load and COPY-under-load behaviour.

Phases (server lifecycle managed unless --dsn is given):

  correctness  generate small CSVs (if --csv-dir absent), load via COPY
               (timed), run the whole catalogue, compare vs oracle.
  timing       against an already-loaded data dir: cold (first run after
               restart) and warm timings for aggregate-output queries at
               the loaded scale; row-output queries are streamed-counted
               when --stream-rows is set.
  feed         while 8 reader sessions run heavy queries, a feed handler
               inserts ~20k rows/s (multi-row) plus one single-row session;
               measures read latency percentiles and insert throughput.
  copyconc     COPY a 1M-row file in a thread while readers measure latency.

Results are written as JSON to --out. PYTHONPATH must include psycopg and
the script directory.
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path

import pandas as pd
import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
import catalogue  # noqa: E402
import gen as genmod  # noqa: E402
from oracle import Ctx, compare  # noqa: E402

DDL = [
    "CREATE TABLE symbols (ts TIMESTAMP, sym SYMBOL, sector SYMBOL, base_px DOUBLE)",
    "CREATE TABLE calendar (ts TIMESTAMP, is_open BOOLEAN)",
    "CREATE TABLE corp_actions (ts TIMESTAMP, sym SYMBOL, kind SYMBOL, factor DOUBLE)",
    "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, "
    "venue SYMBOL, side SYMBOL) CLUSTER BY (sym)",
    "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE, ask DOUBLE, "
    "bsz LONG, asz LONG) CLUSTER BY (sym)",
    "CREATE TABLE orders (ts TIMESTAMP, order_id LONG, parent_id LONG, "
    "sym SYMBOL, side SYMBOL, qty LONG, px DOUBLE, venue SYMBOL, status SYMBOL)",
    "CREATE TABLE fills (ts TIMESTAMP, order_id LONG, sym SYMBOL, px DOUBLE, "
    "qty LONG, venue SYMBOL)",
    "CREATE TABLE bars_1s (ts TIMESTAMP, sym SYMBOL, open DOUBLE, high DOUBLE, "
    "low DOUBLE, close DOUBLE, volume LONG, vwap DOUBLE, trades_count LONG) "
    "CLUSTER BY (sym)",
    "CREATE TABLE bars_1m (ts TIMESTAMP, sym SYMBOL, open DOUBLE, high DOUBLE, "
    "low DOUBLE, close DOUBLE, volume LONG, vwap DOUBLE, trades_count LONG) "
    "CLUSTER BY (sym)",
]
TABLES = ["symbols", "calendar", "corp_actions", "trades", "quotes",
          "orders", "fills", "bars_1s", "bars_1m"]


class Server:
    def __init__(self, bin_path, data_dir, port):
        self.bin, self.data_dir, self.port = bin_path, data_dir, port
        self.proc = None
        self.dsn = (f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo "
                    f"password=fa-pw")
        self.log_path = os.path.join(data_dir + ".log")

    def start(self):
        args = [self.bin, "--data-dir", self.data_dir, "--listen",
                f"127.0.0.1:{self.port}", "--auth", "trust",
                "--max-connections", "200"]
        self.log = open(self.log_path, "ab")
        self.proc = subprocess.Popen(args, stdout=self.log,
                                     stderr=self.log)
        deadline = time.time() + 600
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"server exited rc={self.proc.returncode} "
                                   f"(see {self.log_path})")
            try:
                with psycopg.connect(self.dsn, autocommit=True,
                                     connect_timeout=2) as c:
                    c.execute("SELECT 1")
                return
            except Exception:
                time.sleep(0.25)
        raise RuntimeError("server did not come up")

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=10)
        if getattr(self, "log", None):
            self.log.close()

    def restart(self):
        self.stop()
        self.start()

    def rss_mb(self):
        try:
            with open(f"/proc/{self.proc.pid}/status") as f:
                for line in f:
                    if line.startswith("VmRSS:"):
                        return int(line.split()[1]) / 1024.0
        except Exception:
            pass
        return None


def fmt_sql(sql: str, ctx: Ctx) -> str:
    return sql.replace("{S0}", ctx.sym0).replace("{S1}", ctx.sym2)


def create_tables(cur):
    for ddl in DDL:
        cur.execute("DROP TABLE IF EXISTS " +
                    ddl.split("(")[0].replace("CREATE TABLE", "").strip())
    for ddl in DDL:
        cur.execute(ddl)


def load_csvs(conn, csv_dir: str) -> dict:
    timings = {}
    cur = conn.cursor()
    for table in TABLES:
        cols = genmod.TABLE_COLUMNS[table]
        path = os.path.join(csv_dir, f"{table}.csv")
        if not os.path.exists(path):
            timings[table] = {"rows": 0, "secs": 0.0, "skipped": True}
            continue
        size = os.path.getsize(path)
        t0 = time.monotonic()
        with open(path, "rb") as fh:
            with cur.copy(
                    f"COPY {table} ({', '.join(cols)}) FROM STDIN WITH "
                    f"(FORMAT csv, HEADER true, DELIMITER ',', NULL '')") as cp:
                while True:
                    chunk = fh.read(8 * 1024 * 1024)
                    if not chunk:
                        break
                    cp.write(chunk)
        secs = time.monotonic() - t0
        n = cur.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        timings[table] = {"rows": int(n), "secs": round(secs, 3),
                          "mb": size / 1e6,
                          "rows_per_sec": int(n / secs) if secs else 0}
        print(f"LOAD {table}: {n} rows in {secs:.2f}s "
              f"({timings[table]['rows_per_sec']} rows/s)")
    return timings


def load_frames(csv_dir: str) -> dict[str, pd.DataFrame]:
    frames = {}
    for table in TABLES:
        path = os.path.join(csv_dir, f"{table}.csv")
        if os.path.exists(path):
            frames[table] = pd.read_csv(path, parse_dates=["ts"])
        else:
            frames[table] = pd.DataFrame(
                columns=genmod.TABLE_COLUMNS[table])
    for name in ("trades", "quotes", "orders", "fills", "bars_1s", "bars_1m"):
        if len(frames.get(name, [])) == 0 and name not in frames:
            frames[name] = pd.DataFrame(columns=genmod.TABLE_COLUMNS[name])
    meta_p = os.path.join(csv_dir, "meta.json")
    meta = json.load(open(meta_p)) if os.path.exists(meta_p) else {}
    return frames, meta


def run_query(cur, sql):
    t0 = time.monotonic()
    cur.execute(sql)
    rows = cur.fetchall()
    return rows, time.monotonic() - t0


def verdict_for(entry, rows_or_none, err, oracle_rows):
    if entry["expect"] == "error":
        if err:
            return "unsupported", str(err)[:400]
        return "unexpectedly_supported", ""
    if err:
        v = "unsupported" if entry["expect"] == "probe" else "wrong"
        return v, f"{type(err).__name__}: {err}"[:400]
    if oracle_rows is None:
        return "probe_unverified", ""
    ok, detail = compare(oracle_rows, rows_or_none)
    if ok:
        return ("probe_pass" if entry["expect"] == "probe" else "pass"), ""
    v = "probe_mismatch" if entry["expect"] == "probe" else "wrong"
    return v, detail[:600]


def phase_correctness(args):
    if not os.path.exists(os.path.join(args.csv_dir, "trades.csv")):
        cfg = genmod.GenConfig(symbols=args.symbols, days=args.days,
                               trades=args.trades, quotes=args.quotes,
                               seed=args.seed,
                               bars_1s=args.trades <= 20_000_000)
        print(f"generating small dataset -> {args.csv_dir}")
        genmod.write_csvs(cfg, args.csv_dir)
    frames, meta = load_frames(args.csv_dir)
    ctx = Ctx(frames, meta)
    server = None
    conn = None
    if args.dsn:
        conn = psycopg.connect(args.dsn, autocommit=True)
    else:
        server = Server(args.server_bin, args.data_dir, args.port)
        server.start()
        conn = psycopg.connect(server.dsn, autocommit=True)
    results = {"phase": "correctness", "load": {}, "entries": []}
    try:
        cur = conn.cursor()
        if args.recreate:
            create_tables(cur)
        t0 = time.monotonic()
        results["load"] = load_csvs(conn, args.csv_dir)
        results["load_total_secs"] = round(time.monotonic() - t0, 2)
        rss0 = server.rss_mb() if server else None
        print(f"RSS after load: {rss0} MB")
        for entry in catalogue.ENTRIES:
            sql = fmt_sql(entry["sql"], ctx)
            err, rows = None, None
            try:
                rows, secs = run_query(cur, sql)
            except Exception as e:  # noqa: BLE001 - catalogue probes errors
                err, secs = e, 0.0
                rows = None
            oracle_rows = None
            oracle_err = ""
            if entry["expect"] != "error" and entry["oracle"] is not None \
                    and err is None:
                try:
                    oracle_rows = entry["oracle"](ctx)
                except Exception as e:  # noqa: BLE001
                    oracle_err = f"oracle failed: {type(e).__name__}: {e}"
            if oracle_err:
                verdict, detail = "oracle_error", oracle_err
            else:
                verdict, detail = verdict_for(entry, rows, err, oracle_rows)
            rec = {"id": entry["id"], "cat": entry["cat"],
                   "desc": entry["desc"], "expect": entry["expect"],
                   "verdict": verdict, "secs": round(secs, 4) if err is None else None,
                   "rows": len(rows) if rows is not None else None,
                   "detail": detail,
                   "sql": sql}
            results["entries"].append(rec)
            print(f"{entry['id']:>18} {verdict:<24} "
                  f"{('%.3fs' % secs) if err is None else 'ERR'} "
                  f"rows={rec['rows']} {detail[:80]}")
        results["rss_after_load_mb"] = rss0
    finally:
        if conn:
            conn.close()
        if server:
            results["rss_before_stop_mb"] = server.rss_mb()
            server.stop()
    write_out(args, results)
    return results


def heavy_ids():
    return ["D01", "D06", "B-1m", "A03", "B-vwap-5m", "C01", "E01", "G05"]


def phase_timing(args):
    frames_meta = {}
    csv_dir = args.csv_dir
    ctx = None
    if csv_dir and os.path.exists(os.path.join(csv_dir, "meta.json")):
        frames, meta = load_frames(csv_dir) if args.oracle_frames else ({}, {})
        if frames:
            ctx = Ctx(frames, meta)
    server = None
    conn = None
    if args.dsn:
        conn = psycopg.connect(args.dsn, autocommit=True)
    else:
        server = Server(args.server_bin, args.data_dir, args.port)
        server.start()
        conn = psycopg.connect(server.dsn, autocommit=True)
    results = {"phase": "timing", "scale": args.scale_label, "entries": []}
    try:
        cur = conn.cursor()
        ids = [e for e in catalogue.ENTRIES
               if (e["big"] or not args.only_big)
               and (not args.only_rows or not e["big"])
               and e["expect"] != "error"]
        if ctx is None:
            dummy = Ctx({"trades": pd.DataFrame({"sym": ["AAPL"]}),
                         "symbols": pd.DataFrame({"sym": ["AAPL"]})})
            ctx = dummy
        by_id = {e["id"]: {"id": e["id"], "cat": e["cat"], "desc": e["desc"],
                           "times": {}, "rows": None, "error": None,
                           "sql": fmt_sql(e["sql"], ctx), "rss_mb": None}
                 for e in ids}
        if args.warm_only:
            passes = ["warm"]
        elif args.cold_only:
            passes = ["cold"]
        elif args.cold_restart:
            passes = ["cold", "warm"]
        else:
            passes = ["warm1", "warm2"]
        if args.shard:
            si, sn = (int(x) for x in args.shard.split("/"))
            ids = ids[si::sn]
        for label in passes:
            if label == "cold" and server:
                # one restart before the cold pass (OS page cache stays
                # warm on Linux -- noted in the report)
                server.restart()
                conn = psycopg.connect(server.dsn, autocommit=True)
                cur = conn.cursor()
            for entry in ids:
                rec = by_id[entry["id"]]
                try:
                    if entry["big"] or not args.stream_rows:
                        rows, secs = run_query(cur, rec["sql"])
                        rec["rows"] = len(rows)
                    elif args.wrap_count:
                        # named cursors are unsupported by the wire server
                        # (see DECLARE CURSOR probe); count server-side
                        rows, secs = run_query(
                            cur,
                            f"SELECT count(*) FROM ({rec['sql']}) fa_sub")
                        rec["rows"] = int(rows[0][0])
                    else:
                        rows, secs = run_query(cur, rec["sql"])
                        rec["rows"] = len(rows)
                    rec["times"][label] = round(secs, 3)
                except Exception as e:  # noqa: BLE001
                    rec["error"] = f"{type(e).__name__}: {e}"[:300]
                    rec["times"][label] = None
                rec["rss_mb"] = server.rss_mb() if server else None
                print(f"{entry['id']:>18} {label} "
                      f"{rec['times'].get(label)}s rows={rec['rows']} "
                      f"rss={rec['rss_mb']} "
                      f"{'ERR ' + rec['error'] if rec['error'] else ''}")
            results["entries"] = [by_id[e["id"]] for e in ids]
            write_out(args, results)  # incremental: survives quiet's 600s cap
    finally:
        if conn:
            conn.close()
        if server:
            server.stop()
    write_out(args, results)
    return results


def feed_rows(symbols, n, start_ts, px0=100.0):
    rows = []
    ts = start_ts
    for i in range(n):
        rows.append((ts, symbols[i % len(symbols)],
                     round(px0 + (i % 97) * 0.01, 2), 1 + (i * 7) % 500,
                     "XNYS", "BUY" if i % 2 else "SELL"))
        ts += pd.Timedelta(microseconds=137)
    return rows, ts


def phase_feed(args):
    server = None
    conn = None
    if args.dsn:
        conn = psycopg.connect(args.dsn, autocommit=True)
    else:
        server = Server(args.server_bin, args.data_dir, args.port)
        server.start()
        conn = psycopg.connect(server.dsn, autocommit=True)
    ctx_dummy = None
    results = {"phase": "feed", "readers": {}, "feed": {}}
    stop = threading.Event()
    latencies: list[float] = []
    errors: list[str] = []
    lock = threading.Lock()

    syms = [r[0] for r in
            conn.cursor().execute("SELECT sym FROM symbols ORDER BY sym").fetchall()]
    heavy = {e["id"]: e for e in catalogue.ENTRIES}
    heavy_sql = []
    dummy_ctx = Ctx({"trades": pd.DataFrame({"sym": [syms[0]]}),
                     "symbols": pd.DataFrame({"sym": syms})})
    for hid in heavy_ids():
        heavy_sql.append(fmt_sql(heavy[hid]["sql"], dummy_ctx))

    def reader(idx):
        c = psycopg.connect(server.dsn if server else args.dsn, autocommit=True)
        cur = c.cursor()
        i = idx
        while not stop.is_set():
            sql = heavy_sql[i % len(heavy_sql)]
            i += 1
            t0 = time.monotonic()
            try:
                cur.execute(sql)
                cur.fetchall()
                with lock:
                    latencies.append(time.monotonic() - t0)
            except Exception as e:  # noqa: BLE001
                with lock:
                    errors.append(f"{type(e).__name__}: {e}"[:200])
                time.sleep(0.5)
        c.close()

    feed_done = {"multi_rows": 0, "single_rows": 0, "multi_secs": 0.0,
                 "errors": []}

    def feeder_multi():
        c = psycopg.connect(server.dsn if server else args.dsn,
                            autocommit=True)
        cur = c.cursor()
        ts = pd.Timestamp("2026-03-30 14:00:00")
        t0 = time.monotonic()
        batch = 1000
        target_delta = batch / args.target_rows_per_sec
        while not stop.is_set():
            rows, ts = feed_rows(syms, batch, ts)
            vals = ",".join(
                cur.mogrify("(%s,%s,%s,%s,%s,%s)", r).decode()
                if hasattr(cur, "mogrify") else
                f"('{r[0]}','{r[1]}',{r[2]},{r[3]},'{r[4]}','{r[5]}')"
                for r in rows)
            try:
                cur.execute(f"INSERT INTO trades VALUES {vals}")
                feed_done["multi_rows"] += batch
            except Exception as e:  # noqa: BLE001
                feed_done["errors"].append(str(e)[:200])
                break
            dt = time.monotonic() - t0
            expected = feed_done["multi_rows"] / args.target_rows_per_sec
            if expected > dt:
                time.sleep(min(0.05, expected - dt))
        feed_done["multi_secs"] = time.monotonic() - t0
        c.close()

    def feeder_single():
        c = psycopg.connect(server.dsn if server else args.dsn,
                            autocommit=True)
        cur = c.cursor()
        ts = pd.Timestamp("2026-03-30 15:00:00")
        t0 = time.monotonic()
        while not stop.is_set():
            rows, ts = feed_rows(syms, 1, ts)
            r = rows[0]
            try:
                cur.execute("INSERT INTO trades (ts,sym,px,qty,venue,side) "
                            "VALUES (%s,%s,%s,%s,%s,%s)", r)
                feed_done["single_rows"] += 1
            except Exception as e:  # noqa: BLE001
                feed_done["errors"].append(str(e)[:200])
                break
            time.sleep(0.001)
        c.close()

    threads = [threading.Thread(target=reader, args=(i,), daemon=True)
               for i in range(args.readers)]
    fm = threading.Thread(target=feeder_multi, daemon=True)
    fs = threading.Thread(target=feeder_single, daemon=True)
    for t in threads:
        t.start()
    fm.start()
    fs.start()
    # baseline read latency (no feed): 4 readers
    time.sleep(args.feed_seconds)
    stop.set()
    time.sleep(1.0)
    try:
        deleted = conn.cursor().execute(
            "DELETE FROM trades WHERE ts >= '2026-03-30'").rowcount
    except Exception as e:  # noqa: BLE001
        deleted = f"delete failed: {e}"
    latencies_sorted = sorted(latencies)
    def pct(p):
        if not latencies_sorted:
            return None
        return round(latencies_sorted[min(len(latencies_sorted) - 1,
                                           int(p * len(latencies_sorted)))], 4)
    results["feed"] = {
        "multi_rows": feed_done["multi_rows"],
        "multi_rows_per_sec": round(
            feed_done["multi_rows"] / max(feed_done["multi_secs"], 1e-9)),
        "single_rows": feed_done["single_rows"],
        "errors": feed_done["errors"][:5],
        "deleted_after": deleted,
    }
    results["readers"] = {
        "n_queries": len(latencies),
        "p50_s": pct(0.50), "p95_s": pct(0.95), "p99_s": pct(0.99),
        "max_s": round(max(latencies), 3) if latencies else None,
        "errors": errors[:5],
        "rss_mb": server.rss_mb() if server else None,
    }
    print(json.dumps(results, indent=1))
    if conn:
        conn.close()
    if server:
        server.stop()
    write_out(args, results)
    return results


def phase_copyconc(args):
    server = None
    conn = None
    if args.dsn:
        conn = psycopg.connect(args.dsn, autocommit=True)
    else:
        server = Server(args.server_bin, args.data_dir, args.port)
        server.start()
        conn = psycopg.connect(server.dsn, autocommit=True)
    cur = conn.cursor()
    cur.execute("DROP TABLE IF EXISTS trades_copy")
    cur.execute("CREATE TABLE trades_copy (ts TIMESTAMP, sym SYMBOL, "
                "px DOUBLE, qty LONG, venue SYMBOL, side SYMBOL) "
                "CLUSTER BY (sym)")
    base_lat: list[float] = []
    heavy = {e["id"]: e for e in catalogue.ENTRIES}
    syms = [r[0] for r in
            cur.execute("SELECT sym FROM symbols ORDER BY sym").fetchall()]
    dummy_ctx = Ctx({"trades": pd.DataFrame({"sym": [syms[0]]}),
                     "symbols": pd.DataFrame({"sym": syms})})
    sqls = [fmt_sql(heavy[h]["sql"], dummy_ctx) for h in heavy_ids()]
    stop = threading.Event()
    during: list[float] = []
    lock = threading.Lock()
    errs: list[str] = []

    def reader(bucket):
        c = psycopg.connect(server.dsn if server else args.dsn, autocommit=True)
        cu = c.cursor()
        i = 0
        while not stop.is_set():
            t0 = time.monotonic()
            try:
                cu.execute(sqls[i % len(sqls)])
                cu.fetchall()
                with lock:
                    bucket.append(time.monotonic() - t0)
            except Exception as e:  # noqa: BLE001
                with lock:
                    errs.append(str(e)[:150])
                time.sleep(0.5)
            i += 1
        c.close()

    # baseline 5s
    th = threading.Thread(target=reader, args=(base_lat,), daemon=True)
    th.start()
    time.sleep(5)
    stop.set()
    th.join(timeout=10)
    # COPY under load
    stop.clear()
    during.clear()
    th = threading.Thread(target=reader, args=(during,), daemon=True)
    th.start()
    t0 = time.monotonic()
    src = args.copy_src
    with open(src, "rb") as fh:
        with cur.copy("COPY trades_copy (ts,sym,px,qty,venue,side) FROM STDIN "
                      "WITH (FORMAT csv, HEADER true, DELIMITER ',', NULL '')") as cp:
            while chunk := fh.read(8 * 1024 * 1024):
                cp.write(chunk)
    copy_secs = time.monotonic() - t0
    stop.set()
    th.join(timeout=10)
    n = cur.execute("SELECT count(*) FROM trades_copy").fetchone()[0]
    cur.execute("DROP TABLE trades_copy")

    def stats(v):
        if not v:
            return {}
        s = sorted(v)
        return {"n": len(s), "p50": round(s[len(s) // 2], 4),
                "p95": round(s[int(0.95 * len(s)) - 1], 4)}
    results = {"phase": "copyconc", "copy_rows": int(n),
               "copy_secs": round(copy_secs, 2),
               "baseline": stats(base_lat), "during_copy": stats(during),
               "errors": errs[:5],
               "rss_mb": server.rss_mb() if server else None}
    print(json.dumps(results, indent=1))
    if conn:
        conn.close()
    if server:
        server.stop()
    write_out(args, results)
    return results


def phase_load(args):
    server = Server(args.server_bin, args.data_dir, args.port)
    server.start()
    conn = psycopg.connect(server.dsn, autocommit=True)
    try:
        cur = conn.cursor()
        if args.recreate:
            create_tables(cur)
        t0 = time.monotonic()
        load = load_csvs(conn, args.csv_dir)
        results = {"phase": "load", "scale": args.scale_label,
                   "load": load, "total_secs": round(time.monotonic() - t0, 2),
                   "rss_mb": server.rss_mb()}
        print(json.dumps(results, indent=1))
    finally:
        conn.close()
        server.stop()
    write_out(args, results)
    return results


def write_out(args, results):
    out = args.out
    os.makedirs(os.path.dirname(os.path.abspath(out)), exist_ok=True)
    with open(out, "w") as f:
        json.dump(results, f, indent=1)
    print(f"wrote {out}")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("phase", choices=["correctness", "timing", "feed",
                                     "copyconc", "load"])
    p.add_argument("--server-bin", default=os.path.expanduser("~/bench/fa/bin/esuyo-server"))
    p.add_argument("--data-dir", default=os.path.expanduser("~/bench/fa/data/small"))
    p.add_argument("--port", type=int, default=19810)
    p.add_argument("--dsn", default=None)
    p.add_argument("--csv-dir", default=os.path.expanduser("~/bench/fa/csv/small"))
    p.add_argument("--out", required=True)
    p.add_argument("--symbols", type=int, default=50)
    p.add_argument("--days", type=int, default=20)
    p.add_argument("--trades", type=int, default=60000)
    p.add_argument("--quotes", type=int, default=90000)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--recreate", action="store_true")
    p.add_argument("--only-big", action="store_true")
    p.add_argument("--only-rows", action="store_true")
    p.add_argument("--stream-rows", action="store_true")
    p.add_argument("--wrap-count", action="store_true")
    p.add_argument("--warm-only", action="store_true")
    p.add_argument("--cold-only", action="store_true")
    p.add_argument("--shard", default="")
    p.add_argument("--cold-restart", action="store_true")
    p.add_argument("--oracle-frames", action="store_true")
    p.add_argument("--scale-label", default="1M")
    p.add_argument("--readers", type=int, default=8)
    p.add_argument("--feed-seconds", type=int, default=30)
    p.add_argument("--target-rows-per-sec", type=int, default=20000)
    p.add_argument("--copy-src", default="")
    args = p.parse_args()
    if args.phase == "correctness":
        phase_correctness(args)
    elif args.phase == "load":
        phase_load(args)
    elif args.phase == "timing":
        phase_timing(args)
    elif args.phase == "feed":
        phase_feed(args)
    else:
        phase_copyconc(args)


if __name__ == "__main__":
    main()
