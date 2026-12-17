#!/usr/bin/env python3
"""PostgreSQL oracle subset: portable catalogue queries on real PostgreSQL.

The task asks for a PostgreSQL 18.7 oracle on the server; the server was
at its disk floor / overloaded for most of this run, so the subset ran on
PostgreSQL 16.16 on the laptop (labelled as such in the report). The point
is an independent SQL engine's answers + timings for context on the subset
of queries that are portable SQL (aggregates, date_bin bars, LATEST via
DISTINCT ON, joins). esuyo-only syntax (SAMPLE BY/ASOF/WINDOW JOIN/mavg)
has no PG twin here -- those are covered by the pandas oracle instead.

Usage:
    python3 pg_oracle.py --pg-bin <bin dir> --csv-dir <1M csvs> \
        --workdir ~/bench/fa/pgdata --port 19820 --out pg_subset.json
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

import pandas as pd
import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
import catalogue  # noqa: E402
import run_acceptance as R  # noqa: E402
from oracle import Ctx, compare  # noqa: E402

DDL = [
    "CREATE TABLE symbols (ts timestamp, sym text, sector text, base_px double precision)",
    "CREATE TABLE calendar (ts timestamp, is_open boolean)",
    "CREATE TABLE corp_actions (ts timestamp, sym text, kind text, factor double precision)",
    "CREATE TABLE trades (ts timestamp, sym text, px double precision, qty bigint, venue text, side text)",
    "CREATE TABLE quotes (ts timestamp, sym text, bid double precision, ask double precision, bsz bigint, asz bigint)",
    "CREATE TABLE orders (ts timestamp, order_id bigint, parent_id bigint, sym text, side text, qty bigint, px double precision, venue text, status text)",
    "CREATE TABLE fills (ts timestamp, order_id bigint, sym text, px double precision, qty bigint, venue text)",
    "CREATE TABLE bars_1s (ts timestamp, sym text, open double precision, high double precision, low double precision, close double precision, volume bigint, vwap double precision, trades_count bigint)",
    "CREATE TABLE bars_1m (ts timestamp, sym text, open double precision, high double precision, low double precision, close double precision, volume bigint, vwap double precision, trades_count bigint)",
]

# extra portable twins beyond catalogue pg= fields (id -> pg sql)
EXTRA = {
    "B-1m": ("SELECT date_bin('1 minute', ts, '2026-01-01') AS ts, sym, "
             "(array_agg(px ORDER BY ts))[1], max(px), min(px), "
             "(array_agg(px ORDER BY ts DESC))[1], sum(qty), count(*) "
             "FROM trades GROUP BY 1, sym ORDER BY 1, sym"),
    "D01": ("SELECT t.sym, t.ts, t.px, q.bid, q.ask FROM trades t "
            "LEFT JOIN LATERAL (SELECT bid, ask FROM quotes q "
            "WHERE q.sym = t.sym AND q.ts <= t.ts ORDER BY q.ts DESC "
            "LIMIT 1) q ON true ORDER BY t.ts, t.sym"),
    "F01": ("SELECT ts, sym, avg(px) OVER (PARTITION BY sym ORDER BY ts "
            "ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) FROM trades "
            "WHERE sym = '{S0}' ORDER BY ts, sym"),
}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--pg-bin", default=os.path.expanduser(
        "~/bench/tools/pgserver16/root/usr/lib/postgresql/16/bin"))
    p.add_argument("--csv-dir", required=True)
    p.add_argument("--workdir", default=os.path.expanduser("~/bench/fa/pgdata"))
    p.add_argument("--port", type=int, default=19820)
    p.add_argument("--out", required=True)
    p.add_argument("--esuyo-1m", default="", help="esuyo timing_1m_big.json for context times")
    a = p.parse_args()
    initdb = os.path.join(a.pg_bin, "initdb")
    pg_ctl = os.path.join(a.pg_bin, "pg_ctl")
    env = dict(os.environ)
    libdir = os.path.join(os.path.dirname(os.path.dirname(
        os.path.dirname(a.pg_bin))), "x86_64-linux-gnu")
    env["LD_LIBRARY_PATH"] = libdir + ":" + env.get("LD_LIBRARY_PATH", "")
    os.makedirs(a.workdir, exist_ok=True)
    data = os.path.join(a.workdir, "data")
    sock = os.path.join(a.workdir, "sock")
    os.makedirs(sock, exist_ok=True)
    if not os.path.exists(os.path.join(data, "PG_VERSION")):
        subprocess.run([initdb, "-D", data, "-U", "postgres", "--auth=trust",
                        "-E", "UTF8"], check=True, env=env,
                       stdout=open(os.path.join(a.workdir, "initdb.log"), "w"),
                       stderr=subprocess.STDOUT)
    subprocess.run([pg_ctl, "-D", data, "-l", os.path.join(a.workdir, "pg.log"),
                    "-o", f"-p {a.port} -k {sock} -c listen_addresses=''",
                    "start"], check=False, env=env)
    dsn = f"host={sock} port={a.port} dbname=postgres user=postgres"
    esuyo_times = {}
    if a.esuyo_1m and os.path.exists(a.esuyo_1m):
        esuyo_times = {e["id"]: e for e in
                       json.load(open(a.esuyo_1m))["entries"]}
    results = {"phase": "pg_subset", "entries": [], "load": {}}
    try:
        conn = psycopg.connect(dsn, autocommit=True)
        cur = conn.cursor()
        cur.execute("SET jit = off")  # extracted deb tree lacks libLLVM
        cur.execute("SELECT version()")
        results["pg_version"] = cur.fetchone()[0]
        print(results["pg_version"])
        for ddl in DDL:
            cur.execute("DROP TABLE IF EXISTS " +
                        ddl.split("(")[0].replace("CREATE TABLE", "").strip())
            cur.execute(ddl)
        for table in R.TABLES:
            cols = ", ".join(R.genmod.TABLE_COLUMNS[table])
            path = os.path.join(a.csv_dir, f"{table}.csv")
            if not os.path.exists(path):
                continue
            t0 = time.monotonic()
            with open(path, "rb") as fh:
                with cur.copy(f"COPY {table} ({cols}) FROM STDIN WITH "
                              f"(FORMAT csv, HEADER true)") as cp:
                    while chunk := fh.read(8 * 1024 * 1024):
                        cp.write(chunk)
            n = cur.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            results["load"][table] = {"rows": int(n),
                                      "secs": round(time.monotonic() - t0, 2)}
            print(f"PG LOAD {table}: {n} in {results['load'][table]['secs']}s")
        cur.execute("CREATE INDEX ON trades(sym, ts)")
        cur.execute("CREATE INDEX ON quotes(sym, ts)")
        cur.execute("CREATE INDEX ON fills(order_id)")
        cur.execute("ANALYZE")
        frames, meta = R.load_frames(a.csv_dir)
        ctx = Ctx(frames, meta)
        wanted = {}
        for e in catalogue.ENTRIES:
            if e["pg"]:
                wanted[e["id"]] = (e, e["pg"])
        for k, sql in EXTRA.items():
            e = next(x for x in catalogue.ENTRIES if x["id"] == k)
            wanted[k] = (e, sql)
        for eid, (entry, pgsql) in wanted.items():
            sql = pgsql.replace("{S0}", ctx.sym0)
            rec = {"id": eid, "pg_sql": sql}
            try:
                t0 = time.monotonic()
                cur.execute(sql)
                rows = cur.fetchall()
                secs = time.monotonic() - t0
                rec["secs"] = round(secs, 3)
                rec["rows"] = len(rows)
                ok, detail = compare(entry["oracle"](ctx), rows) \
                    if entry["oracle"] else (None, "no oracle")
                rec["vs_pandas_oracle"] = ok
                rec["detail"] = detail[:200]
                eu = esuyo_times.get(eid)
                rec["esuyo_1m_warm_s"] = (eu["times"].get("warm") or
                                          eu["times"].get("warm1")) if eu else None
            except Exception as ex:  # noqa: BLE001
                rec["error"] = f"{type(ex).__name__}: {ex}"[:300]
            results["entries"].append(rec)
            print(eid, rec.get("secs"), rec.get("rows"),
                  rec.get("vs_pandas_oracle"), rec.get("error", "")[:80])
        conn.close()
    finally:
        subprocess.run([pg_ctl, "-D", data, "-m", "fast", "stop"],
                       check=False, env=env)
    with open(a.out, "w") as f:
        json.dump(results, f, indent=1)
    print("wrote", a.out)


if __name__ == "__main__":
    main()
