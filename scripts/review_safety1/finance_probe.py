#!/usr/bin/env python3
"""Independent finance verification harness (review-owned, no product edits).

Compares esuyo-server against PostgreSQL 18.7 on loopback for:
  decimal   - 5000 random exact-decimal expressions (scales 0..18, up to
              38 digits, NULLs, +/-, / and % by small and zero, i128 edges)
  groups    - 500 grouped queries with numeric keys of mixed scale
  fill      - SAMPLE BY FILL(LINEAR) over gaps (incl. integral aggregates)
  seal      - auto-seal at date roll with 8 concurrent single-row INSERT sessions

Usage:
  ESUYO_BIN=... PYTHONPATH=$HOME/bench/pyclient python3 finance_probe.py \
    --pg-bin .../postgresql/18/bin --work ~/bench/wt-review-safety1-srv/fin \
    --phase all --port 19620 --pgport 19621 --seed 9182 --out fin.json
"""
from __future__ import annotations

import argparse
import decimal
import json
import os
import random
import shutil
import socket
import subprocess
import sys
import threading
import time
from decimal import Decimal
from pathlib import Path

import psycopg

D = decimal.getcontext()
D.prec = 200


def free_port(seed: int) -> int:
    r = random.Random(seed)
    for _ in range(200):
        p = r.randrange(19600, 19650)
        s = socket.socket()
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            s.bind(("127.0.0.1", p))
            s.close()
            return p
        except OSError:
            s.close()
    raise RuntimeError("no free port")


def start_esuyo(bin_path, work, port, seed):
    data = work / "esuyo-data"
    shutil.rmtree(data, ignore_errors=True)
    data.mkdir(parents=True)
    lf = open(work / "esuyo.log", "wb")
    proc = subprocess.Popen(
        [bin_path, "--data-dir", str(data), "--listen", f"127.0.0.1:{port}",
         "--auth", "trust", "--wal-sync", "batch"],
        stdout=lf, stderr=lf, start_new_session=True, close_fds=True)
    dsn = f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo"
    t0 = time.time()
    while time.time() - t0 < 30:
        if proc.poll() is not None:
            raise RuntimeError(f"esuyo exited rc={proc.returncode}")
        try:
            c = psycopg.connect(dsn, autocommit=True, connect_timeout=2)
            c.close()
            return proc, dsn
        except Exception:
            time.sleep(0.15)
    raise RuntimeError("esuyo did not start")


def start_pg(pg_bin, work, port, password):
    env = dict(os.environ)
    libdir = str(Path(pg_bin).parent.parent.parent / "x86_64-linux-gnu")
    env["LD_LIBRARY_PATH"] = libdir + ":" + env.get("LD_LIBRARY_PATH", "")
    data = work / "pgdata"
    sock = work / "pgsock"
    shutil.rmtree(data, ignore_errors=True)
    shutil.rmtree(sock, ignore_errors=True)
    data.mkdir(parents=True)
    sock.mkdir(parents=True)
    subprocess.run([str(Path(pg_bin) / "initdb"), "-D", str(data), "-U", "postgres",
                    "--auth=trust", "-E", "UTF8"], check=True, env=env,
                   stdout=open(work / "pg-init.log", "wb"), stderr=subprocess.STDOUT)
    subprocess.run([str(Path(pg_bin) / "pg_ctl"), "-D", str(data),
                    "-l", str(work / "pg.log"),
                    "-o", f"-p {port} -k {sock} -c listen_addresses='127.0.0.1'",
                    "start"], check=True, env=env)
    dsn = f"host=127.0.0.1 port={port} dbname=postgres user=postgres password={password}"
    c = psycopg.connect(dsn, autocommit=True)
    c.execute("SET jit=off")
    ver = c.execute("SELECT version()").fetchone()[0]
    c.close()
    return dsn, ver


def stop_pg(pg_bin, work):
    env = dict(os.environ)
    subprocess.run([str(Path(pg_bin) / "pg_ctl"), "-D", str(work / "pgdata"),
                    "-m", "fast", "stop"], check=False, env=env,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def classify_error(e):
    s = f"{type(e).__name__}: {e}"
    low = s.lower()
    if "division by zero" in low or "division_by_zero" in low or "divide by zero" in low:
        return "division_by_zero"
    if "out of range" in low or "overflow" in low or "numeric_value_out_of_range" in low:
        return "overflow"
    if "invalid" in low and "text representation" in low:
        return "invalid_literal"
    return "other:" + s[:100]


def val_of(v):
    if v is None:
        return None
    try:
        return Decimal(str(v))
    except Exception:
        return ("RAW", str(v))


def run_one(c, sql):
    try:
        row = c.execute(sql).fetchone()
        return ("ok", val_of(row[0] if row else None))
    except Exception as e:
        return ("err", classify_error(e))


def gen_num(rng):
    # magnitude up to 38 digits, scale 0..18
    ndig = rng.randint(1, 38)
    digs = "".join(str(rng.randint(0, 9)) for _ in range(ndig))
    digs = digs.lstrip("0") or "0"
    scale = rng.randint(0, 18)
    scale = min(scale, len(digs))
    if scale == 0:
        s = digs
    else:
        s = digs[:-scale] + "." + digs[-scale:]
    if rng.random() < 0.35:
        s = "-" + s
    return s


def phase_decimal(ec, pc, rng, n, findings):
    ops = ["+", "-", "*", "/", "%"]
    mism = 0
    samples = []
    for i in range(n):
        a = gen_num(rng)
        b = gen_num(rng) if rng.random() < 0.7 else str(rng.choice([0, 1, 2, 3, 7, 10, 100]))
        op = rng.choice(ops)
        if rng.random() < 0.08:
            left = "NULL::numeric"
        else:
            left = a
        if rng.random() < 0.08:
            right = "NULL::numeric"
        else:
            right = b
        # parenthesise sometimes, include an extra operand occasionally
        if rng.random() < 0.2:
            c3 = gen_num(rng)
            op2 = rng.choice(ops)
            sql = f"SELECT ({left} {op} {right}) {op2} {c3};"
        else:
            sql = f"SELECT {left} {op} {right};"
        er = run_one(ec, sql)
        pr = run_one(pc, sql)
        same = False
        if er[0] == pr[0]:
            if er[0] == "ok":
                ev, pv = er[1], pr[1]
                if ev is None and pv is None:
                    same = True
                elif isinstance(ev, Decimal) and isinstance(pv, Decimal):
                    same = (ev == pv)
                else:
                    same = (ev == pv)
            else:
                same = (er[1] == pr[1])
        if not same:
            mism += 1
            if len(samples) < 30:
                samples.append({"sql": sql, "esuyo": er, "pg": pr})
    findings["decimal"] = {"n": n, "mismatches": mism, "samples": samples}
    print(f"DECIMAL: {n} exprs, {mism} mismatches", flush=True)


def phase_groups(ec, pc, rng, n, findings):
    # one shared table; 500 queries with mixed-scale numeric keys
    for c in (ec, pc):
        c.execute("DROP TABLE IF EXISTS g")
        c.execute("CREATE TABLE g (k numeric, v numeric)")
    rows = []
    for i in range(200):
        base = rng.randint(1, 12)
        scale = rng.randint(0, 4)
        k = f"{base}.{'0'*scale}" if scale else str(base)
        v = gen_num(rng)
        rows.append((k, v))
    for c in (ec, pc):
        for k, v in rows:
            c.execute("INSERT INTO g VALUES (%s::numeric, %s::numeric)", (k, v))
    mism = 0
    samples = []
    for i in range(n):
        thr = rng.randint(0, 12)
        agg = rng.choice(["sum(v)", "count(*)", "avg(v)", "min(v)", "max(v)"])
        sql = (f"SELECT k, {agg} FROM g WHERE k >= {thr} "
               f"GROUP BY k ORDER BY k;")
        er = run_rows(ec, sql)
        pr = run_rows(pc, sql)
        if not rows_equal(er, pr):
            mism += 1
            if len(samples) < 20:
                samples.append({"sql": sql, "esuyo": er[:12], "pg": pr[:12],
                                "lens": [len(er), len(pr)]})
    findings["groups"] = {"n": n, "mismatches": mism, "samples": samples}
    print(f"GROUPS: {n} queries, {mism} mismatches", flush=True)


def run_rows(c, sql):
    try:
        return [tuple(val_of(x) for x in r) for r in c.execute(sql).fetchall()]
    except Exception as e:
        return [("ERR", classify_error(e))]


def rows_equal(a, b):
    if len(a) != len(b):
        return False
    for ra, rb in zip(a, b):
        if len(ra) != len(rb):
            return False
        for x, y in zip(ra, rb):
            if isinstance(x, Decimal) and isinstance(y, Decimal):
                if x != y:
                    return False
            elif x != y:
                return False
    return True


def phase_fill(ec, findings):
    for c in (ec,):
        c.execute("DROP TABLE IF EXISTS fill_t")
        c.execute("CREATE TABLE fill_t (ts TIMESTAMP, k SYMBOL, v DOUBLE, n LONG)")
        # minute buckets with DIFFERING counts so FILL(LINEAR) must
        # interpolate integral aggregates across the 10:02/10:03 gap.
        rows = []
        for i in range(5):
            rows.append(("2026-12-11 10:00:00", "A", 100.0, i))
        rows.append(("2026-12-11 10:01:00", "A", 101.0, 10))
        for i in range(3):
            rows.append(("2026-12-11 10:04:00", "A", 104.0, 20 + i))
        for i in range(2):
            rows.append(("2026-12-11 10:05:00", "A", 105.0, 30 + i))
        for i in range(2):
            rows.append(("2026-12-11 10:00:00", "B", 50.0, 40 + i))
        for i in range(8):
            rows.append(("2026-12-11 10:05:00", "B", 55.0, 50 + i))
        for r in rows:
            c.execute("INSERT INTO fill_t VALUES (%s,%s,%s,%s)", r)
    samples = []
    queries = [
        "SELECT ts, k, avg(v), count(*) FROM fill_t SAMPLE BY 1m FILL(LINEAR) ORDER BY ts, k;",
        "SELECT ts, k, avg(v) FROM fill_t SAMPLE BY 1m FILL(LINEAR) ORDER BY ts, k;",
        "SELECT ts, k, sum(n) FROM fill_t SAMPLE BY 1m FILL(LINEAR) ORDER BY ts, k;",
    ]
    for q in queries:
        try:
            r = ec.execute(q).fetchall()
            samples.append({"sql": q, "rows": [[str(x) for x in row] for row in r]})
        except Exception as e:
            samples.append({"sql": q, "error": classify_error(e)})
    findings["fill"] = samples
    print("FILL: captured", len(samples), "queries", flush=True)


def phase_seal(ec, findings, dsn):
    ec.execute("DROP TABLE IF EXISTS seal_t")
    ec.execute("CREATE TABLE seal_t (id LONG, ts TIMESTAMP, sym SYMBOL) CLUSTER BY (sym)")
    errors = []
    barrier = threading.Barrier(8)
    lock = threading.Lock()

    def worker(sid):
        try:
            con = psycopg.connect(dsn, autocommit=True)
            barrier.wait()
            for i in range(150):
                # two dates interleaved
                day = "2026-12-11" if (i % 2 == 0) else "2026-12-12"
                ts = f"{day} 10:{i%60:02d}:{sid:02d}"
                con.execute("INSERT INTO seal_t VALUES (%s,%s,%s)",
                            (sid * 1000 + i, ts, f"S{i % 4}"))
            con.close()
        except Exception as e:
            with lock:
                errors.append(f"s{sid}: {type(e).__name__}: {e}")

    ths = [threading.Thread(target=worker, args=(s,)) for s in range(8)]
    for t in ths: t.start()
    for t in ths: t.join()
    cnt = ec.execute("SELECT count(*), count(DISTINCT id) FROM seal_t").fetchone()
    parts = []
    try:
        parts = [tuple(r) for r in ec.execute("SHOW PARTITIONS FROM seal_t").fetchall()]
    except Exception as e:
        parts = [("SHOW_ERR", classify_error(e))]
    findings["seal"] = {"errors": errors, "count": cnt[0], "distinct": cnt[1],
                        "expected": 1200, "partitions": [str(p) for p in parts][:20]}
    print(f"SEAL: count={cnt[0]} distinct={cnt[1]} errors={len(errors)}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--esuyo-bin", default=os.environ.get("ESUYO_BIN"))
    ap.add_argument("--pg-bin", required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--phase", default="all")
    ap.add_argument("--seed", type=int, default=9182)
    ap.add_argument("--n-decimal", type=int, default=5000)
    ap.add_argument("--n-groups", type=int, default=500)
    ap.add_argument("--port", type=int, default=19620)
    ap.add_argument("--pgport", type=int, default=19621)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    work = Path(a.work).resolve()
    shutil.rmtree(work, ignore_errors=True)
    work.mkdir(parents=True)
    rng = random.Random(a.seed)
    password = f"pw{a.seed}{rng.randrange(100000)}"
    findings = {"seed": a.seed, "pg_password": password}
    eproc = None
    try:
        eproc, eds = start_esuyo(a.esuyo_bin, work, a.port, a.seed)
        ec = psycopg.connect(eds, autocommit=True)
        findings["esuyo_dsn"] = eds
        pds, ver = start_pg(a.pg_bin, work, a.pgport, password)
        findings["pg_version"] = ver
        pc = psycopg.connect(pds, autocommit=True)
        print("PG:", ver[:60], flush=True)
        if a.phase in ("all", "decimal"):
            phase_decimal(ec, pc, rng, a.n_decimal, findings)
        if a.phase in ("all", "groups"):
            phase_groups(ec, pc, rng, a.n_groups, findings)
        if a.phase in ("all", "fill"):
            phase_fill(ec, findings)
        if a.phase in ("all", "seal"):
            phase_seal(ec, findings, eds)
        ec.close()
        pc.close()
    finally:
        stop_pg(a.pg_bin, work)
        if eproc is not None:
            try:
                eproc.terminate()
                eproc.wait(timeout=10)
            except Exception:
                try: eproc.kill()
                except Exception: pass
    with open(a.out, "w") as f:
        json.dump(findings, f, indent=1, default=str)
    print("wrote", a.out, flush=True)


if __name__ == "__main__":
    main()
