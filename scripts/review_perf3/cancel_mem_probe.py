#!/usr/bin/env python3
"""Cancel + memory-limit probes for the perf3 loops (correctness, not timing).

1. statement_timeout=150ms during dense SAMPLE BY over a large table:
   must abort (57014) and the abort latency must be < ~1s after the deadline.
2. statement_timeout=150ms during window fast-path query over a large table.
3. statement_timeout during COPY 5M with UNIQUE index (commit sort phase
   is the suspect uninterruptible loop): measure wall time to error return.
4. Query memory limit: server started (--query-memory-limit-bytes 32mb);
   COPY 2M rows with UNIQUE index: observe whether the unique_seen hashset
   is charged (53200) or unbounded. Dense SAMPLE BY with 100k buckets
   under the same limit.
"""
import subprocess, sys, os, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from diff_harness import wait_port, fresh
import psycopg, io

def conn(port):
    return psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=postgres", autocommit=True)

def timed_exec(cur, sql, label):
    t = time.perf_counter()
    try:
        cur.execute(sql)
        try: n = len(cur.fetchall())
        except Exception: n = -1
        return (time.perf_counter() - t, f"ok rows={n}")
    except Exception as e:
        return (time.perf_counter() - t, f"{type(e).__name__}: {str(e)[:160]}")

def main():
    BIN = sys.argv[1]; MEMBIN = sys.argv[2]; WORK = sys.argv[3]
    P1, P2 = 19274, 19275
    os.makedirs(WORK, exist_ok=True)
    srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "d1"), "--auth", "trust",
                            "--listen", f"127.0.0.1:{P1}"],
                           stdout=open(os.path.join(WORK, "s1.log"), "w"), stderr=subprocess.STDOUT)
    srv2 = subprocess.Popen([MEMBIN, "--data-dir", os.path.join(WORK, "d2"), "--auth", "trust",
                             "--listen", f"127.0.0.1:{P2}", "--query-memory-limit-bytes", "33554432"],
                            stdout=open(os.path.join(WORK, "s2.log"), "w"), stderr=subprocess.STDOUT)
    try:
        wait_port(P1, srv); wait_port(P2, srv2)
        class W:
            def __init__(s, c): s.c = c; s.cur = c.cursor()
            def ex(s, q):
                try: s.cur.execute(q); return ("ok", s.cur.fetchall() if s.cur.description else None)
                except Exception as e: return ("err", f"{type(e).__name__}:{e}")
            def copy(s, t, txt):
                try:
                    bio = io.BytesIO(txt.encode())
                    with s.cur.copy(f"COPY {t} FROM STDIN WITH (FORMAT csv)") as cp:
                        while ch := bio.read(1 << 20): cp.write(ch)
                    return "ok"
                except Exception as e: return f"err:{type(e).__name__}:{str(e)[:120]}"
            def q(s, sql): s.cur.execute(sql); return s.cur.fetchall()
        e = W(conn(P1))
        fresh(e, "big", "CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)")
        # 1.5M rows over 2 days, ts spread over 2h each day
        lines = []
        for i in range(1_500_000):
            d = 1 if i % 2 == 0 else 2
            sec = (i * 37) % 7200
            lines.append(f"2024-03-0{d} {sec//3600:02d}:{(sec//60)%60:02d}:{sec%60:02d}.{i%1000000:06d},S{i%50:02d},{i%101}.5,{i%97}")
        print("load", e.copy("big", "\n".join(lines) + "\n"), flush=True)
        # warm (page in slices)
        e.q("SELECT count(*) FROM big SAMPLE BY 1s")
        c = conn(P1); cur = c.cursor()
        cur.execute("SET statement_timeout = '150ms'")
        dt, res = timed_exec(cur, "SELECT ts, count(*), first(px), last(px), min(px), max(px) FROM big SAMPLE BY 1s", "dense")
        print(f"CANCEL dense-sample-by wall={dt:.2f}s res={res}", flush=True)
        cur.execute("SET statement_timeout = '150ms'")
        dt, res = timed_exec(cur, "SELECT sym, k2, row_number() OVER (PARTITION BY sym ORDER BY qty), sum(px) OVER (PARTITION BY sym ORDER BY qty) FROM (SELECT sym, qty AS k2, px FROM big) s", "win-sub")
        print(f"CANCEL window-subquery wall={dt:.2f}s res={res}", flush=True)
        cur.execute("SET statement_timeout = '150ms'")
        dt, res = timed_exec(cur, "SELECT sum(px) OVER (PARTITION BY sym ORDER BY qty ROWS BETWEEN 100 PRECEDING AND CURRENT ROW) FROM big", "win")
        print(f"CANCEL window wall={dt:.2f}s res={res}", flush=True)
        # COPY with UNIQUE under timeout: commit-time sort of landed keys is suspect
        fresh(e, "big_uq", "CREATE TABLE big_uq (a LONG, v LONG)")
        e.ex("CREATE UNIQUE INDEX uq_big_uq ON big_uq (a)")
        cur.execute("SET statement_timeout = '300ms'")
        bio_lines = "".join(f"{i},{i}\n" for i in range(3_000_000))
        t = time.perf_counter()
        try:
            bio = io.BytesIO(bio_lines.encode())
            with cur.copy("COPY big_uq FROM STDIN WITH (FORMAT csv)") as cp:
                while ch := bio.read(1 << 20): cp.write(ch)
            print(f"CANCEL copy-unique wall={time.perf_counter()-t:.2f}s ok", flush=True)
        except Exception as ex:
            print(f"CANCEL copy-unique wall={time.perf_counter()-t:.2f}s {type(ex).__name__}:{str(ex)[:160]}", flush=True)
        c.close()
        print("big_uq count after:", e.q("SELECT count(*) FROM big_uq"), flush=True)
        # memory limit server
        m = W(conn(P2))
        fresh(m, "mu", "CREATE TABLE mu (a LONG, v LONG)")
        m.ex("CREATE UNIQUE INDEX uq_mu ON mu (a)")
        txt = "".join(f"{i},{i}\n" for i in range(2_000_000))
        t = time.perf_counter()
        st = m.copy("mu", txt)
        print(f"MEM copy-2M-unique under 32MB query limit: st={st} wall={time.perf_counter()-t:.1f}s count={m.q('SELECT count(*) FROM mu')}", flush=True)
        fresh(m, "ms", "CREATE TABLE ms (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
        m.copy("ms", "".join(f"2024-03-01 00:{(i//60)%60:02d}:{i%60:02d}.{i%1000:03d},S{i%10},{i%89}.5\n" for i in range(200_000)))
        # 100ms buckets -> 864k buckets/day, >4M? no: 864000 slots * 4 plans < 32M, engages dense
        r = m.ex("SELECT ts, count(*), min(px) FROM ms SAMPLE BY 100ms")
        print(f"MEM dense-sample-100ms under 32MB: {r[0]} {str(r[1])[:140]}", flush=True)
        e.c.close(); m.c.close()
    finally:
        for p in (srv, srv2):
            p.terminate()
            try: p.wait(timeout=10)
            except Exception: p.kill()

if __name__ == "__main__":
    main()
