#!/usr/bin/env python3
"""Probe2: dense SAMPLE BY cancel on a single huge partition (no parallel
split) + dense memory charge at 25ms buckets under a 32MB limit."""
import subprocess, sys, os, time, io
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from diff_harness import wait_port, fresh
import psycopg

BIN = sys.argv[1]; WORK = sys.argv[2]
P1, P2 = 19276, 19277
os.makedirs(WORK, exist_ok=True)
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "d1"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{P1}"],
                       stdout=open(os.path.join(WORK, "s1.log"), "w"), stderr=subprocess.STDOUT)
srv2 = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "d2"), "--auth", "trust",
                         "--listen", f"127.0.0.1:{P2}", "--query-memory-limit-bytes", "33554432"],
                        stdout=open(os.path.join(WORK, "s2.log"), "w"), stderr=subprocess.STDOUT)
def conn(p): return psycopg.connect(f"host=127.0.0.1 port={p} user=esuyo dbname=postgres", autocommit=True)
class W:
    def __init__(s, c): s.c = c; s.cur = c.cursor()
    def ex(s, q):
        try: s.cur.execute(q); return ("ok", s.cur.fetchall() if s.cur.description else None)
        except Exception as e: return ("err", f"{type(e).__name__}:{e}")
    def copy(s, t, txt):
        try:
            bio = io.BytesIO(txt.encode() if isinstance(txt, str) else txt)
            with s.cur.copy(f"COPY {t} FROM STDIN WITH (FORMAT csv)") as cp:
                while ch := bio.read(1 << 20): cp.write(ch)
            return "ok"
        except Exception as e: return f"err:{type(e).__name__}:{str(e)[:120]}"
    def q(s, sql): s.cur.execute(sql); return s.cur.fetchall()
try:
    wait_port(P1, srv); wait_port(P2, srv2)
    e = W(conn(P1))
    fresh(e, "one", "CREATE TABLE one (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
    # 4M rows, ONE day partition, ts spread over the whole day
    buf = []
    for i in range(4_000_000):
        ns = (i * 7919) % 86_400_000_000_000
        h = ns // 3_600_000_000_000; ns %= 3_600_000_000_000
        m = ns // 60_000_000_000; ns %= 60_000_000_000
        s = ns // 1_000_000_000; ms = (ns % 1_000_000_000) // 1_000_000
        buf.append(f"2024-03-01 {h:02d}:{m:02d}:{s:02d}.{ms:03d},S{i%20:02d},{i%101}.5")
    print("load", e.copy("one", "\n".join(buf) + "\n"), flush=True)
    del buf
    c = conn(P1); cur = c.cursor()
    t = time.perf_counter(); cur.execute("SELECT ts, count(*), first(px), last(px), min(px), max(px) FROM one SAMPLE BY 1s"); r = cur.fetchall()
    print(f"dense full wall={time.perf_counter()-t:.2f}s rows={len(r)}", flush=True)
    cur.execute("SET statement_timeout = '50ms'")
    t = time.perf_counter()
    try:
        cur.execute("SELECT ts, count(*), first(px), last(px), min(px), max(px) FROM one SAMPLE BY 1s")
        print(f"CANCEL2 dense wall={time.perf_counter()-t:.2f}s ok rows={len(cur.fetchall())}", flush=True)
    except Exception as ex:
        print(f"CANCEL2 dense wall={time.perf_counter()-t:.2f}s {type(ex).__name__}:{str(ex)[:130]}", flush=True)
    cur.execute("SET statement_timeout = '50ms'")
    t = time.perf_counter()
    try:
        cur.execute("SELECT ts, count(*), first(px), last(px), min(px), max(px) FROM one SAMPLE BY 25ms")
        print(f"CANCEL2 dense25ms wall={time.perf_counter()-t:.2f}s ok rows={len(cur.fetchall())}", flush=True)
    except Exception as ex:
        print(f"CANCEL2 dense25ms wall={time.perf_counter()-t:.2f}s {type(ex).__name__}:{str(ex)[:130]}", flush=True)
    c.close()
    # memory: 25ms => 3.456M buckets; dense accs ~3.456M*(1+8+8+8+8)B ~ 114MB for 4 aggs
    m = W(conn(P2))
    fresh(m, "ms", "CREATE TABLE ms (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)")
    lines = "".join(f"2024-03-01 {(i//3600000)%24:02d}:{((i//60000)%60):02d}:{(i//1000)%60:02d}.{i%1000:03d},S{i%10},{i%89}.5\n" for i in range(100_000))
    print("mem load", m.copy("ms", lines), flush=True)
    r = m.ex("SELECT ts, count(*), first(px), last(px), min(px), max(px) FROM ms SAMPLE BY 25ms")
    print(f"MEM dense-25ms under32MB: {r[0]} {str(r[1])[:160]}", flush=True)
    e.c.close(); m.c.close()
finally:
    for p in (srv, srv2):
        p.terminate()
        try: p.wait(timeout=10)
        except Exception: p.kill()
