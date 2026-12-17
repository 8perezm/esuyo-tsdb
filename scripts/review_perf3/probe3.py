#!/usr/bin/env python3
"""Probe3: ON CONFLICT targeted at secondary index; window ORDER BY ts;
symbol COPY/INSERT key mixing; long text keys; SEAL/COMPRESS/VACUUM flows."""
import subprocess, sys, os, random
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from diff_harness import E, wait_port, fresh, expect

BIN = sys.argv[1]; PORT = 19278; WORK = sys.argv[2]
os.makedirs(WORK, exist_ok=True)
srv = subprocess.Popen([BIN, "--data-dir", os.path.join(WORK, "data"), "--auth", "trust",
                        "--listen", f"127.0.0.1:{PORT}"],
                       stdout=open(os.path.join(WORK, "srv.log"), "w"), stderr=subprocess.STDOUT)
try:
    wait_port(PORT, srv)
    e = E(PORT)
    # ON CONFLICT (a) DO UPDATE/NOTHING targeting secondary unique index itself
    fresh(e, "oc2", "CREATE TABLE oc2 (id LONG PRIMARY KEY, a LONG, v LONG)", "CREATE UNIQUE INDEX uq_oc2_a ON oc2 (a)")
    e.ex("INSERT INTO oc2 VALUES (1, 10, 100)")
    r = e.ex("INSERT INTO oc2 VALUES (7, 10, 999) ON CONFLICT (a) DO UPDATE SET v=EXCLUDED.v RETURNING id, a, v")
    print("P3 oc-target-a-do-update:", r, e.q("SELECT id,a,v FROM oc2 ORDER BY id"), flush=True)
    r = e.ex("INSERT INTO oc2 VALUES (8, 10, 555) ON CONFLICT (a) DO NOTHING")
    print("P3 oc-target-a-do-nothing:", r, e.q("SELECT id,a,v FROM oc2 ORDER BY id"), flush=True)
    # symbol keys: COPY then INSERT dup, INSERT then COPY dup
    fresh(e, "usy", "CREATE TABLE usy (s SYMBOL, v LONG)", "CREATE UNIQUE INDEX uq_usy ON usy (s)")
    st = e.copy("usy", "AAA,1\nBBB,2\n")
    expect("P3-sym-copy-ok", st, "ok")
    expect("P3-sym-insert-dup-after-copy", e.ex("INSERT INTO usy VALUES ('AAA', 9)")[0], "err_uq")
    expect("P3-sym-copy-dup-after-insert", e.copy("usy", "CCC,3\nBBB,4\n").startswith("err"), True)
    expect("P3-sym-copy-atomic", e.q("SELECT count(*) FROM usy")[0][0], 2)
    expect("P3-sym-insert-new-after-failed-copy", e.ex("INSERT INTO usy VALUES ('CCC', 3)")[0], "ok")
    # long text keys (>300 chars, shared prefixes)
    fresh(e, "ult", "CREATE TABLE ult (s TEXT, v LONG)", "CREATE UNIQUE INDEX uq_ult ON ult (s)")
    k1 = "x" * 300 + "A"; k2 = "x" * 300 + "B"; k3 = "x" * 300 + "A"
    e.ex(f"INSERT INTO ult VALUES ('{k1}', 1)")
    e.ex(f"INSERT INTO ult VALUES ('{k2}', 2)")
    expect("P3-longtext-dup", e.ex(f"INSERT INTO ult VALUES ('{k3}', 3)")[0], "err_uq")
    st = e.copy("ult", f"{k2},9\n")
    expect("P3-longtext-copy-dup", st.startswith("err"), True)
    # SEAL + COMPRESS + VACUUM on a ts/sym clustered unique table
    fresh(e, "useq", "CREATE TABLE useq (ts TIMESTAMP, sym SYMBOL, a LONG, v LONG) CLUSTER BY (sym)",
          "CREATE UNIQUE INDEX uq_useq ON useq (a)")
    e.copy("useq", "2026-01-01 00:00:00,AAA,1,10\n2026-01-01 01:00:00,BBB,2,20\n2026-01-02 00:00:00,AAA,3,30\n")
    print("P3 seal:", e.ex("SEAL TABLE useq FOR DATE '2026-01-01'"), flush=True)
    expect("P3-dup-after-seal-copy", e.copy("useq", "2026-01-02 02:00:00,AAA,2,99\n").startswith("err"), True)
    print("P3 compress:", e.ex("COMPRESS TABLE useq FOR DATE '2026-01-01'"), flush=True)
    expect("P3-dup-after-compress-insert", e.ex("INSERT INTO useq VALUES ('2026-01-02 03:00:00','AAA',1,99)")[0], "err_uq")
    e.ex("DELETE FROM useq WHERE a=3")
    print("P3 vacuum:", e.ex("VACUUM TABLE useq FOR DATE '2026-01-02'"), flush=True)
    expect("P3-key-after-vacuum", e.ex("INSERT INTO useq VALUES ('2026-01-02 04:00:00','AAA',3,31)")[0], "ok")
    e.ex("DELETE FROM useq WHERE a=1")
    print("P3 vacuum2:", e.ex("VACUUM TABLE useq FOR DATE '2026-01-01'"), flush=True)
    expect("P3-deleted-key-after-vacuum-sealed", e.ex("INSERT INTO useq VALUES ('2026-01-02 05:00:00','AAA',1,11)")[0], "ok")
    # window ORDER BY ts (Timestamp WinCol::T) plain vs expr-forced generic
    rng = random.Random(3)
    fresh(e, "wts", "CREATE TABLE wts (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
    lines = []
    for i in range(4000):
        sym = rng.choice(["AAA", "BBB", None])
        sec = rng.choice([0, 1, 1, 2, 5, 5, 9])
        px = rng.choice([1.5, 2.5, None])
        lines.append(f"2024-01-01 00:00:{sec:02d}.{(i%997):03d},{'' if sym is None else sym},{'' if px is None else px}")
    rng.shuffle(lines)
    e.copy("wts", "\n".join(lines) + "\n")
    for i, expr in enumerate([
        "row_number() OVER (PARTITION BY sym ORDER BY ts)",
        "rank() OVER (PARTITION BY sym ORDER BY ts)",
        "rank() OVER (PARTITION BY sym ORDER BY ts DESC)",
        "lag(px) OVER (PARTITION BY sym ORDER BY ts)",
        "sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
        "row_number() OVER (ORDER BY ts DESC NULLS FIRST)",
    ]):
        plain = f"SELECT ts, sym, px, {expr} FROM wts"
        gen = plain.replace("ORDER BY ts", "ORDER BY ts + INTERVAL '0' SECOND")
        a = e.ex(plain); b = e.ex(gen)
        if a != b:
            print(f"P3 W-ts[{i}] generic-forced status={b[0]} {str(b[1])[:120]}", flush=True)
        expect(f"P3-W-ts[{i}]", a, b)
    e.c.close()
finally:
    srv.terminate()
    try: srv.wait(timeout=10)
    except Exception: srv.kill()
