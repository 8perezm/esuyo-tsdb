#!/usr/bin/env python3
"""Round-2 breakage probe: bound-parameter charge + LimitOverride leak.

Usage: PYTHONPATH=$HOME/bench/pyclient python3 bound_leak_probe.py DSN LABEL

Checks
  * false refusals at DEFAULT limit (executemany 100k, 50k x 20, COPY 5M)
  * bound payload charge at 1 MiB (text / bytea / array / NULL, single Bind
    and executemany), and unlimited at limit 0
  * two concurrent sessions with different limits (no cross-session leak)
  * no override leak after a refused batch, after COPY, after other SQL
  * 10k alternating-limit statements on one connection and on many
    connections (final state must be correct, no sticky override)
"""
import sys
import time
import psycopg

DSN, LABEL = sys.argv[1], sys.argv[2]
log = open(f"{LABEL}-{DSN.split('port=')[1].split()[0]}-bound.log", "w", buffering=1)


def say(*a):
    s = f"[{LABEL}] " + " ".join(str(x) for x in a)
    print(s, flush=True)
    log.write(s + "\n")


def run(cur, name, sql, params=None, expect=None):
    t = time.time()
    try:
        if params is not None:
            cur.execute(sql, params)
        else:
            cur.execute(sql)
        n = cur.rowcount
        try:
            cur.fetchall()
        except psycopg.ProgrammingError:
            pass
        say(f"{name}: OK rows={n} {time.time()-t:.3f}s",
            f"EXPECT={expect}" if expect else "")
        return "OK"
    except Exception as e:
        say(f"{name}: ERR {getattr(e, 'sqlstate', None)} "
            f"{type(e).__name__}: {str(e).strip()[:150]} {time.time()-t:.3f}s",
            f"EXPECT={expect}" if expect else "")
        return getattr(e, "sqlstate", "ERR")


def conn():
    return psycopg.connect(DSN, autocommit=True)


def main():
    c = conn()
    cur = c.cursor()
    cur.execute("DROP TABLE IF EXISTS bl")
    cur.execute("CREATE TABLE bl (id LONG, v SYMBOL, pad SYMBOL)")

    say("=== A. false refusals at DEFAULT limit ===")
    rows = [(i, "E", "x") for i in range(100000)]
    t = time.time()
    try:
        cur.executemany("INSERT INTO bl VALUES (%s,%s,%s)", rows)
        say(f"executemany-100k-default: OK {time.time()-t:.3f}s EXPECT=OK")
    except Exception as e:
        say(f"executemany-100k-default: ERR {getattr(e,'sqlstate',None)} "
            f"{str(e).strip()[:140]} EXPECT=OK")
    cur.execute("TRUNCATE bl")
    ncols = 20
    cols = ",".join(f"c{i} DOUBLE" for i in range(ncols))
    cur.execute(f"DROP TABLE IF EXISTS blw")
    cur.execute(f"CREATE TABLE blw (id LONG, {cols})")
    vals = ",".join("(" + str(i) + "," + ",".join(str(i + j) for j in range(ncols)) + ")" for i in range(50000))
    run(cur, "multirow-50k-x20-default", "INSERT INTO blw VALUES " + vals, expect="OK")
    cur.execute("TRUNCATE bl")
    t = time.time()
    try:
        with cur.copy("COPY bl FROM STDIN") as cp:
            buf = []
            for i in range(5000000):
                buf.append(f"{i}\tC\t{i}.5\n")
                if len(buf) == 20000:
                    cp.write("".join(buf)); buf = []
            if buf:
                cp.write("".join(buf))
        say(f"copy-5m-default: OK {time.time()-t:.3f}s EXPECT=OK")
    except Exception as e:
        say(f"copy-5m-default: ERR {getattr(e,'sqlstate',None)} {str(e).strip()[:140]} EXPECT=OK")
    cur.execute("TRUNCATE bl")

    say("=== B. bound payload charge at 1 MiB ===")
    run(cur, "set-1MiB", "SET esuyo_query_memory_limit = '1048576'", expect="OK")
    cur.execute("SHOW esuyo_query_memory_limit")
    say("show-limit", cur.fetchone()[0])
    # single Bind: 20000 x 3 placeholders with 120-byte text
    n = 20000
    ph = ",".join(["(%s,%s,%s)"] * n)
    p = []
    for i in range(n):
        p.extend((i, "B", "x" * 120))
    run(cur, "bind-20k-text-120B-1MiB", "INSERT INTO bl VALUES " + ph, tuple(p), expect="53200")
    # executemany same payload (coalesced path)
    rows = [(i, "B", "x" * 120) for i in range(n)]
    t = time.time()
    try:
        cur.executemany("INSERT INTO bl VALUES (%s,%s,%s)", rows)
        say(f"executemany-20k-text-120B-1MiB: OK {time.time()-t:.3f}s EXPECT=53200")
    except Exception as e:
        say(f"executemany-20k-text-120B-1MiB: ERR {getattr(e,'sqlstate',None)} "
            f"{str(e).strip()[:140]} {time.time()-t:.3f}s EXPECT=53200")
    # bytea payload: hex-serialised 120-byte value (242 chars on the wire)
    raw = bytes(range(120))
    hexv = "\\x" + raw.hex()
    run(cur, "bind-20k-bytea-hex-1MiB", "INSERT INTO bl VALUES " + ph,
        tuple([v for i in range(n) for v in (i, "Y", hexv)]), expect="53200? bytea may be Text")
    # array payload: 20k x 120-char text array cast
    arr = "{" + ",".join(["z" * 12] * 10) + "}"
    run(cur, "bind-20k-array-1MiB", "INSERT INTO bl VALUES " + ph,
        tuple([v for i in range(n) for v in (i, "A", arr)]), expect="53200? array may be Text")
    # NULLs (no heap payload, only per-cell overhead)
    run(cur, "bind-20k-nulls-1MiB", "INSERT INTO bl VALUES " + ph,
        tuple([v for i in range(n) for v in (i, None, None)]), expect="maybe OK (no payload)")

    say("=== C. limit 0 = unlimited ===")
    run(cur, "set-0", "SET esuyo_query_memory_limit = 0", expect="OK")
    run(cur, "bind-20k-text-120B-0", "INSERT INTO bl VALUES " + ph, tuple(p), expect="OK")

    say("=== D. two sessions, different limits ===")
    a = conn(); b = conn()
    ca, cb = a.cursor(), b.cursor()
    ca.execute("SET esuyo_query_memory_limit = '1048576'")
    cb.execute("SET esuyo_query_memory_limit = 0")
    big = "INSERT INTO bl VALUES " + ",".join(f"({i},'L','{i}.0')" for i in range(20000))
    for rnd in range(3):
        run(ca, f"A-big-r{rnd}", big, expect="53200")
        run(cb, f"B-big-r{rnd}", big, expect="OK")
    ca.execute("SHOW esuyo_query_memory_limit"); say("A show", ca.fetchone()[0])
    cb.execute("SHOW esuyo_query_memory_limit"); say("B show", cb.fetchone()[0])

    say("=== E. no leak after error / COPY / other SQL ===")
    ca.execute("SET esuyo_query_memory_limit = '1048576'")
    run(ca, "A-refuse-then-small-insert", big, expect="53200")
    run(ca, "post-error-small-insert", "INSERT INTO bl VALUES (1,'OK',1.0)", expect="OK")
    run(ca, "post-error-select", "SELECT count(*) FROM bl", expect="OK")
    with ca.copy("COPY bl FROM STDIN") as cp:
        cp.write("7\tC\t7.5\n")
    run(ca, "post-copy-small-insert", "INSERT INTO bl VALUES (2,'OK',2.0)", expect="OK")
    run(ca, "post-copy-big-still-refused", big, expect="53200")
    ca.execute("SHOW esuyo_query_memory_limit"); say("A show after copy", ca.fetchone()[0])
    # fresh connection must not inherit the override
    fresh = conn(); fc = fresh.cursor()
    run(fc, "fresh-conn-show-limit-default", "SHOW esuyo_query_memory_limit", expect="default")
    fc.execute("SHOW esuyo_query_memory_limit"); say("fresh show", fc.fetchone()[0])
    run(fc, "fresh-conn-big", big, expect="OK")

    say("=== F. 10k alternating limits (one connection, then many) ===")
    small = "INSERT INTO bl VALUES (%s,%s,%s)"
    bad = 0
    t = time.time()
    for i in range(5000):
        ca.execute("SET esuyo_query_memory_limit = '1048576'")
        try:
            ca.execute(big)
            bad += 1
        except psycopg.Error:
            pass
        ca.execute("SET esuyo_query_memory_limit = 0")
        ca.execute(small, (i, "Z", "z"))
    say(f"one-conn 5000 alternations: unexpected_admits={bad} {time.time()-t:.2f}s EXPECT=0")
    ca.execute("SET esuyo_query_memory_limit = '1048576'")
    run(ca, "one-conn-final-big", big, expect="53200")
    ca.close(); b.close(); a.close()

    # many connections in batches (sequential but distinct sessions/threads)
    mbad = 0
    t = time.time()
    for j in range(50):
        mc = conn(); mcur = mc.cursor()
        for i in range(100):
            mcur.execute("SET esuyo_query_memory_limit = '1048576'")
            try:
                mcur.execute(big)
                mbad += 1
            except psycopg.Error:
                pass
            mcur.execute("SET esuyo_query_memory_limit = 0")
            mcur.execute(small, (j * 100 + i, "M", "m"))
        mcur.execute("SET esuyo_query_memory_limit = '1048576'")
        try:
            mcur.execute(big)
            mbad += 1
        except psycopg.Error:
            pass
        mc.close()
    say(f"50-conn x100 alternations: unexpected_admits={mbad} {time.time()-t:.2f}s EXPECT=0")

    c.close()
    say("BOUND_LEAK_DONE")


if __name__ == "__main__":
    main()
