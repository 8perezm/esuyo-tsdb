#!/usr/bin/env python3
"""Memory-guard bypass / false-refuse probe.

Usage: PYTHONPATH=$HOME/bench/pyclient python3 mem_probe.py "dsn" out.txt
"""
import sys
import time
import psycopg

DSN, OUT = sys.argv[1], sys.argv[2]
log = open(OUT, "w", buffering=1)


def say(*a):
    s = " ".join(str(x) for x in a)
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
        dt = time.time() - t
        say(f"{name}: OK rows={n} {dt:.2f}s", "EXPECTED=" + str(expect) if expect else "")
        return True
    except Exception as e:
        dt = time.time() - t
        say(f"{name}: ERR sqlstate={getattr(e, 'sqlstate', None)} {type(e).__name__}: "
            f"{str(e).strip()[:180]} {dt:.2f}s",
            "EXPECTED=" + str(expect) if expect else "")
        return False


def main():
    conn = psycopg.connect(DSN, autocommit=True)
    cur = conn.cursor()
    say("=== connection:", DSN)

    # --- small budget: every charge path must refuse -----------------------
    run(cur, "set-limit-1MiB", "SET esuyo_query_memory_limit = '1048576'", expect="OK")
    cur.execute("DROP TABLE IF EXISTS mp")
    cur.execute("CREATE TABLE mp (id LONG, v SYMBOL, x DOUBLE)")

    # fast path literal INSERT (<- the author's fix)
    big_vals = ",".join(f"({i},'A',{i}.5)" for i in range(50000))
    run(cur, "fast-insert-50k-literals-1MiB",
        "INSERT INTO mp VALUES " + big_vals, expect="53200")

    # planner path: ON CONFLICT forces the planner INSERT path
    run(cur, "insert-onconflict-50k-1MiB",
        "INSERT INTO mp VALUES " + big_vals + " ON CONFLICT DO NOTHING",
        expect="53200 / (no unique idx -> maybe OK)")

    # CTE VALUES
    run(cur, "cte-values-50k-1MiB",
        "WITH v(a,b,c) AS (VALUES " + big_vals + ") INSERT INTO mp SELECT * FROM v",
        expect="53200")

    # INSERT ... SELECT generate_series (TVF)
    run(cur, "insert-select-gen-series-100k-1MiB",
        "INSERT INTO mp SELECT i,'G',i*1.0 FROM generate_series(1,100000) i",
        expect="53200")

    # INSERT ... SELECT UNNEST
    run(cur, "insert-select-unnest-100k-1MiB",
        "INSERT INTO mp SELECT i,'U',i*1.0 FROM unnest(array"
        "/* placeholder */) i", expect="n/a")

    # extended protocol executemany with many param sets
    try:
        t = time.time()
        # use psycopg executemany (batch mode)
        rows = [(i, "P", float(i)) for i in range(20000)]
        cur.executemany("INSERT INTO mp VALUES (%s,%s,%s)", rows)
        say(f"executemany-20k-1MiB: OK {time.time()-t:.2f}s EXPECTED=53200")
    except Exception as e:
        say(f"executemany-20k-1MiB: ERR {getattr(e,'sqlstate',None)} "
            f"{str(e).strip()[:150]} EXPECTED=53200")

    # COPY in with small limit
    try:
        t = time.time()
        with cur.copy("COPY mp FROM STDIN") as cp:
            for i in range(20000):
                cp.write(f"{i}\tC\t{i}.5\n")
        say(f"copy-20k-1MiB: OK {time.time()-t:.2f}s (COPY may be uncharged)")
    except Exception as e:
        say(f"copy-20k-1MiB: ERR {getattr(e,'sqlstate',None)} {str(e).strip()[:150]}")

    # --- 0 disables every guard --------------------------------------------
    run(cur, "set-limit-0", "SET esuyo_query_memory_limit = 0", expect="OK")
    cur.execute("TRUNCATE mp")
    run(cur, "fast-insert-50k-literals-0",
        "INSERT INTO mp VALUES " + big_vals, expect="OK")
    run(cur, "gen-series-100k-0",
        "INSERT INTO mp SELECT i,'G',i*1.0 FROM generate_series(1,100000) i",
        expect="OK")

    # --- bad values ---------------------------------------------------------
    for v in ["-1", "999999999999999999999999999", "abc", "'1mb'", "'-5mb'", "NULL"]:
        run(cur, f"set-limit-{v}", f"SET esuyo_query_memory_limit = {v}",
            expect="accept or reject cleanly")

    # --- leak: 10k refusals then a normal query still works -----------------
    cur.execute("SET esuyo_query_memory_limit = '1048576'")
    bad = "INSERT INTO mp VALUES " + ",".join(f"({i},'L',{i}.0)" for i in range(20000))
    for i in range(10000):
        try:
            cur.execute(bad)
        except psycopg.Error:
            pass
    run(cur, "after-10000-refusals-small-insert",
        "INSERT INTO mp VALUES (1,'OK',1.0)", expect="OK")
    run(cur, "after-10000-refusals-select", "SELECT count(*) FROM mp", expect="OK")

    conn.close()
    say("MEM_PROBE_DONE")


if __name__ == "__main__":
    main()
