#!/usr/bin/env python3
"""Real-client check with psycopg 3 against a running esuyo-server.

Usage:
    ESUYO_PASSWORD=... python scripts/check_psycopg.py [dsn]

Default DSN targets 127.0.0.1:5433 user esuyo dbname esuyo with the
password from $ESUYO_PASSWORD. Exercises: connect, DDL, INSERT,
server-side parameter binding (extended protocol, binary params),
fetchone/fetchmany/fetchall, executemany, cur.description OIDs,
transactions (commit + real rollback), pipeline mode,
INSERT ... RETURNING, savepoint recovery from the aborted state,
SAMPLE BY / LATEST ON / ASOF JOIN, and Grafana-shaped epoch/interval
queries. Exits non-zero on the first failed check.
"""

import os
import sys

import psycopg
from psycopg import sql


def check(name, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    print(f"[{status}] {name} {detail}")
    if not cond:
        raise SystemExit(f"FAILED: {name} {detail}")


def main():
    dsn = sys.argv[1] if len(sys.argv) > 1 else (
        "host=127.0.0.1 port=5433 dbname=esuyo user=esuyo "
        f"password={os.environ.get('ESUYO_PASSWORD', 'esuyo-test-pw')}"
    )
    conn = psycopg.connect(dsn, autocommit=True)
    cur = conn.cursor()

    # --- DDL + DML -------------------------------------------------------
    cur.execute("DROP TABLE IF EXISTS trades")
    cur.execute(
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"
    )
    cur.execute(
        "INSERT INTO trades VALUES "
        "('2026-12-11 10:00:00', 'AAPL', 191.5, 100), "
        "('2026-12-11 10:00:30', 'AAPL', 192.0, 50), "
        "('2026-12-11 10:01:00', 'MSFT', 402.25, 25), "
        "('2026-12-11 11:00:00', 'AAPL', 193.0, 10)"
    )
    cur.execute("DROP TABLE IF EXISTS quotes")
    cur.execute("CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
    cur.execute(
        "INSERT INTO quotes VALUES "
        "('2026-12-11 09:59:00', 'AAPL', 190.0), "
        "('2026-12-11 10:00:45', 'AAPL', 191.9)"
    )
    check("ddl+dml", True)

    # --- server-side binding: typed params over extended protocol -------
    cur.execute("SELECT sym, px FROM trades WHERE px > %s ORDER BY px", (300.0,))
    rows = cur.fetchall()
    check("float param", rows == [("MSFT", 402.25)], f"rows={rows}")
    desc = cur.description
    check(
        "description oids",
        desc is not None and len(desc) == 2 and desc[1].type_code == 701,
        f"description={desc}",
    )

    cur.execute("SELECT count(*) FROM trades WHERE qty > %s", (60,))
    check("int param", cur.fetchone()[0] == 1)

    cur.execute("SELECT count(*) FROM trades WHERE ts >= %s", ("2026-12-11 11:00:00",))
    check("timestamp text param", cur.fetchone()[0] == 1)

    cur.execute("SELECT count(*) FROM trades WHERE sym = %s AND px IS NOT NULL", (None,))
    check("null param", cur.fetchone()[0] == 0)

    # --- fetchmany walks the result --------------------------------------
    cur.execute("SELECT qty FROM trades ORDER BY ts")
    seen = []
    while True:
        batch = cur.fetchmany(2)
        if not batch:
            break
        seen.extend(r[0] for r in batch)
    check("fetchmany", seen == [100, 50, 25, 10], f"seen={seen}")

    # --- executemany ------------------------------------------------------
    cur.executemany(
        "INSERT INTO trades VALUES (%s, %s, %s, %s)",
        [
            ("2026-12-11 12:00:00", "TSLA", 200.0, 5),
            ("2026-12-11 12:01:00", "TSLA", 201.0, 6),
        ],
    )
    cur.execute("SELECT count(*) FROM trades WHERE sym = %s", ("TSLA",))
    check("executemany", cur.fetchone()[0] == 2)

    # --- COPY IN (text) -----------------------------------------------------
    with cur.copy("COPY trades FROM STDIN") as copy:
        for line in [
            "2026-12-11 12:02:00\tNVDA\t300.5\t11\n",
            "2026-12-11 12:03:00\tNVDA\t301.5\t12\n",
            "2026-12-11 12:04:00\tNVDA\t302.5\t13\n",
        ]:
            copy.write(line)
    cur.execute("SELECT count(*) FROM trades WHERE sym = 'NVDA'")
    check("copy in text", cur.fetchone()[0] == 3)

    # --- COPY IN (CSV with HEADER) ------------------------------------------
    with cur.copy(
        "COPY trades FROM STDIN WITH (FORMAT csv, HEADER true)"
    ) as copy:
        copy.write("ts,sym,px,qty\n")
        copy.write("2026-12-11 12:05:00,NVDA,303.5,14\n")
        copy.write('2026-12-11 12:06:00,"NVDA",304.5,15\n')
    cur.execute("SELECT count(*) FROM trades WHERE sym = 'NVDA'")
    check("copy in csv header", cur.fetchone()[0] == 5)

    # --- COPY OUT ------------------------------------------------------------
    seen = []
    with cur.copy("COPY trades TO STDOUT") as copy:
        for row in copy.rows():
            seen.append(row)
    text = "\n".join(
        "\t".join(str(c) for c in row) if isinstance(row, (list, tuple)) else str(row)
        for row in seen
    )
    check("copy out text", text.count("NVDA") == 5, f"rows={len(seen)}")

    # --- COPY error recovery (all-or-nothing, as PostgreSQL: a bad row
    # leaves no row of that COPY behind)
    try:
        with cur.copy("COPY trades FROM STDIN") as copy:
            copy.write("2026-12-11 12:07:00\tBAD\t1.0\t1\n")
            copy.write("2026-12-11 12:08:00\tBAD\t1.0\tnot-a-number\n")
            copy.write("2026-12-11 12:09:00\tBAD\t1.0\t3\n")
        check("copy bad row raises", False)
    except psycopg.Error:
        check("copy bad row raises", True)
    cur.execute("SELECT count(*) FROM trades WHERE sym = 'BAD'")
    check("copy bad row loads nothing", cur.fetchone()[0] == 0)
    cur.execute("SELECT count(*) FROM trades WHERE sym = 'NVDA'")
    check("connection usable after copy error", cur.fetchone()[0] == 5)

    # --- time-series extensions ------------------------------------------
    cur.execute(
        "SELECT ts, sym, avg(px) FROM trades SAMPLE BY 1h ORDER BY ts, sym"
    )
    rows = cur.fetchall()
    check("sample by rows", len(rows) >= 3, f"rows={rows}")

    cur.execute(
        "SELECT sym, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym"
    )
    rows = cur.fetchall()
    check("latest on", ("AAPL", 10) in rows, f"rows={rows}")

    cur.execute(
        "SELECT t.sym, q.px FROM trades t ASOF JOIN quotes q "
        "ON (t.sym = q.sym) ORDER BY t.ts, t.sym LIMIT 2"
    )
    rows = cur.fetchall()
    check("asof join", rows[0] == ("AAPL", 190.0), f"rows={rows}")

    # --- Grafana-shaped query --------------------------------------------
    cur.execute(
        'SELECT floor(extract(epoch from ts)/60)*60 AS "time", avg(px) AS "avg" '
        "FROM trades "
        "WHERE ts BETWEEN '2026-12-11T10:00:00Z' AND '2026-12-11T11:00:00Z' "
        'GROUP BY 1 ORDER BY 1'
    )
    rows = cur.fetchall()
    check("grafana epoch buckets", len(rows) == 3, f"rows={rows}")
    check("grafana avg", abs(rows[0][1] - 191.75) < 1e-9, f"rows={rows}")

    # --- session state ----------------------------------------------------
    cur.execute("SET application_name = 'psycopg-check'")
    cur.execute("SHOW application_name")
    _show_val = cur.fetchone()[0]
    check("set/show", _show_val == "psycopg-check", f"got={_show_val!r}")
    cur.execute("SELECT version()")
    check("version()", "16.0" in cur.fetchone()[0])
    cur.execute("SELECT current_database(), current_user")
    check("conninfo pieces", cur.fetchone() == ("esuyo", "esuyo"))

    # --- catalogs ---------------------------------------------------------
    cur.execute(
        "SELECT relname FROM pg_class WHERE relname = 'trades'"
    )
    check("pg_class", cur.fetchone() is not None)
    cur.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_name = 'trades'"
    )
    check("information_schema.tables", cur.fetchone() is not None)

    # --- error recovery ---------------------------------------------------
    try:
        cur.execute("SELECT * FROM no_such_table")
        check("undefined table raises", False)
    except psycopg.errors.UndefinedTable as e:
        check("undefined table raises", e.sqlstate == "42P01", f"sqlstate={e.sqlstate}")
    cur.execute("SELECT 1")
    check("connection usable after error", cur.fetchone()[0] == 1)

    # --- transactions: commit persists, rollback discards the staged write ---
    conn.autocommit = False
    cur.execute(
        "INSERT INTO trades VALUES ('2026-12-11 13:00:00', 'AMD', 10.0, 2)"
    )
    conn.commit()
    cur.execute("SELECT count(*) FROM trades WHERE sym = 'AMD'")
    check("tx commit persists", cur.fetchone()[0] == 1)

    cur.execute(
        "INSERT INTO trades VALUES ('2026-12-11 13:05:00', 'INTC', 20.0, 3)"
    )
    conn.rollback()
    cur.execute("SELECT count(*) FROM trades WHERE sym = 'INTC'")
    check(
        "tx rollback discards the write",
        cur.fetchone()[0] == 0,
    )
    conn.commit()  # end tx before toggling autocommit (psycopg rule)
    conn.autocommit = True

    # --- INSERT ... RETURNING ---------------------------------------------
    cur.execute(
        "INSERT INTO trades VALUES ('2026-12-11 14:00:00', 'RET', 1.5, 9) RETURNING *"
    )
    row = cur.fetchone()
    check("insert returning *", row is not None and row[1] == "RET" and row[3] == 9,
          f"row={row}")
    cur.execute(
        "INSERT INTO trades (ts, sym, qty) VALUES (%s, %s, %s) RETURNING qty, sym",
        ("2026-12-11 14:01:00", "RET2", 3),
    )
    check("insert returning cols", cur.fetchone() == (3, "RET2"))

    # --- Grafana interval shapes (older macro expansions) ------------------
    cur.execute("SELECT date_part('epoch', interval '1 hour')")
    check("date_part epoch interval", cur.fetchone()[0] == 3600.0)
    cur.execute(
        "SELECT floor(extract(epoch from ts)/extract(epoch from interval '60 seconds'))"
        "*extract(epoch from interval '60 seconds') AS t, avg(px) FROM trades "
        "GROUP BY 1 ORDER BY 1 LIMIT 1"
    )
    check("grafana interval-epoch buckets", cur.fetchone() is not None)
    cur.execute("SELECT count(*) FROM trades WHERE ts >= now() - interval '1 day'")
    check("now() - interval executes", cur.fetchone() is not None)
    cur.execute("SELECT ts + interval '1 hour' FROM trades LIMIT 1")
    check("ts + interval executes", cur.fetchone()[0] is not None)

    # --- pipeline mode -------------------------------------------------------
    cur.execute("DROP TABLE IF EXISTS pipe_t")
    cur.execute("CREATE TABLE pipe_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
    with conn.pipeline():
        for i in range(5):
            cur.execute(
                "INSERT INTO pipe_t VALUES (%s, %s, %s, %s)",
                (f"2026-12-11 10:0{i}:00", "PIPE", 100.0 + i, i),
            )
        cur.execute("SELECT count(*) FROM pipe_t WHERE sym='PIPE'")
        n = cur.fetchone()[0]
    check("pipeline insert+select", n == 5, f"n={n}")

    try:
        with conn.pipeline():
            cur.execute(
                "INSERT INTO pipe_t VALUES ('2026-12-11 11:00:00','PIPE',1.0,1)"
            )
            cur.execute("SELECT * FROM no_such_table_xyz")
            cur.execute(
                "INSERT INTO pipe_t VALUES ('2026-12-11 11:01:00','PIPE',2.0,2)"
            )
        check("pipeline error raises", False)
    except psycopg.Error:
        check("pipeline error raises", True)
    cur.execute("SELECT count(*) FROM pipe_t WHERE sym='PIPE'")
    # Pipeline error semantics: the prefix before the error committed,
    # the statement after the error was discarded (total 5 + 1).
    check("pipeline prefix committed only (6)", cur.fetchone()[0] == 6)

    # --- failed transaction (25P02) + savepoint recovery --------------------
    conn.autocommit = False
    cur.execute("SAVEPOINT s1")
    cur.execute("INSERT INTO pipe_t VALUES ('2026-12-11 12:00:00','TXSP',1.0,1)")
    try:
        cur.execute("SELECT * FROM no_such_table_xyz")
    except psycopg.Error:
        pass
    try:
        cur.execute("SELECT 1")
        check("failed tx 25P02 gate", False, "query succeeded inside failed tx")
    except psycopg.Error as e:
        check("failed tx 25P02 gate", e.sqlstate == "25P02", f"sqlstate={e.sqlstate}")
    cur.execute("ROLLBACK TO SAVEPOINT s1")
    cur.execute("SELECT 1")
    check("usable after rollback to savepoint", cur.fetchone()[0] == 1)
    cur.execute("RELEASE SAVEPOINT s1")
    conn.commit()
    conn.autocommit = True

    # --- server-side cursors: DECLARE works inside a transaction block ---
    # psycopg's conn.cursor(name=...) issues DECLARE ... CURSOR FOR ...; in
    # autocommit mode PostgreSQL refuses it with 25P01, and so do we.
    try:
        with conn.cursor(name="srv") as scur:
            scur.execute("SELECT qty FROM trades ORDER BY ts")
            scur.fetchone()
        check("DECLARE outside a transaction rejected 25P01", False)
    except psycopg.errors.NoActiveSqlTransaction as e:
        check(
            "DECLARE outside a transaction rejected 25P01",
            e.sqlstate == "25P01",
            f"sqlstate={e.sqlstate}",
        )
    conn.autocommit = False
    with conn.cursor(name="srv_tx") as scur:
        scur.execute("SELECT qty FROM trades ORDER BY ts")
        first = scur.fetchone()
        rest = scur.fetchmany(2)
    check("named cursor inside a transaction", first[0] == 100 and len(rest) >= 1)
    conn.commit()
    conn.autocommit = True
    cur.execute("SELECT qty FROM trades ORDER BY ts LIMIT 1")
    check("client cursor after DECLARE error", cur.fetchone()[0] == 100)

    # Identifier quoting sanity (sql.Identifier) flows through extended.
    cur.execute(
        sql.SQL("SELECT {} FROM {} WHERE sym = %s ORDER BY ts LIMIT 1").format(
            sql.Identifier("px"), sql.Identifier("trades")
        ),
        ("AAPL",),
    )
    check("quoted identifiers", cur.fetchone()[0] == 191.5)

    conn.close()
    print("ALL PSYCOPG CHECKS PASSED")


if __name__ == "__main__":
    main()
