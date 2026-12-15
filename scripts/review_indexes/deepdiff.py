#!/usr/bin/env python3
"""Twin-table differential: TEXT / 3-col composite / NUMERIC on sealed+overlay data."""
import argparse
import random
import sys

from lib import (Server, q, one, try_sql, accept, sorted_rows, explain,
                 wait_index_ready)

V = []
COLS = "ts, s, txt, a, b, c, n, f, v"


def fmt(x):
    if x is None:
        return "NULL"
    if isinstance(x, str):
        return "'" + x.replace("'", "''") + "'"
    if isinstance(x, float):
        return repr(x)
    return str(x)


def insert(c, t, rows):
    tuples = ",".join("(" + ",".join(fmt(x) for x in r) + ")" for r in rows)
    accept(c, f"INSERT INTO {t} VALUES {tuples}")


def snap(c, t):
    return sorted_rows(q(c, f"SELECT {COLS} FROM {t}"))


def check(name, cond, detail=""):
    print(("[PASS] " if cond else "[FAIL] ") + name + " " + detail, flush=True)
    if not cond:
        V.append(f"{name}: {detail}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=None)
    args = ap.parse_args()
    srv = Server("deepdiff", port=args.port).wait_ready()
    c = srv.conn()
    rng = random.Random(77)

    def key(label):
        a, b = snap(c, "ti"), snap(c, "tn")
        if a != b:
            sa, sb = set(map(repr, a)), set(map(repr, b))
            check(label, False, f"lost={list(sa-sb)[:2]} extra={list(sb-sa)[:2]}")
        else:
            check(label, True, f"rows={len(a)}")

    try:
        for t in ("ti", "tn"):
            accept(c, f"CREATE TABLE {t} (ts TIMESTAMP, s SYMBOL, txt TEXT, "
                      "a LONG, b LONG, c LONG, n NUMERIC, f DOUBLE, v LONG) "
                      "CLUSTER BY (s)")
        rows = []
        for i in range(400):
            day = 1 + i % 4
            rows.append((f"2026-02-{day:02d} 00:00:{i%60:02d}",
                         f"S{i%7}", rng.choice(["foo", "bar", "baz", "FOO", "", None]),
                         rng.randint(-20, 20), rng.randint(0, 9), rng.randint(0, 9),
                         None if i % 9 == 0 else round(i + 0.25, 2),
                         rng.choice([0.0, -0.0, 2.5, 7.0]), i))
        insert(c, "ti", rows)
        insert(c, "tn", rows)
        key("seed")
        accept(c, "SEAL TABLE ti FOR DATE '2026-02-01'")
        accept(c, "SEAL TABLE tn FOR DATE '2026-02-01'")
        accept(c, "SEAL TABLE ti FOR DATE '2026-02-02'")
        accept(c, "SEAL TABLE tn FOR DATE '2026-02-02'")
        key("after seal")

        # UPDATE/DELETE overlays on sealed + active partitions.
        for t in ("ti", "tn"):
            accept(c, f"UPDATE {t} SET a = a + 1 WHERE ts < '2026-02-03' AND b = 3")
            accept(c, f"DELETE FROM {t} WHERE ts < '2026-02-03' AND c = 5")
            accept(c, f"UPDATE {t} SET txt = 'moved' WHERE txt = 'foo' AND v % 5 = 0")
            accept(c, f"INSERT INTO {t} VALUES "
                      "('2026-02-01 12:00:00','S9','foo',99,1,1,999.25,2.5,9999)")
        key("after overlays")

        for sql in ["CREATE INDEX ix_txt ON ti (txt)",
                    "CREATE INDEX ix_abc ON ti (a, b, c)",
                    "CREATE UNIQUE INDEX ix_n ON ti (n)",
                    "CREATE INDEX ix_s ON ti (s)"]:
            accept(c, sql)
        wait_index_ready(c, "SELECT v FROM ti WHERE txt = 'foo'", "ix_txt")
        wait_index_ready(c, "SELECT v FROM ti WHERE a = 9", "ix_abc")
        key("after indexes")

        probes = [
            ("txt = 'foo'", lambda r: True),
            ("txt IN ('bar', 'FOO', '')", lambda r: True),
            ("txt IS NULL", lambda r: True),
            ("a = 9", lambda r: True),
            ("a = 9 AND b = 3", lambda r: True),
            ("a = 9 AND b = 3 AND c >= 2 AND c < 7", lambda r: True),
            ("a = -20 AND b = 0", lambda r: True),
            ("n = 5.25", lambda r: True),
            ("n >= 5.25 AND n < 10.25", lambda r: True),
            ("s = 'S3'", lambda r: True),
            ("s IN ('S1', 'S6')", lambda r: True),
            ("f = -0.0", lambda r: True),
            ("ts >= '2026-02-01 00:00:00' AND ts < '2026-02-02 00:00:00' AND txt = 'bar'",
             lambda r: True),
            ("a = 9 AND b = 3 AND ts < '2026-02-03'", lambda r: True),
        ]
        for pred, _ in probes:
            ri = sorted_rows(q(c, f"SELECT {COLS} FROM ti WHERE {pred}"))
            rn = sorted_rows(q(c, f"SELECT {COLS} FROM tn WHERE {pred}"))
            check(f"probe [{pred}]", ri == rn,
                  f"idx={len(ri)} plain={len(rn)} firstdiff="
                  f"{next((x for x in set(map(repr,ri))^set(map(repr,rn))), '-')}")
            plan = explain(c, f"SELECT {COLS} FROM ti WHERE {pred}")
            if "Index Scan using" in plan:
                check(f"plan agrees [{pred}]", ri == rn)

        # More overlays after the index is ready.
        for t in ("ti", "tn"):
            accept(c, f"UPDATE {t} SET a = a + 2 WHERE v % 11 = 0")
            accept(c, f"DELETE FROM {t} WHERE txt = 'moved'")
        key("post-ready overlays")
        for pred, _ in probes[:8]:
            ri = sorted_rows(q(c, f"SELECT {COLS} FROM ti WHERE {pred}"))
            rn = sorted_rows(q(c, f"SELECT {COLS} FROM tn WHERE {pred}"))
            check(f"post-overlay probe [{pred}]", ri == rn,
                  f"idx={len(ri)} plain={len(rn)}")

        # TRUNCATE then reuse the indexes.
        for t in ("ti", "tn"):
            accept(c, f"TRUNCATE TABLE {t}")
        insert(c, "ti", rows[:20])
        insert(c, "tn", rows[:20])
        wait_index_ready(c, "SELECT v FROM ti WHERE txt = 'foo'", "ix_txt")
        key("after truncate+reinsert")
        ok, e = try_sql(c, "INSERT INTO ti VALUES "
                           "('2026-02-01 00:00:00','S1','foo',9,1,1,5.25,0.0,1)")
        check("unique after truncate", not ok and e.code == "23505", repr(e))
    except Exception as ex:
        import traceback
        tb = traceback.format_exc()
        V.append("exception: " + tb[-800:])
        print(tb, flush=True)
    finally:
        c.close()
        srv.stop()
    print(f"violations={len(V)}", flush=True)
    for v in V:
        print("  -", v, flush=True)
    return 1 if V else 0


if __name__ == "__main__":
    sys.exit(main())
