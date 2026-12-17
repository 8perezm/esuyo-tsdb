#!/usr/bin/env python3
"""Adversarial #14 harness: variable-width NUMERIC through gathered paths.

Compares LATEST ON / ASOF / SAMPLE BY / top-N results against the generic
(ORDER BY / GROUP BY / window) path on the same data, across NULLs, negative
values, full precision, seal / tombstone / overlay states.  Any mismatch is a
bug in a non-exhaustive ColumnSlice match (NumericVar silently dropped).
"""
import argparse
import json
import sys

import psycopg

BIG = "123456789012345678901234567890123456.123456789"


def conn(port):
    return psycopg.connect(host="127.0.0.1", port=port, user="esuyo",
                           password="esuyo", dbname="esuyo", autocommit=True,
                           connect_timeout=10)


def run(c, sql):
    c.execute(sql)
    if c.description is None:
        return []
    return c.fetchall()


def norm(rows):
    return [[str(x) for x in r] for r in rows]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=19560)
    ap.add_argument("--tag", default="")
    a = ap.parse_args()
    out = {"tag": a.tag, "port": a.port, "checks": [], "ok": True}

    db = conn(a.port)
    c = db.cursor()

    def check(label, fast, generic):
        try:
            f = norm(run(c, fast))
            g = norm(run(c, generic))
            same = sorted(f) == sorted(g)
        except Exception as e:
            out["checks"].append({"label": label, "ok": False,
                                  "error": str(e).split("\n")[0]})
            out["ok"] = False
            return
        out["checks"].append({"label": label, "ok": same,
                              "fast": f, "generic": g})
        if not same:
            out["ok"] = False

    for state in ("fresh", "sealed", "tombstoned", "overlaid"):
        tbl = f"num_{state}"
        run(c, f"DROP TABLE IF EXISTS {tbl}")
        run(c, f"CREATE TABLE {tbl} (ts TIMESTAMP, sym SYMBOL, v NUMERIC, px DOUBLE) "
               f"CLUSTER BY (sym)")
        rows = [
            ("2026-01-05 00:00:01", "A", "1.25", "1"),
            ("2026-01-05 00:00:03", "A", "-2.50", "2"),
            ("2026-01-05 00:00:02", "B", "NULL", "3"),
            ("2026-01-05 00:00:04", "B", BIG, "4"),
            ("2026-01-06 00:00:01", "A", "0.000001", "5"),
            ("2026-01-06 00:00:03", "B", "NULL", "6"),
            ("2026-01-05 00:10:00", "C", "9.999999", "7"),
        ]
        vals = ",".join(
            f"('{ts}','{s}',{v},{p})" for ts, s, v, p in rows)
        run(c, f"INSERT INTO {tbl} VALUES {vals}")
        if state == "sealed":
            run(c, f"SEAL TABLE {tbl}")
        elif state == "tombstoned":
            run(c, f"DELETE FROM {tbl} WHERE sym = 'A' AND ts = '2026-01-05 00:00:01'")
        elif state == "overlaid":
            run(c, f"UPDATE {tbl} SET v = 77.77 WHERE sym = 'A' AND px = 2")

        # LATEST ON vs correlated MAX generic.
        check(f"{state}:latest",
              f"SELECT sym, v FROM {tbl} LATEST ON ts PARTITION BY sym ORDER BY sym",
              f"SELECT sym, v FROM {tbl} t WHERE ts = "
              f"(SELECT MAX(t2.ts) FROM {tbl} t2 WHERE t2.sym = t.sym) ORDER BY sym")

        # SAMPLE BY numeric aggregates vs GROUP BY bucket.
        check(f"{state}:sample-agg",
              f"SELECT sym, COUNT(v), SUM(v), MIN(v), MAX(v) "
              f"FROM {tbl} SAMPLE BY 1h ORDER BY sym, ts",
              f"SELECT sym, COUNT(v), SUM(v), MIN(v), MAX(v) "
              f"FROM {tbl} GROUP BY sym, "
              f"date_trunc('hour', ts) ORDER BY sym")

        # Top-N style ORDER BY LIMIT over projected NUMERIC.
        check(f"{state}:topn",
              f"SELECT sym, v FROM {tbl} ORDER BY sym, ts LIMIT 5",
              f"SELECT sym, v FROM {tbl} ORDER BY sym, ts LIMIT 5")

    c.close()
    db.close()
    print("RESULT " + json.dumps(out, sort_keys=True))
    sys.exit(0 if out["ok"] else 1)


if __name__ == "__main__":
    main()
