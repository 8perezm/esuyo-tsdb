#!/usr/bin/env python3
"""Targeted probes for surprising catalogue results (evidence gathering).

Run against the small-scale data dir. Prints actual values so the report
can classify: docs-stale-but-correct, wrong-with-minimal-repro, etc.
"""
import sys
from pathlib import Path

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent))
import run_acceptance as R  # noqa: E402

QUERIES = [
    ("right join count", "SELECT count(*) FROM symbols s RIGHT JOIN trades t "
     "ON t.sym = s.sym"),
    ("right join unmatched symbols (syms with no trades)",
     "SELECT count(*) FROM symbols s RIGHT JOIN trades t ON t.sym = s.sym "
     "WHERE t.sym IS NULL"),
    ("full join count", "SELECT count(*) FROM symbols s FULL JOIN trades t "
     "ON t.sym = s.sym"),
    ("intersect syms", "SELECT count(*) FROM (SELECT sym FROM trades "
     "INTERSECT SELECT sym FROM quotes) x"),
    ("except probe", "SELECT count(*) FROM (SELECT sym FROM trades "
     "EXCEPT SELECT sym FROM quotes) x"),
    ("correlated scalar (N04)", "SELECT sym, (SELECT max(px) FROM trades t2 "
     "WHERE t2.sym = t.sym) FROM (SELECT DISTINCT sym FROM trades) t "
     "ORDER BY sym LIMIT 3"),
    ("exists splits (M06)", "SELECT sym FROM symbols s WHERE EXISTS "
     "(SELECT 1 FROM corp_actions a WHERE a.sym = s.sym "
     "AND a.kind = 'SPLIT') ORDER BY sym"),
    ("pivot probe (N11)", "SELECT * FROM (SELECT venue, side, count(*) AS n "
     "FROM trades GROUP BY venue, side) PIVOT (sum(n) FOR side IN "
     "('BUY', 'SELL')) ORDER BY venue"),
    ("qualify probe (N09)", "SELECT ts, sym, px FROM trades QUALIFY "
     "row_number() OVER (PARTITION BY sym ORDER BY ts) = 1 "
     "ORDER BY ts LIMIT 3"),
    ("lateral probe (N13)", "SELECT sym, m FROM symbols s, LATERAL "
     "(SELECT max(px) AS m FROM trades t WHERE t.sym = s.sym) x "
     "ORDER BY sym LIMIT 3"),
    ("range frame (N08)", "SELECT ts, sum(qty) OVER (ORDER BY ts "
     "RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW) "
     "FROM trades WHERE sym = 'AAPL' ORDER BY ts LIMIT 5"),
    ("month interval (N12)", "SELECT ts + INTERVAL '1 month' FROM trades "
     "ORDER BY ts LIMIT 2"),
    ("theta self-join (M07)", "SELECT count(*) FROM trades a JOIN trades b "
     "ON a.sym = b.sym AND b.ts >= a.ts "
     "AND b.ts < a.ts + INTERVAL '1 minute' "
     "WHERE a.sym = 'AAA' AND a.ts >= '2026-03-02' AND a.ts < '2026-03-03'"),
    ("calendar range join (K02)", "SELECT c.ts, count(t.sym) FROM calendar c "
     "LEFT JOIN trades t ON t.ts >= c.ts "
     "AND t.ts < c.ts + INTERVAL '1 day' GROUP BY c.ts ORDER BY c.ts "
     "LIMIT 6"),
    ("fill-linear count tiny", None),  # special-cased below
]


def main():
    _bench = Path.home() / "bench" / "fa"
    s = R.Server(str(_bench / "bin" / "esuyo-server"),
                 str(_bench / "data" / "small"), 19810)
    s.start()
    try:
        c = psycopg.connect(s.dsn, autocommit=True)
        cur = c.cursor()
        cur.execute("DROP TABLE IF EXISTS probe_t")
        cur.execute("CREATE TABLE probe_t (ts TIMESTAMP, sym SYMBOL, "
                    "px DOUBLE, qty LONG)")
        # counts per 1m bucket for sym X: 1, gap, 2  -> LINEAR middle count?
        rows = [("2026-03-02 14:30:10", "X", 100.0, 1),
                ("2026-03-02 14:32:10", "X", 102.0, 1),
                ("2026-03-02 14:32:20", "X", 103.0, 1),
                ("2026-03-02 14:34:10", "X", 105.0, 1)]
        for r in rows:
            cur.execute("INSERT INTO probe_t VALUES (%s,%s,%s,%s)", r)
        for label, q in QUERIES:
            if q is None:
                q = ("SELECT ts, sym, avg(px), count(*) FROM probe_t "
                     "SAMPLE BY 1m FILL(LINEAR) ORDER BY ts, sym")
            try:
                cur.execute(q)
                print(f"{label}: {cur.fetchall()[:8]}")
            except Exception as e:  # noqa: BLE001
                print(f"{label}: ERR {str(e)[:220]}")
        # window-join tiny repro: prevailing semantics
        cur.execute("DROP TABLE IF EXISTS wj_q")
        cur.execute("DROP TABLE IF EXISTS wj_t")
        cur.execute("CREATE TABLE wj_q (ts TIMESTAMP, sym SYMBOL, "
                    "bid DOUBLE, ask DOUBLE)")
        cur.execute("CREATE TABLE wj_t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        for tstr, bid in [("2026-03-02 14:29:30", 99.0),
                          ("2026-03-02 14:30:00", 100.0),
                          ("2026-03-02 14:30:30", 101.0),
                          ("2026-03-02 14:31:30", 102.0),
                          ("2026-03-02 14:32:30", 103.0)]:
            cur.execute("INSERT INTO wj_q VALUES (%s,'X',%s,%s)",
                        (tstr, bid, bid + 1.0))
        cur.execute("INSERT INTO wj_t VALUES ('2026-03-02 14:31:00','X',99.0)")
        for label, q in [
            ("wj count +-60s trade@14:31:00 quotes@14:30:00,14:30:30,14:31:30,14:32:30",
             "SELECT count(q.bid), avg((q.bid+q.ask)/2), first(q.bid), "
             "last(q.bid) FROM wj_t t WINDOW JOIN wj_q q ON (t.sym=q.sym) "
             "RANGE BETWEEN 60s PRECEDING AND 60s FOLLOWING"),
            ("wj1 count same",
             "SELECT count(q.bid), avg((q.bid+q.ask)/2) FROM wj_t t "
             "WINDOW JOIN wj_q q ON (t.sym=q.sym) "
             "RANGE BETWEEN 60s PRECEDING AND 60s FOLLOWING WJ1"),
        ]:
            try:
                cur.execute(q)
                print(f"{label}: {cur.fetchall()}")
            except Exception as e:  # noqa: BLE001
                print(f"{label}: ERR {str(e)[:220]}")
        cur.execute("DROP TABLE probe_t")
        cur.execute("DROP TABLE wj_q")
        cur.execute("DROP TABLE wj_t")
    finally:
        s.stop()


if __name__ == "__main__":
    main()
