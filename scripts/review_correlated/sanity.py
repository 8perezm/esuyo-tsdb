"""Sanity-check the expectations encoded in tests/sql_correlated.rs against PG18.

The Rust tests compute expected values with an independent brute-force model
over TRADES/QUOTES.  This script rebuilds the same constants in Python, runs
the very same SQL against PostgreSQL 18 (and esuyo, for information), and
checks PG against the Python model.  A mismatch here means the *test
expectation* is wrong, not the engine.
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import psycopg

PG = "host=127.0.0.1 port=19900 dbname=postgres user=miguel"
ES = "host=127.0.0.1 port=19910 dbname=esuyo user=esuyo"

TRADES = [
    (1, "2024-01-01 09:00:00", "AAPL", 5, 50.0),
    (2, "2024-01-01 10:00:00", "AAPL", 1, 150.0),
    (3, "2024-01-01 11:00:00", "MSFT", 9, 10.0),
    (4, "2024-01-01 12:00:00", "GOOG", 3, 5.0),
    (5, "2024-01-01 13:00:00", None, 7, 500.0),
    (6, "2024-01-01 08:00:00", "MSFT", None, None),
]
QUOTES = [
    ("2024-01-01 08:30:00", "AAPL", 99.0),
    ("2024-01-01 09:30:00", "AAPL", 101.0),
    ("2024-01-01 12:30:00", "AAPL", 120.0),
    ("2024-01-01 09:00:00", "MSFT", 10.0),
    ("2024-01-01 09:45:00", "MSFT", 20.0),
    ("2024-01-01 09:15:00", None, 999.0),
]
LEVELS = [("AAPL", 10), ("AAPL", 30), ("MSFT", 5)]


def n(v):
    return "NULL" if v is None else (v if isinstance(v, str) else str(v))


def qs(v):
    return "NULL" if v is None else "'" + v + "'"


def setup(cur, pg: bool):
    stmts = [
        "DROP VIEW IF EXISTS vv", "DROP VIEW IF EXISTS ov", "DROP VIEW IF EXISTS iv",
        "DROP TABLE IF EXISTS o", "DROP TABLE IF EXISTS trades",
        "DROP TABLE IF EXISTS quotes", "DROP TABLE IF EXISTS levels",
        "DROP TABLE IF EXISTS o2", "DROP TABLE IF EXISTS i2",
        "DROP TABLE IF EXISTS o3", "DROP TABLE IF EXISTS i3",
        "DROP TABLE IF EXISTS kq", "DROP TABLE IF EXISTS tzq", "DROP TABLE IF EXISTS aa",
        "CREATE TABLE trades (id BIGINT, ts TIMESTAMP, sym TEXT, qty BIGINT, px DOUBLE PRECISION)",
        "CREATE TABLE quotes (ts TIMESTAMP, sym TEXT, bid DOUBLE PRECISION)",
        "CREATE TABLE levels (sym TEXT, lvl BIGINT)",
        "CREATE TABLE o (id BIGINT, qty BIGINT)",
        "CREATE TABLE o2 (id BIGINT, k TEXT)", "CREATE TABLE i2 (k TEXT, v DOUBLE PRECISION)",
        "CREATE TABLE o3 (id BIGINT, k TEXT, x BIGINT)", "CREATE TABLE i3 (k TEXT, y BIGINT)",
        "CREATE TABLE kq (id BIGINT PRIMARY KEY, sym TEXT, bid DOUBLE PRECISION)",
        "CREATE TABLE tzq (sym TEXT, at TIMESTAMPTZ, bid DOUBLE PRECISION)",
    ]
    if pg:
        stmts.append("CREATE TABLE aa (id BIGINT, vals TEXT[], qty BIGINT)")
    else:
        stmts.append("CREATE TABLE aa (id BIGINT, vals TEXT, qty BIGINT)")
    for s in stmts:
        cur.execute(s)
    for row in [(1, 5), (2, None), (3, 9)]:
        cur.execute(f"INSERT INTO o VALUES ({row[0]}, {n(row[1])})")
    for t in TRADES:
        cur.execute(f"INSERT INTO trades VALUES ({t[0]}, '{t[1]}', {qs(t[2])}, {n(t[3])}, {n(t[4])})")
    for q in QUOTES:
        cur.execute(f"INSERT INTO quotes VALUES ('{q[0]}', {qs(q[1])}, {q[2]})")
    for s, l in LEVELS:
        cur.execute(f"INSERT INTO levels VALUES ('{s}', {l})")
    for row in [(1, "A"), (2, "B"), (3, "C")]:
        cur.execute(f"INSERT INTO o2 VALUES ({row[0]}, '{row[1]}')")
    for row in [("A", 10), ("C", 20), ("C", 30), (None, 40)]:
        cur.execute(f"INSERT INTO i2 VALUES ({qs(row[0])}, {row[1]})")
    outer3 = [(1, "A", 10), (2, "A", 99), (3, "A", None), (4, "B", 10), (5, None, 10)]
    inner3 = [("A", 10), ("A", 20), ("A", None), ("B", None), ("B", 30)]
    for row in outer3:
        cur.execute(f"INSERT INTO o3 VALUES ({row[0]}, {qs(row[1])}, {n(row[2])})")
    for row in inner3:
        cur.execute(f"INSERT INTO i3 VALUES ({qs(row[0])}, {n(row[1])})")
    cur.execute("INSERT INTO kq VALUES (1, 'AAPL', 42), (2, 'MSFT', 7)")
    cur.execute("INSERT INTO tzq VALUES ('AAPL', '2024-01-01 09:30:00+00', 11), "
                "('AAPL', '2024-01-01 10:30:00+00', 22)")
    if pg:
        for row in [(1, "{a,c}", 5), (2, "{}", 5), (3, "{x,NULL}", 5)]:
            cur.execute(f"INSERT INTO aa VALUES ({row[0]}, '{row[1]}'::text[], {row[2]})")
    else:
        for row in [(1, "{a,c}", 5), (2, "{}", 5), (3, "{x,NULL}", 5)]:
            cur.execute(f"INSERT INTO aa VALUES ({row[0]}, '{row[1]}', {row[2]})")


def run(cur, sql):
    try:
        cur.execute(sql)
        if cur.description is None:
            return [], None
        return [tuple(r) for r in cur.fetchall()], None
    except Exception as e:
        return [], getattr(e, "sqlstate", None)


# --- independent Python models (mirror the Rust tests) ----------------------
def latest(t):
    sym = t[2]
    if sym is None:
        return None
    q = [x for x in QUOTES if x[1] == sym]
    return max((x[2] for x in q), default=None) if q else None


def asof(t, strict=False):
    sym = t[2]
    if sym is None:
        return None
    q = [x for x in QUOTES if x[1] == sym and
         (x[0] < t[1] if strict else x[0] <= t[1])]
    return max((x[2] for x in q), default=None) if q else None


def rev_asof(t, strict=False):
    sym = t[2]
    if sym is None:
        return None
    q = [x for x in QUOTES if x[1] == sym and
         (x[0] > t[1] if strict else x[0] >= t[1])]
    return min((x[2] for x in q), default=None) if q else None


def tri_cmp(op, l, r):
    if l is None or r is None:
        return None
    return {"=": l == r, "<>": l != r, ">": l > r,
            ">=": l >= r, "<": l < r, "<=": l <= r}[op]


def tri_any(op, l, elems):
    if not elems:
        return False
    null = False
    for e in elems:
        r = tri_cmp(op, l, e)
        if r is True:
            return True
        if r is None:
            null = True
    return None if null else False


def tri_all(op, l, elems):
    if not elems:
        return True
    null = False
    for e in elems:
        r = tri_cmp(op, l, e)
        if r is False:
            return False
        if r is None:
            null = True
    return None if null else True


def canon(row):
    out = []
    for v in row:
        if isinstance(v, Decimal):
            out.append(float(v))
        elif isinstance(v, datetime):
            out.append(v.isoformat(sep=" "))
        else:
            out.append(v)
    return tuple(out)


def check(label, sql, expected, ordered=True, cur=None):
    rows, err = run(cur, sql)
    if err:
        print(f"FAIL {label}: PG error {err}: {sql}")
        return False
    got = [canon(r) for r in rows]
    exp = [canon(r) for r in expected] if expected is not None else None
    ok = got == exp if ordered else (sorted(got, key=repr) == sorted(exp, key=repr))
    if not ok:
        print(f"FAIL {label}: PG {got} != expected {exp}\n     {sql}")
    return ok


def main():
    pgc = psycopg.connect(PG, autocommit=True).cursor()
    esc = psycopg.connect(ES, autocommit=True).cursor()
    setup(pgc, True); setup(esc, False)
    total = passed = 0

    def C(*a, **kw):
        nonlocal total, passed
        total += 1
        passed += check(*a, cur=pgc, **kw)

    # scalar_limit1_latest_and_asof_match_model
    for suffix, fn in [
        ("ORDER BY q.ts DESC LIMIT 1", latest),
        ("AND q.ts <= t.ts ORDER BY q.ts DESC LIMIT 1", lambda t: asof(t)),
        ("AND q.ts < t.ts ORDER BY q.ts DESC LIMIT 1", lambda t: asof(t, True)),
    ]:
        C("limit1 " + suffix, f"SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym {suffix}) FROM trades t ORDER BY t.id",
          [(t[0], fn(t)) for t in TRADES])
    C("limit1 where", "SELECT t.id FROM trades t WHERE (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.ts <= t.ts ORDER BY q.ts DESC LIMIT 1) > 100.0 ORDER BY t.id",
      [(t[0],) for t in TRADES if (asof(t) or 0) > 100.0])
    C("limit1 order by", "SELECT t.id FROM trades t ORDER BY (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.ts <= t.ts ORDER BY q.ts DESC LIMIT 1) DESC NULLS LAST, t.id",
      [(t[0],) for t in sorted(TRADES, key=lambda t: (-(asof(t) or -1e9), t[0]))])
    C("derived outer", "SELECT d.id, (SELECT q.bid FROM quotes q WHERE q.sym = d.sym AND q.ts <= d.ts ORDER BY q.ts DESC LIMIT 1) FROM (SELECT id, ts, sym FROM trades) d ORDER BY d.id",
      [(t[0], asof(t)) for t in TRADES])

    # exists_mixed_correlation
    def ex_gt(t):
        return t[2] is not None and t[4] is not None and any(
            q[1] == t[2] and q[2] > t[4] for q in QUOTES)
    C("exists mixed gt", "SELECT t.id FROM trades t WHERE EXISTS (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.bid > t.px) ORDER BY t.id",
      [(t[0],) for t in TRADES if ex_gt(t)])
    C("not exists mixed projection", "SELECT t.id, NOT EXISTS (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.bid > t.px) FROM trades t ORDER BY t.id",
      [(t[0], not ex_gt(t)) for t in TRADES])

    # lateral_derived_tables_match_model (PG unique ORDER BY is on t.id,s.bid)
    fan = []
    for t in TRADES:
        if t[2] is None:
            continue
        for q in QUOTES:
            if q[1] == t[2] and q[2] > 100.0:
                fan.append((t[0], q[2]))
    fan.sort(key=lambda x: (x[0], x[1]))
    C("lateral fanout", "SELECT t.id, s.bid FROM trades t, LATERAL (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.bid > 100.0) s ORDER BY t.id, s.bid", fan)
    C("lateral left agg", "SELECT t.id, s.mb FROM trades t LEFT JOIN LATERAL (SELECT max(q.bid) AS mb FROM quotes q WHERE q.sym = t.sym) s ON true ORDER BY t.id",
      [(t[0], latest(t)) for t in TRADES])
    join_lat = []
    for t in TRADES:
        if t[2] is not None and t[4] is not None:
            for q in QUOTES:
                if q[1] == t[2] and q[2] > t[4]:
                    join_lat.append((t[0], q[2]))
    join_lat.sort(key=lambda x: (x[0], x[1]))
    C("lateral join on", "SELECT t.id, s.bid FROM trades t JOIN LATERAL (SELECT q.bid FROM quotes q WHERE q.sym = t.sym) s ON s.bid > t.px ORDER BY t.id, s.bid", join_lat)
    lat2 = []
    for t in TRADES:
        if t[2] is not None:
            qs_ = [q for q in QUOTES if q[1] == t[2]]
            qs_.sort(key=lambda q: q[0], reverse=True)
            for q in qs_[:2]:
                lat2.append((t[0], q[2]))
    lat2.sort(key=lambda x: (x[0], x[1]))
    C("lateral limit2", "SELECT t.id, s.bid FROM trades t, LATERAL (SELECT q.bid FROM quotes q WHERE q.sym = t.sym ORDER BY q.ts DESC LIMIT 2) s ORDER BY t.id, s.bid", lat2)
    C("lateral uncorrelated count", "SELECT count(*) FROM trades t, LATERAL (SELECT q.bid FROM quotes q) s", [(len(TRADES) * len(QUOTES),)])

    # having_and_join_on_correlated
    C("having corr", "SELECT t.sym, count(*) FROM trades t GROUP BY t.sym HAVING (SELECT max(q.bid) FROM quotes q WHERE q.sym = t.sym) > 100.0 ORDER BY t.sym",
      [("AAPL", 2)])
    exp_join = []
    for t in TRADES:
        if t[2] is None:
            continue
        mx = max([l for s, l in LEVELS if s == t[2]], default=None)
        if mx is None:
            continue
        for q in QUOTES:
            if q[1] == t[2] and q[2] > mx:
                exp_join.append((t[0], q[2]))
    exp_join.sort(key=lambda x: (x[0], x[1]))
    C("join on corr", "SELECT t.id, q.bid FROM trades t JOIN quotes q ON q.sym = t.sym AND q.bid > (SELECT max(l.lvl) FROM levels l WHERE l.sym = t.sym) ORDER BY t.id, q.bid", exp_join)

    # any_all_array_literals_all_operators: 96 checks
    sets = [("ARRAY[3, 9]", [3, 9]), ("ARRAY[3, NULL]", [3, None]),
            ("ARRAY[]::bigint[]", []), ("ARRAY[NULL]::bigint[]", [None])]
    for arr, elems in sets:
        for op in ["=", "<>", ">", ">=", "<", "<="]:
            for quant, fn in [("ANY", tri_any), ("ALL", tri_all)]:
                C(f"array {op} {quant} {arr}",
                  f"SELECT o.id, o.qty {op} {quant}({arr}) FROM o ORDER BY o.id",
                  [(i, fn(op, qty, elems)) for i, qty in [(1, 5), (2, None), (3, 9)]])

    # any_all_array_column (PG text[] column)
    C("array column ANY", "SELECT a.id, 'b' > ANY (a.vals) FROM aa a ORDER BY a.id",
      [(1, True), (2, False), (3, None)])
    C("array column ALL where", "SELECT a.id FROM aa a WHERE 'b' <= ALL (a.vals) ORDER BY a.id", [(2,)])

    # scalar_no_limit_cardinality
    C("scalar no limit 0/1", "SELECT o.id, (SELECT i.v FROM i2 i WHERE i.k = o.k) FROM o2 o WHERE o.k IN ('A','B') ORDER BY o.id",
      [(1, 10.0), (2, None)])
    _, st = run(pgc, "SELECT o.id, (SELECT i.v FROM i2 i WHERE i.k = o.k) FROM o2 o WHERE o.id = 3")
    total += 1
    if st == "21000":
        passed += 1
    else:
        print(f"FAIL cardinality SQLSTATE: expected 21000, got {st}")
    C("scalar no limit where filter", "SELECT o.id FROM o2 o WHERE (SELECT i.v FROM i2 i WHERE i.k = o.k AND i.v > 25) = 30 ORDER BY o.id", [(3,)])

    # exists_mixed_not_eq
    def ex_ne(t):
        return t[2] is not None and t[4] is not None and any(
            q[1] == t[2] and q[2] != t[4] for q in QUOTES)
    C("exists <>", "SELECT t.id FROM trades t WHERE EXISTS (SELECT 1 FROM quotes q WHERE q.sym = t.sym AND q.bid <> t.px) ORDER BY t.id",
      [(t[0],) for t in TRADES if ex_ne(t)])
    C("exists <> no key", "SELECT t.id FROM trades t WHERE EXISTS (SELECT 1 FROM quotes q WHERE q.bid <> t.px) ORDER BY t.id",
      [(t[0],) for t in TRADES if t[4] is not None and any(q[2] != t[4] for q in QUOTES)])

    # reverse_asof_limit1
    C("rev asof", "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.ts >= t.ts ORDER BY q.ts ASC LIMIT 1) FROM trades t ORDER BY t.id",
      [(t[0], rev_asof(t)) for t in TRADES])
    C("rev asof strict", "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.ts > t.ts ORDER BY q.ts ASC LIMIT 1) FROM trades t ORDER BY t.id",
      [(t[0], rev_asof(t, True)) for t in TRADES])
    # limit_n_with_order_by: the Rust test expects the FIRST row of the
    # two-row scalar subquery. PostgreSQL instead raises 21000 for any outer
    # row whose group has 2+ rows. Record the mismatch explicitly.
    _, st = run(pgc, "SELECT t.id, (SELECT q.bid FROM quotes q WHERE q.sym = t.sym ORDER BY q.ts DESC LIMIT 2) FROM trades t ORDER BY t.id")
    total += 1
    if st == "21000":
        passed += 1
        print("NOTE test-expectation mismatch: tests/sql_correlated.rs "
              "limit_n_with_order_by expects the first of two rows; PG raises 21000")
    else:
        print(f"FAIL limit2 scalar: expected PG 21000, got {st}")

    # correlated_interactions
    C("sum over asof derived", "SELECT sum(v) FROM (SELECT (SELECT q.bid FROM quotes q WHERE q.sym = t.sym AND q.ts <= t.ts ORDER BY q.ts DESC LIMIT 1) AS v FROM trades t) s",
      [(sum(x for x in (asof(t) for t in TRADES) if x is not None),)])
    outer3 = [(1, "A", 10), (2, "A", 99), (3, "A", None), (4, "B", 10), (5, None, 10)]
    inner3 = [("A", 10), ("A", 20), ("A", None), ("B", None), ("B", 30)]
    exp_notin = []
    for id_, k, x in outer3:
        if k is None or x is None:
            elems = [y for kk, y in inner3 if k is not None and kk == k]
            r = True if not elems else None
        else:
            elems = [y for kk, y in inner3 if kk == k]
            r = tri_all("<>", x, elems)
        exp_notin.append((id_, r))
    C("correlated NOT IN 3VL", "SELECT o.id, o.x NOT IN (SELECT i.y FROM i3 i WHERE i.k = o.k) FROM o3 o ORDER BY o.id", exp_notin)
    C("keyed inner table", "SELECT t.id, (SELECT k.bid FROM kq k WHERE k.sym = t.sym) FROM trades t WHERE t.id IN (1, 3) ORDER BY t.id",
      [(1, 42.0), (3, 7.0)])
    C("timestamptz asof", "SELECT (SELECT q.bid FROM tzq q WHERE q.sym = 'AAPL' AND q.at <= TIMESTAMPTZ '2024-01-01 10:00:00+00' ORDER BY q.at DESC LIMIT 1)",
      [(11.0,)])

    print(f"\nSANITY: {passed}/{total} PG checks passed against the Rust test models")


if __name__ == "__main__":
    main()
