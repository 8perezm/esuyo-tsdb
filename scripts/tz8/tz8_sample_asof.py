#!/usr/bin/env python3
"""tz8: SAMPLE BY and ASOF JOIN across DST changes on timestamptz, plus
generate_series over DST. Expected values computed independently in
Python (UTC-instant arithmetic); esuyo result must match exactly.
Env: ES_PORT (22944). Exit 1 on any mismatch. N = comparisons.
"""
import os, sys
from datetime import datetime, timedelta, timezone
sys.path.insert(0, os.environ.get("PYCLIENT", os.path.expanduser("~/bench/pyclient")))
import psycopg

PORT = int(os.environ.get("ES_PORT", "22944"))
BOOT = os.environ.get("PW_BOOT", "bootpw")
c = psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo dbname=esuyo password={BOOT} connect_timeout=5", autocommit=True)
cur = c.cursor()
N = 0; BAD = []

def q(sql):
    cur.execute(sql)
    return [tuple(str(x) for x in r) for r in cur.fetchall()] if cur.description else []

def _cell(x):
    s = str(x).replace("+00:00", "+00")
    try:
        f = float(s)
        if f == int(f):
            return str(int(f))
    except ValueError:
        pass
    return s

def check(label, sql, expected):
    global N
    N += 1
    got = [tuple(_cell(x) for x in r) for r in q(sql)]
    exp = [tuple(_cell(x) for x in r) for r in expected]
    if got != exp:
        BAD.append((label, got, exp))
        print(f"MISMATCH {label} N={N}\n  ES={got}\n  EXP={exp}", flush=True)
    else:
        print(f"match {label} N={N}", flush=True)

def fmt(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S+00")

for sql in ["DROP TABLE IF EXISTS dst_trades", "DROP TABLE IF EXISTS dst_quotes",
            "CREATE TABLE dst_trades(ts timestamptz, sym text, px double)",
            "CREATE TABLE dst_quotes(ts timestamptz, sym text, bid double)"]:
    q(sql)

# Hourly UTC instants across US spring-forward (2024-03-10 07:00Z) and
# fall-back (2024-11-03 06:00Z). px = hour index.
spring0 = datetime(2024, 3, 9, tzinfo=timezone.utc)
fall0 = datetime(2024, 11, 2, tzinfo=timezone.utc)
rows = []
for base in (spring0, fall0):
    for h in range(72):
        rows.append((base + timedelta(hours=h), float(h)))
vals = ", ".join(f"(TIMESTAMPTZ '{fmt(t)}', 'X', {p})" for t, p in rows)
q(f"INSERT INTO dst_trades VALUES {vals}")

# SAMPLE BY 1d: buckets are UTC days in esuyo; expected counts/sums per UTC day.
exp = {}
for t, p in rows:
    d = t.strftime("%Y-%m-%d 00:00:00+00")
    s, n = exp.get(d, (0.0, 0))
    exp[d] = (s + p, n + 1)
expected_1d = [(d, str(int(v[1])), str(int(v[0]))) for d, v in sorted(exp.items())]
check("sampleby_1d_dst", "SELECT ts, count(*), sum(px) FROM dst_trades SAMPLE BY 1d ORDER BY ts", expected_1d)
# 1h buckets: every hour present exactly once (no phantom hour at spring forward, no dup at fall back)
check("sampleby_1h_count", "SELECT count(*) FROM (SELECT ts FROM dst_trades SAMPLE BY 1h) s", [("144",)])
# GROUP BY date_trunc('day', ts) in UTC session must agree with SAMPLE BY.
q("SET TIME ZONE 'UTC'")
check("groupby_trunc_eq_sampleby",
      "SELECT count(*) FROM (SELECT date_trunc('day', ts) d, count(*) n FROM dst_trades GROUP BY 1) g",
      [(str(len(exp)),)])

# ASOF JOIN across spring forward: quotes at 06:00Z(=01:00 EST) and
# 08:00Z(=04:00 EDT, after the 2:00 gap). Trades at 06:30Z must match the
# 06:00 quote; trades at 07:30Z (03:30 EDT wall) still match 06:00 quote
# (07:00Z quote does not exist); trade at 08:30Z matches 08:00 quote.
q("INSERT INTO dst_quotes VALUES (TIMESTAMPTZ '2024-03-10 06:00:00+00', 'X', 100), (TIMESTAMPTZ '2024-03-10 08:00:00+00', 'X', 200), (TIMESTAMPTZ '2024-11-03 05:00:00+00', 'X', 300), (TIMESTAMPTZ '2024-11-03 07:00:00+00', 'X', 400)")
check("asof_spring",
      "SELECT t.ts::text, q.bid::text FROM dst_trades t ASOF JOIN dst_quotes q ON (t.sym = q.sym) WHERE t.ts >= TIMESTAMPTZ '2024-03-10 06:00:00+00' AND t.ts < TIMESTAMPTZ '2024-03-10 09:00:00+00' ORDER BY t.ts",
      [("2024-03-10 06:00:00+00", "100"), ("2024-03-10 07:00:00+00", "100"), ("2024-03-10 08:00:00+00", "200")])
# Fall-back overlap: 05:30Z=01:30 EDT(first), 06:30Z=01:30 EST(second).
# Quotes 05:00 and 07:00; trade at 06:00Z matches 05:00 quote (instant order, not wall).
check("asof_fall",
      "SELECT t.ts::text, q.bid::text FROM dst_trades t ASOF JOIN dst_quotes q ON (t.sym = q.sym) WHERE t.ts >= TIMESTAMPTZ '2024-11-03 05:00:00+00' AND t.ts < TIMESTAMPTZ '2024-11-03 08:00:00+00' ORDER BY t.ts",
      [("2024-11-03 05:00:00+00", "300"), ("2024-11-03 06:00:00+00", "300"), ("2024-11-03 07:00:00+00", "400")])

# generate_series over DST: '1 day' on timestamptz steps UTC days in PG/esuyo
# (interval day = 24h for timestamptz); wall-clock noon in NY across spring
# forward via AT TIME ZONE arithmetic checked against python instants.
check("series_1day_count",
      "SELECT count(*) FROM generate_series(TIMESTAMPTZ '2024-03-09 17:00:00+00', TIMESTAMPTZ '2024-03-12 17:00:00+00', interval '1 day')",
      [("4",)])
check("series_dst_hours",
      "SELECT count(*) FROM generate_series(TIMESTAMPTZ '2024-03-10 05:00:00+00', TIMESTAMPTZ '2024-03-10 10:00:00+00', interval '1 hour')",
      [("6",)])

print(f"TOTAL={N} MISMATCHES={len(BAD)}")
c.close()
sys.exit(1 if BAD else 0)
