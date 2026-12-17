#!/usr/bin/env python3
"""Finance-focused adversarial probes + remaining gaps (WINDOW JOIN, LATEST numeric, DST)."""
import psycopg
import probe_all as A

PG = "host=127.0.0.1 port=19451 dbname=postgres user=miguel"
ES = "host=127.0.0.1 port=19452 dbname=esuyo user=esuyo"

def run(cur, sql, oid=False):
    try:
        cur.execute(sql)
        if cur.description is None: return ("ok", [], [])
        return ("ok", [tuple(r) for r in cur.fetchall()], [d.type_code for d in cur.description])
    except Exception as e:
        return ("err", getattr(e, "sqlstate", None), str(e).splitlines()[0][:160] if str(e) else type(e).__name__)

def show(cat, name, p, e, oids=False):
    st, det = A.compare(p, e, oids)
    print(f"{st:10s} | {cat:12s} | {name[:58]}")
    if st != "OK": print("      ", det.replace("\n", " / ")[:340])
    return st

def main():
    pgc = psycopg.connect(PG, autocommit=True); pgc.execute("SET timezone='UTC'")
    esc = psycopg.connect(ES, autocommit=True)
    pc, ec = pgc.cursor(), esc.cursor()
    ddl = [
      "DROP TABLE IF EXISTS trades", "DROP TABLE IF EXISTS quotes",
      "CREATE TABLE trades (id int, sym text, ts timestamp, price numeric(18,4), qty numeric(18,4))",
      "CREATE TABLE quotes (qid int, sym text, ts timestamp, px numeric(18,4), qty numeric(18,4))",
    ]
    for c in (pc, ec):
        for s in ddl: run(c, s)
    trades = [
      (1,'AAPL','2024-01-01 09:30:00','100.10','100'),(2,'AAPL','2024-01-01 09:31:00','100.25','200'),
      (3,'AAPL','2024-01-01 09:32:00','100.15','150'),(4,'AAPL','2024-01-01 10:15:00','101.00','300'),
      (5,'MSFT','2024-01-01 09:30:00','200.50','50'),(6,'MSFT','2024-01-01 09:45:00','201.00','80'),
      (7,'AAPL','2024-01-01 10:30:00','101.50','75'),(8,'AAPL','2024-01-01 10:45:00','102.00','60'),
    ]
    quotes = [
      (1,'AAPL','2024-01-01 09:29:00','100.00','500'),(2,'AAPL','2024-01-01 09:30:30','100.20','400'),
      (3,'AAPL','2024-01-01 09:31:30','100.30','300'),(4,'AAPL','2024-01-01 10:14:00','100.90','200'),
      (5,'MSFT','2024-01-01 09:29:30','200.25','100'),
    ]
    for c in (pc, ec):
        for r in trades:
            run(c, "INSERT INTO trades VALUES (%d,'%s','%s',%s,%s)" % (r[0],r[1],r[2],r[3],r[4]))
        for r in quotes:
            run(c, "INSERT INTO quotes VALUES (%d,'%s','%s',%s,%s)" % (r[0],r[1],r[2],r[3],r[4]))

    print("=== FINANCE: decimal / VWAP / rolling ===")
    probes = [
      ("vwap_total", "SELECT sum(price*qty)/sum(qty) FROM trades"),
      ("vwap_sym", "SELECT sym, sum(price*qty)/sum(qty) FROM trades GROUP BY sym ORDER BY sym"),
      ("vwap_round", "SELECT round(sum(price*qty)/sum(qty), 4) FROM trades"),
      ("notional", "SELECT sum(price*qty) FROM trades"),
      ("rolling_mean", "SELECT id, avg(price) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) FROM trades ORDER BY id"),
      ("returns", "SELECT id, price/lag(price) OVER (PARTITION BY sym ORDER BY ts) - 1 FROM trades ORDER BY id"),
      ("null_agg", "SELECT count(*), count(price), sum(price), min(price), max(price) FROM trades"),
      ("ohlc_group", "SELECT sym, min(price), max(price), count(*) FROM trades GROUP BY sym ORDER BY sym"),
    ]
    for name, sql in probes:
        show("FIN", name, run(pc,sql), run(ec,sql))

    print("\n=== SAMPLE BY OHLC / FILL(NULL) ===")
    for name, es, pg in [
      ("ohlc_sampleby",
       "SELECT ts, min(price), max(price), count(*) FROM trades SAMPLE BY 1h ORDER BY ts",
       "SELECT date_bin(interval '1 hour', ts, timestamp '1970-01-01') b, min(price), max(price), count(*) FROM trades GROUP BY b ORDER BY b"),
      ("ohlc_fillnull",
       "SELECT ts, sym, min(price), count(*) FROM trades SAMPLE BY 1h FILL(NULL) ORDER BY ts, sym NULLS LAST",
       """WITH a AS (SELECT date_bin(interval '1 hour', ts, timestamp '1970-01-01') b, sym, price FROM trades),
              bounds AS (SELECT sym, min(b) lo, max(b) hi FROM a GROUP BY sym)
          SELECT g, bounds.sym, agg.mn, coalesce(agg.c,0)
          FROM bounds CROSS JOIN LATERAL generate_series(bounds.lo,bounds.hi,interval '1 hour') g
          LEFT JOIN (SELECT b,sym,min(price) mn,count(*) c FROM a GROUP BY b,sym) agg
            ON agg.b=g AND agg.sym=bounds.sym
          ORDER BY g, bounds.sym NULLS LAST"""),
    ]:
        show("FIN", name, run(pc,pg), run(ec,es))

    print("\n=== ASOF / WINDOW JOIN VWAP ===")
    show("FIN", "asof_vwap",
      run(pc, "SELECT t.id, q.px FROM trades t LEFT JOIN LATERAL (SELECT px FROM quotes WHERE sym=t.sym AND ts<=t.ts ORDER BY ts DESC, qid DESC LIMIT 1) q ON true ORDER BY t.id"),
      run(ec, "SELECT t.id, qq.px FROM trades t ASOF JOIN quotes qq ON (t.sym = qq.sym) ORDER BY t.id"))
    wj_es = ("SELECT t.sym, t.ts, sum(q.px * q.qty) / sum(q.qty) AS wvwap "
             "FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) "
             "RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING ORDER BY t.ts, t.sym")
    wj_pg = ("SELECT t.sym, t.ts, (SELECT sum(q.px*q.qty)/sum(q.qty) FROM quotes q "
             "WHERE q.sym=t.sym AND q.ts>=t.ts-interval '1 minute' AND q.ts<=t.ts+interval '1 minute') "
             "FROM trades t ORDER BY t.ts, t.sym")
    show("FIN", "window_join_vwap", run(pc,wj_pg), run(ec,wj_es))

    print("\n=== LATEST ON numeric projection (caveat) ===")
    show("FIN", "latest_numeric",
      run(pc, "SELECT DISTINCT ON (sym) sym, ts, price FROM trades ORDER BY sym, ts DESC, id DESC"),
      run(ec, "SELECT sym, ts, price FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym"))

    print("\n=== DST detail (typed + OIDs) ===")
    esc.execute("SET timezone='America/New_York'"); pgc.execute("SET timezone='America/New_York'")
    for c in (pc, ec):
        for s in ["DROP TABLE IF EXISTS dst", "CREATE TABLE dst (ts timestamptz, v numeric(18,4))"]:
            run(c,s)
    for ts,v in [("2024-03-10 06:00:00+00","1.5"),("2024-03-10 07:30:00+00","2.5"),
                 ("2024-03-10 12:00:00+00","3.5"),("2024-11-03 05:30:00+00","4.5"),
                 ("2024-11-03 06:30:00+00","5.5")]:
        for c in (pc,ec): run(c, f"INSERT INTO dst VALUES ('{ts}','{v}')")
    for name, es, pg in [
      ("date_bin_bucket",
       "SELECT date_bin('1 day', ts, timestamptz '1970-01-01 00:00+00') b, sum(v) FROM dst GROUP BY b ORDER BY b",
       "SELECT date_bin(interval '1 day', ts, timestamptz '1970-01-01 00:00+00') b, sum(v) FROM dst GROUP BY b ORDER BY b"),
      ("sampleby_day",
       "SELECT ts, sum(v) FROM dst SAMPLE BY 1d ORDER BY ts",
       "SELECT date_bin(interval '1 day', ts, timestamptz '1970-01-01 00:00+00') b, sum(v) FROM dst GROUP BY b ORDER BY b"),
      ("sampleby_1h",
       "SELECT ts, sum(v) FROM dst SAMPLE BY 1h ORDER BY ts",
       "SELECT date_bin(interval '1 hour', ts, timestamptz '1970-01-01 00:00+00') b, sum(v) FROM dst GROUP BY b ORDER BY b"),
    ]:
        p, e = run(pc,pg), run(ec,es)
        show("DST", name, p, e, oids=True)
        print("       PG oids/rows:", p[2] if p[0]=="ok" else p, (p[1][:3] if p[0]=="ok" else ""))
        print("       ES oids/rows:", e[2] if e[0]=="ok" else e, (e[1][:3] if e[0]=="ok" else ""))

    pgc.close(); esc.close()

if __name__ == "__main__":
    main()
