-- Ten example queries for the synthetic dataset from gen_ticks.py.
-- Expected shapes are noted next to each; exact numbers depend on --rows/--seed.

-- 1. Row count and volume per symbol (8 rows: sym | count | sum)
SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym;

-- 2. VWAP per symbol (8 rows: sym | vwap)
SELECT sym, vwap(px, qty) AS vwap FROM trades GROUP BY sym ORDER BY sym;

-- 3. Weighted average with wavg (8 rows: sym | wavg, same answer as #2)
SELECT sym, wavg(qty, px) AS wavg FROM trades GROUP BY sym ORDER BY sym;

-- 4. 30-minute OHLC-style bars (one row per (bucket, symbol))
SELECT ts, sym, avg(px), count(*), sum(qty)
FROM trades SAMPLE BY 30m ORDER BY ts, sym;

-- 5. VWAP inside each 30-minute bar (one row per (bucket, symbol))
SELECT ts, sym, vwap(px, qty) FROM trades SAMPLE BY 30m ORDER BY ts, sym;

-- 6. Emit empty bars with FILL(NULL) (one row per (bucket, symbol), gaps included)
SELECT ts, sym, avg(px), count(*)
FROM trades WHERE ts < '2026-01-10' SAMPLE BY 15m FILL(NULL) ORDER BY ts, sym;

-- 7. Last trade per symbol (8 rows: sym | ts | px | qty)
SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym;

-- 8. Last quote at or before each trade (one row per trade, NULL px when no quote)
SELECT t.sym, t.ts, t.px, q.px FROM trades t
ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym;

-- 9. VWAP of quotes in a window around each trade (one row per trade)
SELECT t.sym, t.ts, sum(q.px * q.qty) / sum(q.qty) AS wvwap
FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym)
RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING ORDER BY t.ts, t.sym;

-- 10. Recent trades in a time range (5 rows: ts | sym | px, newest first)
SELECT ts, sym, px FROM trades
WHERE ts >= '2026-01-05 09:30:00' AND ts < '2026-01-06'
ORDER BY ts DESC LIMIT 5;
