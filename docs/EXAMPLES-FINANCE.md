# Finance examples — 30 verified queries

Every query below runs against a synthetic tick dataset (50 symbols,
20 trading days, 58,389 trades at the correctness scale) and the expected
results were checked row-for-row against an independent pandas oracle.

Conventions: timestamps are UTC wall-clock (`TIMESTAMP`); the trading
session is 09:30–16:00 `America/New_York`, i.e. 14:30–21:00 UTC in EST and
13:30–20:00 UTC in EDT. Tables: `trades(ts, sym, px, qty, venue, side)`,
`quotes(ts, sym, bid, ask, bsz, asz)`, `orders(...)`, `fills(...)`,
`symbols(ts, sym, sector, base_px)`, `calendar(ts, is_open)`,
`corp_actions(ts, sym, kind, factor)`, pre-built `bars_1s`/`bars_1m`.

## 1. Per-symbol aggregates

```sql
-- setup: CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, venue SYMBOL, side SYMBOL);
-- setup: INSERT INTO trades VALUES ('2026-03-02 14:30:00','AAPL',100.0,10,'XNAS','B'), ('2026-03-02 14:31:00','AAPL',101.0,20,'XNAS','S'), ('2026-03-02 14:30:00','MSFT',200.0,5,'XNYS','B'), ('2026-03-06 14:30:00','AAPL',110.0,7,'XNAS','B');
-- setup: CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE, ask DOUBLE, bsz LONG, asz LONG);
-- setup: INSERT INTO quotes VALUES ('2026-03-02 14:29:30','AAPL',99.0,99.5,100,200), ('2026-03-02 14:31:30','AAPL',100.5,101.0,50,60), ('2026-03-02 14:30:30','MSFT',199.0,199.5,10,10);
-- setup: CREATE TABLE orders (ts TIMESTAMP, order_id LONG, sym SYMBOL, side SYMBOL, venue SYMBOL, qty LONG, px DOUBLE);
-- setup: INSERT INTO orders VALUES ('2026-03-02 14:30:00',1,'AAPL','B','XNAS',100,100.0), ('2026-03-02 14:30:10',2,'AAPL','S','XNYS',50,101.0);
-- setup: CREATE TABLE fills (ts TIMESTAMP, order_id LONG, px DOUBLE, qty LONG);
-- setup: INSERT INTO fills VALUES ('2026-03-02 14:30:05',1,100.0,40), ('2026-03-02 14:30:20',1,100.2,60), ('2026-03-02 14:30:15',2,101.0,50);
-- setup: CREATE TABLE calendar (ts TIMESTAMP, is_open BOOLEAN);
-- setup: INSERT INTO calendar VALUES ('2026-03-02', true), ('2026-03-07', false), ('2026-03-09', true);
-- setup: CREATE TABLE corp_actions (ts TIMESTAMP, sym SYMBOL, kind SYMBOL, factor DOUBLE);
-- setup: INSERT INTO corp_actions VALUES ('2026-03-02','AAPL','SPLIT',2.0), ('2026-03-03','MSFT','SPLIT',3.0);
-- trade count and volume per symbol
SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym;

-- VWAP per symbol (dedicated aggregate)
SELECT sym, vwap(px, qty) FROM trades GROUP BY sym ORDER BY sym;

-- same VWAP via wavg(weight, value) -- note the argument order flips
SELECT sym, wavg(qty, px) FROM trades GROUP BY sym ORDER BY sym;

-- price dispersion per symbol
SELECT sym, stddev_samp(px), var_pop(px) FROM trades
GROUP BY sym ORDER BY sym;

-- notional traded per symbol
SELECT sym, weighted_sum(qty, px) FROM trades GROUP BY sym ORDER BY sym;
```

## 2. Bars (SAMPLE BY is the xbar equivalent — no GROUP BY)

```sql
-- OHLCV 1-minute bars
SELECT ts, sym, first(px), max(px), min(px), last(px), sum(qty), count(*)
FROM trades SAMPLE BY 1m ORDER BY ts, sym;

-- VWAP inside each 5-minute bar
SELECT ts, sym, vwap(px, qty) FROM trades SAMPLE BY 5m ORDER BY ts, sym;

-- 30-minute bars for one day (WHERE filters before bucketing)
SELECT ts, sym, avg(px), count(*), sum(qty) FROM trades
WHERE ts >= '2026-03-02' AND ts < '2026-03-03'
SAMPLE BY 30m ORDER BY ts, sym;

-- emit empty buckets between a symbol's first and last bucket
SELECT ts, sym, avg(px), count(*) FROM trades
WHERE ts >= '2026-03-02' AND ts < '2026-03-03'
SAMPLE BY 15m FILL(NULL) ORDER BY ts, sym;

-- carry the previous bucket's average into gaps
SELECT ts, sym, avg(px), count(*) FROM trades
WHERE ts >= '2026-03-02' AND ts < '2026-03-03'
SAMPLE BY 15m FILL(PREV) ORDER BY ts, sym;
```

`FILL(LINEAR)` interpolates averages correctly, and **truncates
interpolated integer values toward zero** — integer aggregates
(`count(*)`, and `sum`/`min`/`max`/`first`/`last` over integer
columns) keep their integer type in filled buckets too (a gap
between counts 1 and 2 renders as 1, not 1.5). Fill ranges follow
each symbol's first/last *observed* bucket inside the `WHERE`
filter.

## 3. Latest values (LATEST ON)

```sql
-- last trade per symbol
SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym;

-- last quote per symbol
SELECT sym, ts, bid, ask FROM quotes LATEST ON ts PARTITION BY sym ORDER BY sym;

-- last trade per symbol before a date (WHERE goes AFTER the clause)
SELECT sym, ts, px FROM trades LATEST ON ts PARTITION BY sym
WHERE ts < '2026-03-09' ORDER BY sym;
```

## 4. As-of joins (prevailing quote at trade time)

```sql
-- bid/ask prevailing at each trade
SELECT t.sym, t.ts, t.px, q.bid, q.ask FROM trades t
ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym;

-- quoted spread at arrival
SELECT t.sym, t.ts, q.ask - q.bid FROM trades t
ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym;

-- drop stale matches older than 1 minute
SELECT t.sym, t.ts, t.px, q.bid FROM trades t
ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 1m ORDER BY t.ts, t.sym;

-- average prevailing spread per symbol (wrap the join, then group)
SELECT t.sym, avg(q.ask - q.bid) FROM trades t
ASOF JOIN quotes q ON (t.sym = q.sym) GROUP BY t.sym ORDER BY t.sym;
```

`LT JOIN` is the strict-before variant. `TOLERANCE` also has a counting
trap: `count(*)` counts left rows even when the tolerance drops the
match — use `count(q.bid)` to count only matched trades.

## 5. Window joins (aggregates over quotes around each trade)

```sql
-- number of quotes within +-1 minute of each trade
SELECT t.sym, t.ts, count(q.bid) FROM trades t
WINDOW JOIN quotes q ON (t.sym = q.sym)
RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING ORDER BY t.ts, t.sym;

-- same window WITHOUT the prevailing quote (WJ1 = wj1 semantics)
SELECT t.sym, t.ts, avg((q.bid + q.ask) / 2) FROM trades t
WINDOW JOIN quotes q ON (t.sym = q.sym)
RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING WJ1 ORDER BY t.ts, t.sym;
```

⚠ Default `WINDOW JOIN` semantics include the **prevailing row** (last
quote strictly before the window start) on top of the inclusive
`[lo, hi]` window — exactly the tiny reproduction in the acceptance
report. Use `WJ1` when you want window rows only. Aggregate arguments
may reference only the right-hand table.

## 6. Moving and row-to-row functions (one symbol shown)

```sql
-- 20-trade moving average price
SELECT ts, sym, mavg(px, 20) OVER (PARTITION BY sym ORDER BY ts)
FROM trades WHERE sym = 'AAPL' ORDER BY ts, sym;

-- EMA(20) of price (span formulation, alpha = 2/(n+1))
SELECT ts, sym, ema(px, 20) OVER (PARTITION BY sym ORDER BY ts)
FROM trades WHERE sym = 'AAPL' ORDER BY ts, sym;

-- price change vs previous trade (q: deltas px)
SELECT ts, sym, deltas(px) OVER (PARTITION BY sym ORDER BY ts)
FROM trades WHERE sym = 'AAPL' ORDER BY ts, sym;

-- cumulative volume per symbol (running P&L/notional skeletons alike)
SELECT ts, sym, sum(qty) OVER (PARTITION BY sym ORDER BY ts)
FROM trades WHERE sym = 'AAPL' ORDER BY ts, sym;
```

## 7. Returns and realized volatility

```sql
-- per-symbol log-return mean/stddev for one day (lag in a derived table)
SELECT sym, avg(lr), stddev_samp(lr) FROM (
  SELECT sym, ts, ln(px) - lag(ln(px)) OVER (PARTITION BY sym ORDER BY ts) AS lr
  FROM trades WHERE ts >= '2026-03-02' AND ts < '2026-03-03') s
WHERE lr IS NOT NULL GROUP BY sym ORDER BY sym;

-- daily return from first to last trade
SELECT sym, date_trunc('day', ts) AS d, last(px) / first(px) - 1
FROM trades GROUP BY sym, d ORDER BY sym, d;

-- correlation of price and size per symbol
SELECT sym, corr(px, qty) FROM trades GROUP BY sym ORDER BY sym;
```

Window functions cannot be nested inside an aggregate
(`stddev_samp(lag(...) OVER ...)`) — compute the lag in a derived table
first, as above. This is the one idiom family that needs the rewrite.

## 8. Percentiles and top-N

```sql
-- 95th-percentile trade price per symbol
SELECT sym, percentile_cont(0.95) WITHIN GROUP (ORDER BY px)
FROM trades GROUP BY sym ORDER BY sym;

-- median quoted spread per symbol (median() aggregate)
SELECT sym, avg(ask - bid), median(ask - bid) FROM quotes
GROUP BY sym ORDER BY sym;

-- top 10 symbols by volume
SELECT sym, sum(qty) AS v FROM trades GROUP BY sym
ORDER BY v DESC, sym LIMIT 10;
```

## 9. Orders and fills

```sql
-- slippage vs limit price by side
SELECT o.side, avg(f.px - o.px) FROM fills f
JOIN orders o ON f.order_id = o.order_id
GROUP BY o.side ORDER BY o.side;

-- fill ratio by venue (filled qty over child-order qty)
SELECT o.venue, sum(f.qty) / sum(o.qty) FROM orders o
LEFT JOIN fills f ON f.order_id = o.order_id
GROUP BY o.venue ORDER BY o.venue;

-- order-to-fill latency in seconds (epoch extraction)
SELECT count(*) FROM fills f JOIN orders o ON f.order_id = o.order_id
WHERE extract(epoch from f.ts) - extract(epoch from o.ts) <= 60;
```

## 10. Calendar, corporate actions and time zones

```sql
-- open days in a window
SELECT count(*) FROM calendar
WHERE ts >= '2026-03-02' AND ts < '2026-03-28' AND is_open;

-- trades by America/New_York hour. NOTE the ::timestamptz cast:
-- ts is a naive UTC TIMESTAMP, so cast first, then convert to ET wall time.
SELECT extract(hour from ((ts::timestamptz) AT TIME ZONE 'America/New_York')) AS h,
       count(*) FROM trades GROUP BY h ORDER BY h;

-- DST check: 09:30 ET is 14:30 UTC in EST (Mar 6) but 13:30 UTC in EDT (Mar 9)
SELECT TIMESTAMP '2026-03-06 09:30:00' AT TIME ZONE 'America/New_York',
       TIMESTAMP '2026-03-09 09:30:00' AT TIME ZONE 'America/New_York';

-- cumulative split factor per symbol (adjusted-price building block)
SELECT sym, exp(sum(ln(factor))) FROM corp_actions
WHERE kind = 'SPLIT' GROUP BY sym ORDER BY sym;
```

## Also verified (not in the 30 above)

`percentile_disc`, `covar_samp`, `weighted_sum`, `FILL(0)`,
`ALIGN TO FIRST OBSERVATION`, `LT JOIN`, window-join `FIRST(...)`,
`ema`/`mavg`/`msum`/`mmin`/`mmax`/`mcount`/`mdev`/`deltas`/`ratios`/
`fills`, cross-sectional `rank()`, `EXISTS`, theta self-joins with
`INTERVAL`, `RIGHT`/`FULL JOIN`, `INTERSECT`, `PIVOT`, `QUALIFY`,
`LATERAL`, correlated subqueries, `RANGE … INTERVAL` frames and calendar
month arithmetic — all run correctly; they are part of the supported
SQL listed in the README and [`docs/USER-GUIDE.md`](USER-GUIDE.md).
