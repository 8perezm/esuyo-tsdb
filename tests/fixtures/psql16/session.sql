\conninfo
CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG);
INSERT INTO trades VALUES ('2026-12-11 10:00:00','AAPL',190.5,100),('2026-12-11 10:00:20','MSFT',410.25,50),('2026-12-11 10:01:05','AAPL',190.75,200),('2026-12-11 10:02:30','AAPL',191.0,NULL);
CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, bid DOUBLE);
INSERT INTO quotes VALUES ('2026-12-11 09:59:59','AAPL',190.4),('2026-12-11 10:01:00','AAPL',190.7),('2026-12-11 10:00:00','MSFT',410.0);
SELECT * FROM trades ORDER BY ts;
\timing off
SELECT ts, sym, avg(px) AS avg_px, count(*) FROM trades SAMPLE BY 1m ORDER BY ts, sym;
SELECT t.ts, t.sym, t.px, q.bid FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts;
SELECT * FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym;
SELECT sym, px, avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS mavg2 FROM trades ORDER BY sym, ts;
\l
\dn
\dt
\d trades
\d+ quotes
\x
SELECT sym, sum(qty) AS q FROM trades GROUP BY sym ORDER BY sym;
\x
SELECT nosuch FROM trades;
SELECT 1/0;
SELECT count(*) FROM trades;
\copy trades TO STDOUT
