#!/usr/bin/env python3
"""Generate a synthetic trades/quotes dataset as CSV.

Default is 10,000,000 trades and 2,000,000 quotes spread over --days UTC days.
Deterministic (seeded) so two runs produce the same bytes.

    python3 examples/gen_ticks.py --out-dir ./tickdata
    python3 examples/gen_ticks.py --out-dir ./tickdata --trades 1000000 --quotes 200000
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import random


SYMBOLS = ("AAPL", "MSFT", "NVDA", "AMZN", "TSLA", "META", "GOOG", "AMD")
BASE = {"AAPL": 190.0, "MSFT": 400.0, "NVDA": 900.0, "AMZN": 180.0,
        "TSLA": 250.0, "META": 500.0, "GOOG": 170.0, "AMD": 150.0}


def generate(path: str, n: int, days: int, start: dt.date, rng: random.Random,
             quotes: bool) -> None:
    day_span = max(1, days)
    with open(path, "w", encoding="utf-8", newline="\n") as f:
        f.write("ts,sym,px,qty\n")
        for i in range(n):
            day = start + dt.timedelta(days=i % day_span)
            second = (i // day_span) % (9 * 3600 + 30 * 60)
            ts = dt.datetime(day.year, day.month, day.day, 9, 30, 0) + dt.timedelta(seconds=second)
            sym = SYMBOLS[rng.randrange(len(SYMBOLS))]
            price = BASE[sym] * (1.0 + rng.uniform(-0.01, 0.01))
            if quotes:
                price += rng.uniform(-0.05, 0.05)
                qty = rng.randrange(1, 100)
            else:
                qty = rng.randrange(1, 1000)
            f.write(f"{ts:%Y-%m-%d %H:%M:%S},{sym},{price:.4f},{qty}\n")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--out-dir", default="./tickdata")
    p.add_argument("--trades", type=int, default=10_000_000)
    p.add_argument("--quotes", type=int, default=2_000_000)
    p.add_argument("--days", type=int, default=10)
    p.add_argument("--start-date", default="2026-01-05")
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    os.makedirs(a.out_dir, exist_ok=True)
    rng = random.Random(a.seed)
    start = dt.date.fromisoformat(a.start_date)
    for name, n, is_quotes in (("trades.csv", a.trades, False),
                               ("quotes.csv", a.quotes, True)):
        path = os.path.join(a.out_dir, name)
        generate(path, n, a.days, start, rng, is_quotes)
        print(f"wrote {path}: {n} rows, {os.path.getsize(path) / 1e6:.1f} MB")


if __name__ == "__main__":
    main()
