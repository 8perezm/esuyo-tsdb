#!/usr/bin/env python3
"""Write-rate control: 5M-row COPY / INSERT, int10 vs int11, with/without indexes."""
import argparse
import pathlib
import statistics
import sys
import time

from lib import Server, WORK, one

INT10 = pathlib.Path.home() / "bench" / "review-int10" / "esuyo-server"
INT11 = pathlib.Path.home() / "bench" / "wt-review-indexes" / "esuyo-server"
N = 5_000_000
SMALL = 4000


def copy_rows(c, n, width=1_000_000):
    start = time.perf_counter()
    with c.cursor() as cur:
        with cur.copy("COPY p FROM STDIN") as cp:
            written = 0
            for base in range(0, n, width):
                chunk = "".join(f"{i}\t{i%1000}\n" for i in range(base, min(base + width, n)))
                cp.write(chunk)
                written += len(chunk)
    return time.perf_counter() - start


def insert_rows(c, n):
    start = time.perf_counter()
    for i in range(n):
        c.execute(f"INSERT INTO p VALUES ({N + i}, {i%1000})")
    return time.perf_counter() - start


def run(binpath, label, indexes, n=N, small=SMALL):
    srv = Server(label, bin=binpath).wait_ready()
    c = srv.conn()
    try:
        c.execute("CREATE TABLE p (a LONG, v LONG)")
        if indexes >= 1:
            c.execute("CREATE UNIQUE INDEX uq_a ON p (a)")
        if indexes >= 2:
            c.execute("CREATE INDEX ix_v ON p (v)")
        if indexes >= 3:
            c.execute("CREATE INDEX ix_av ON p (a, v)")
        t_copy = copy_rows(c, n)
        t_ins = insert_rows(c, small)
        cnt = one(c, "SELECT count(*) FROM p")
        result = (label, n / t_copy, small / t_ins, cnt)
        print(f"{label}: COPY {n/t_copy:,.0f} rows/s ({t_copy:.2f}s) "
              f"INSERT {small/t_ins:,.0f} rows/s ({t_ins:.2f}s) count={cnt}", flush=True)
        return result
    except Exception as ex:
        print(f"{label}: ERROR {ex}", flush=True)
        return (label, None, None, None)
    finally:
        c.close()
        srv.stop()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--n", type=int, default=N)
    ap.add_argument("--small", type=int, default=SMALL)
    args = ap.parse_args()
    out = (WORK / "perf-report.log").open("w")

    def note(s):
        out.write(s + "\n")
        out.flush()
        print(s, flush=True)

    for rep in range(args.reps):
        # Alternating runs to control for cache/noise.
        for label, binpath, idx in [
            (f"int10-plain-r{rep}", INT10, 0),
            (f"int11-plain-r{rep}", INT11, 0),
            (f"int11-uq-r{rep}", INT11, 1),
            (f"int11-3idx-r{rep}", INT11, 3),
        ]:
            if not binpath.is_file():
                note(f"{label}: binary missing {binpath}")
                continue
            r = run(binpath, label, idx, args.n, args.small)
            note(repr(r))
    out.close()


if __name__ == "__main__":
    main()
