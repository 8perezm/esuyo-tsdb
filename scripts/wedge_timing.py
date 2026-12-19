#!/usr/bin/env python3
"""Single-node INSERT/COPY throughput timing (wedge3 watchdog overhead).

Starts esuyo-server standalone on a loopback port, then measures:
  * single-row INSERT ops/sec over a >=5s window (5 repetitions)
  * COPY ops/sec (200-row batches) over a >=5s window (5 repetitions)
Prints median ops/sec per shape.  Run under ~/bench/run/quiet on the
laptop so no other cargo work pollutes the numbers.
"""
import subprocess
import sys
import time

import psycopg


def wait_ready(port, proc, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if proc.poll() is not None:
            raise SystemExit(f"server exited {proc.returncode}")
        try:
            psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=2", autocommit=True).close()
            return
        except Exception:
            time.sleep(0.2)
    raise SystemExit("server did not start")


def main():
    binary, datadir, port = sys.argv[1], sys.argv[2], int(sys.argv[3])
    proc = subprocess.Popen(
        [binary, "--data-dir", datadir, "--listen", f"127.0.0.1:{port}",
         "--auth", "trust", "--user", "esuyo", "--max-connections", "50"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_ready(port, proc)
        conn = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5", autocommit=True)
        cur = conn.cursor()
        cur.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")

        def bench(name, fn, secs=6.0):
            rates = []
            for _ in range(5):
                n = 0
                start = time.time()
                while time.time() - start < secs:
                    fn()
                    n += 1
                rates.append(n / (time.time() - start))
                print(f"{name}: {rates[-1]:.1f} ops/s", flush=True)
            rates.sort()
            print(f"{name} MEDIAN: {rates[len(rates)//2]:.1f} ops/s", flush=True)

        i = [0]

        def ins():
            i[0] += 1
            cur.execute("INSERT INTO t VALUES ('2026-12-01 10:00:00','AAPL',1.5,%s)", (i[0],))

        def copy():
            rows = "".join("2026-12-01 10:00:00\tAAPL\t1.5\t1\n" for _ in range(200)).encode()
            with cur.copy("COPY t FROM STDIN") as cp:
                cp.write(rows)

        bench("insert_single", ins)
        bench("copy200", copy)
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=10)
        except Exception:
            proc.kill()


if __name__ == "__main__":
    main()
