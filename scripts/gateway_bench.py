"""Phase 5b gateway benchmarks with real processes (guard-killed).

Measures, on the same 1-leader cluster:
  * batched INSERT throughput: direct-to-leader vs through gateway,
  * gateway INSERT throughput with 1 replica vs 2 replicas running,
  * aggregate + prepared point-query latency: direct vs gateway,
  * streamed 1M-row fetch (`SELECT px`, fetchmany loop): direct vs gateway.

Prints a markdown-ready table to stdout. Usage:
  python scripts/gateway_bench.py
"""
import datetime
import os
import pathlib
import shutil
import statistics
import subprocess
import time

import psycopg

BIN_DIR = pathlib.Path(os.environ.get("ESUYO_TARGET", str(pathlib.Path.home() / ".cargo" / "target"))) / "release"  # ESUYO_TARGET overrides the cargo target dir (default: ~/.cargo/target)
EXE = str(BIN_DIR / "esuyo-server.exe")
GW_EXE = str(BIN_DIR / "esuyo-gateway.exe")

L_PG, L_REPL = 27432, 27433
R1_PG, R1_REPL = 27532, 27533
R2_PG, R2_REPL = 27632, 27633
GW_PG = 27732

SYMS = [f"SYM{i:02d}" for i in range(100)]
BASE = datetime.datetime(2026, 12, 11, 0, 0, 0)
ROOT = pathlib.Path(__file__).parent / "work-gwbench"


def row(i):
    ts = BASE + datetime.timedelta(seconds=i % 80000)
    return (
        ts.strftime("%Y-%m-%d %H:%M:%S.") + f"{i % 1000:03d}",
        SYMS[i % 100],
        (i * 7919 % 100000) / 100.0,
        i % 997 + 1,
    )


def batch_sql(lo, hi):
    vals = ",".join(
        f"('{t}','{s}',{p},{q})" for t, s, p, q in (row(i) for i in range(lo, hi))
    )
    return "INSERT INTO trades VALUES " + vals


def conn(port):
    return psycopg.connect(
        f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5",
        autocommit=True,
    )


def timed_insert(port, start, nrows, batch=1000):
    t0 = time.perf_counter()
    with conn(port) as c:
        for lo in range(start, start + nrows, batch):
            c.execute(batch_sql(lo, min(lo + batch, start + nrows)))
    dt = time.perf_counter() - t0
    return dt


def median_latency(port, sql, params=None, runs=20):
    times = []
    with conn(port) as c:
        for _ in range(runs):
            t0 = time.perf_counter()
            if params:
                c.execute(sql, params).fetchone()
            else:
                c.execute(sql).fetchone()
            times.append((time.perf_counter() - t0) * 1000)
    return statistics.median(times)


def streamed_fetch(port, n_expected):
    t0 = time.perf_counter()
    total = 0.0
    n = 0
    with conn(port) as c:
        cur = c.cursor()
        cur.execute("SELECT px FROM trades")
        while True:
            rows = cur.fetchmany(10000)
            if not rows:
                break
            for (px,) in rows:
                total += px
                n += 1
    dt = time.perf_counter() - t0
    assert n == n_expected, (n, n_expected)
    return dt, total


def wait_pg(port, name, proc):
    for _ in range(150):
        if proc.poll() is not None:
            tail = (ROOT / f"{name}.log").read_text(errors="replace")[-500:]
            raise SystemExit(f"{name} exited ({proc.returncode}):\n{tail}")
        try:
            conn(port).close()
            return
        except Exception:
            time.sleep(0.2)
    raise SystemExit(f"{name} did not come up")


def wait_count(port, expected, timeout=60):
    t0 = time.time()
    while time.time() - t0 < timeout:
        try:
            with conn(port) as c:
                n = c.execute("SELECT count(*) FROM trades").fetchone()[0]
            if n >= expected:
                return n
        except Exception:
            pass
        time.sleep(0.3)
    raise SystemExit(f"count on {port} never reached {expected}")


def main():
    if ROOT.exists():
        shutil.rmtree(ROOT)
    ROOT.mkdir(parents=True)
    sec = ROOT / "secret.txt"
    sec.write_text("gwbench-secret")
    procs = []

    def spawn(args, name):
        log = open(ROOT / f"{name}.log", "ab")
        p = subprocess.Popen(args, stdout=log, stderr=log)
        procs.append((name, p))
        print(f"  started {name} pid={p.pid}")
        return p

    def start_node(name, pg, repl, role, follow=None):
        args = [
            EXE, "--data-dir", str(ROOT / name),
            "--listen", f"127.0.0.1:{pg}", "--auth", "trust",
            "--role", role, "--repl-listen", f"127.0.0.1:{repl}",
            "--cluster-secret-file", str(sec),
        ]
        if follow:
            args += ["--follow", follow]
        p = spawn(args, name)
        wait_pg(pg, name, p)
        return p

    try:
        leader_repl = f"127.0.0.1:{L_REPL}"
        start_node("leader", L_PG, L_REPL, "leader")
        start_node("r1", R1_PG, R1_REPL, "replica", leader_repl)
        gw_args = [
            GW_EXE, "--listen", f"127.0.0.1:{GW_PG}",
            "--auth", "trust", "--backend-auth", "trust",
            "--backend-user", "esuyo",
            "--cluster-secret-file", str(sec),
            "--poll-interval-ms", "200",
            "--max-lag-records", "1000000",
            "--node", f"127.0.0.1:{L_PG}@127.0.0.1:{L_REPL}",
            "--node", f"127.0.0.1:{R1_PG}@127.0.0.1:{R1_REPL}",
            "--node", f"127.0.0.1:{R2_PG}@127.0.0.1:{R2_REPL}",
        ]
        gp = spawn(gw_args, "gateway")
        wait_pg(GW_PG, "gateway", gp)
        time.sleep(1.0)

        with conn(L_PG) as c:
            c.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")

        print("[gw-bench] INSERT 50k rows (1000-row statements): direct vs gateway, 1 replica")
        dt_direct = timed_insert(L_PG, 0, 50000)
        wait_count(R1_PG, 50000)
        dt_gw1 = timed_insert(GW_PG, 50000, 50000)
        wait_count(R1_PG, 100000)
        print(f"  direct={dt_direct*1000:.0f} ms ({50000/dt_direct:.0f} rows/s)")
        print(f"  gateway={dt_gw1*1000:.0f} ms ({50000/dt_gw1:.0f} rows/s)")

        print("[gw-bench] start replica 2, gateway INSERT another 50k (2-replica scaling)")
        start_node("r2", R2_PG, R2_REPL, "replica", leader_repl)
        wait_count(R2_PG, 100000)
        time.sleep(1.0)
        dt_gw2 = timed_insert(GW_PG, 100000, 50000)
        print(f"  gateway(2 replicas)={dt_gw2*1000:.0f} ms ({50000/dt_gw2:.0f} rows/s)")

        print("[gw-bench] aggregate + prepared point query latency (median of 20)")
        agg_d = median_latency(L_PG, "SELECT sum(px), count(*) FROM trades")
        agg_g = median_latency(GW_PG, "SELECT sum(px), count(*) FROM trades")
        pt_d = median_latency(
            L_PG, "SELECT count(*) FROM trades WHERE sym = %s AND px > %s",
            ("SYM42", 500.0),
        )
        pt_g = median_latency(
            GW_PG, "SELECT count(*) FROM trades WHERE sym = %s AND px > %s",
            ("SYM42", 500.0),
        )
        print(f"  aggregate sum/count: direct={agg_d:.2f} ms gateway={agg_g:.2f} ms")
        print(f"  prepared point count: direct={pt_d:.2f} ms gateway={pt_g:.2f} ms")

        print("[gw-bench] top up to 1M rows (direct), then streamed fetch direct vs gateway")
        timed_insert(L_PG, 150000, 850000)
        wait_count(R1_PG, 1000000)
        wait_count(R2_PG, 1000000)
        dt_s_direct, sum_d = streamed_fetch(L_PG, 1000000)
        dt_s_gw, sum_g = streamed_fetch(GW_PG, 1000000)
        print(f"  streamed SELECT px 1M rows: direct={dt_s_direct:.2f} s ({1000000/dt_s_direct:.0f} rows/s, sum={sum_d:.2f})")
        print(f"  streamed SELECT px 1M rows: gateway={dt_s_gw:.2f} s ({1000000/dt_s_gw:.0f} rows/s, sum={sum_g:.2f})")
        assert abs(sum_d - sum_g) < 1e-6 * sum_d

        print("\n| operation | direct | gateway | gateway overhead |")
        print("|---|---:|---:|---:|")
        print(f"| INSERT 50k rows (1000/stmt) | {dt_direct*1000:.0f} ms | {dt_gw1*1000:.0f} ms | {dt_gw1/dt_direct:.2f}x |")
        print(f"| INSERT 50k via gateway, 2 replicas | — | {dt_gw2*1000:.0f} ms | vs 1 replica {dt_gw2/dt_gw1:.2f}x |")
        print(f"| aggregate sum/count (median 20) | {agg_d:.2f} ms | {agg_g:.2f} ms | +{agg_g-agg_d:.2f} ms |")
        print(f"| prepared point count (median 20) | {pt_d:.2f} ms | {pt_g:.2f} ms | +{pt_g-pt_d:.2f} ms |")
        print(f"| streamed SELECT px, 1M rows | {dt_s_direct:.2f} s | {dt_s_gw:.2f} s | {dt_s_gw/dt_s_direct:.2f}x |")
        print("GW-BENCH DONE")
    finally:
        for name, p in procs:
            if p.poll() is None:
                subprocess.run(["taskkill", "/F", "/PID", str(p.pid)], capture_output=True)
                print(f"  cleaned up {name} (pid {p.pid})")


if __name__ == "__main__":
    main()
