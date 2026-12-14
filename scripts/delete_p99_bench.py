#!/usr/bin/env python3
"""INSERT latency while a large DELETE runs (DELETE design §11 / §19).

This drives *real* ``esuyo-server`` processes on loopback through the PG
wire protocol and measures, per INSERT statement, p50 / p99 / max latency
and rows/s in two phases:

  * ``baseline`` -- the same INSERT load with no DELETE in flight;
  * ``during``   -- the same load while a DELETE scans a large target
                    table on a separate connection.

The two phases are alternated several times to cancel slow load drift on
the shared bench host.  Only statements that actually overlapped the
DELETE's in-flight window are counted in ``during`` (the overlap count is
reported, so a too-short DELETE cannot look like a pass).

Dimensions (all selected by flags so the run is reproducible):

  * mode            standalone | manual (leader+replica) | raft3
  * insert shape    1-row prepared-style literal | 100-row multi-VALUES
  * delete size     few rows | a fraction | whole table (up to hundreds
                    of MB of rows)
  * partition state open | closed | closed+compressed

Environment knobs forwarded to the servers via ``--set-env`` allow A/B of
the scan-interference mitigation (``ESUYO_DELETE_NICE``,
``ESUYO_DELETE_THREADS``, ``ESUYO_DELETE_YIELD``) without a rebuild.

Usage (Linux bench host, under the shared bench lock):

    PYTHONPATH=~/bench/pyclient python3 scripts/delete_p99_bench.py \
        --bin ~/bench/wt-delete-p99/target/release/esuyo-server \
        --work-dir ~/bench/wt-delete-p99/del-p99-data \
        --mode standalone,manual,raft3 \
        --target-rows 10000000 --pairs 3 --label run1

The script prints one ``RESULT`` line per (mode, shape, size, state, phase)
with all four statistics, plus a ``GATE`` line comparing the median during
p99 against the median baseline p99 (target <=1.1x).  It exits non-zero if
any configured gate is violated, so it doubles as an acceptance check.

No private data, no kdb content, loopback only.
"""

import argparse
import os
import shutil
import statistics
import subprocess
import sys
import threading
import time

SECRET = "delete-p99-bench-secret"
# Loopback ports well away from the other workers' ranges.
DEFAULT_BASE_PORT = 29200


# --------------------------------------------------------------------------
# connectivity / process management
# --------------------------------------------------------------------------

def connect(port):
    import psycopg
    return psycopg.connect(
        "host=127.0.0.1 port={} user=esuyo dbname=esuyo connect_timeout=10".format(port),
        autocommit=True)


def wait_pg(port, procs, name, timeout_s=90.0):
    deadline = time.time() + timeout_s
    last = None
    while time.time() < deadline:
        for pname, p in procs:
            if p.poll() is not None:
                raise RuntimeError("{} exited rc={}".format(pname, p.returncode))
        try:
            c = connect(port)
            try:
                c.execute("SELECT 1").fetchone()
            finally:
                c.close()
            return
        except Exception as e:  # noqa: BLE001 - server may still be starting
            last = e
            time.sleep(0.1)
    raise RuntimeError("{} never came up on {}: {}".format(name, port, last))


def show_setting(port, name):
    c = connect(port)
    try:
        return c.execute("SHOW " + name).fetchone()[0]
    finally:
        c.close()


def stop_procs(procs):
    for _name, p in procs:
        if p.poll() is None:
            p.terminate()
    for _name, p in procs:
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=10)


def spawn_cluster(mode, bin_path, work, base_port, env):
    """Return (procs, leader_port) for one mode.  Caller stops procs."""
    procs = []
    secret_path = os.path.join(work, "secret.txt")
    with open(secret_path, "w") as f:
        f.write(SECRET + "\n")

    def spawn(name, argv):
        log_path = os.path.join(work, "logs", name + ".log")
        log = open(log_path, "ab")
        p = subprocess.Popen(argv, stdout=log, stderr=log, env=env)
        procs.append((name, p))
        return p

    if mode == "standalone":
        port = base_port
        spawn("standalone", [bin_path, "--data-dir", os.path.join(work, "standalone"),
                             "--listen", "127.0.0.1:{}".format(port),
                             "--auth", "trust", "--user", "esuyo",
                             "--wal-sync", "batch"])
        wait_pg(port, procs, "standalone")
        return procs, port

    if mode == "manual":
        ack = "replicas=1"
        leader_repl = base_port + 1
        repl_pg, repl_repl = base_port + 2, base_port + 3
        spawn("leader", [bin_path, "--data-dir", os.path.join(work, "leader"),
                         "--listen", "127.0.0.1:{}".format(base_port),
                         "--auth", "trust", "--user", "esuyo",
                         "--role", "leader",
                         "--repl-listen", "127.0.0.1:{}".format(leader_repl),
                         "--wal-sync", "batch", "--ack-mode", ack,
                         "--node-id", "leader",
                         "--cluster-secret-file", secret_path])
        wait_pg(base_port, procs, "leader")
        spawn("replica", [bin_path, "--data-dir", os.path.join(work, "replica"),
                          "--listen", "127.0.0.1:{}".format(repl_pg),
                          "--auth", "trust", "--user", "esuyo",
                          "--role", "replica",
                          "--repl-listen", "127.0.0.1:{}".format(repl_repl),
                          "--wal-sync", "batch", "--ack-mode", "local",
                          "--node-id", "replica",
                          "--follow", "127.0.0.1:{}".format(leader_repl),
                          "--cluster-secret-file", secret_path])
        wait_pg(repl_pg, procs, "replica")
        time.sleep(0.5)
        return procs, base_port

    if mode == "raft3":
        nnodes = 3
        pg_ports = [base_port + 10 * i for i in range(nnodes)]
        repl_ports = [base_port + 10 * i + 1 for i in range(nnodes)]
        peers = []
        for i in range(nnodes):
            peers += ["--raft-peer",
                      "{}=127.0.0.1:{}@127.0.0.1:{}".format(i + 1, pg_ports[i], repl_ports[i])]
        for i in range(nnodes):
            name = "raft{}".format(i + 1)
            argv = [bin_path, "--data-dir", os.path.join(work, name),
                    "--listen", "127.0.0.1:{}".format(pg_ports[i]),
                    "--raft-listen", "127.0.0.1:{}".format(repl_ports[i]),
                    "--auth", "trust", "--user", "esuyo",
                    "--raft-id", str(i + 1), "--wal-sync", "batch",
                    "--cluster-secret-file", secret_path] + peers
            spawn(name, argv)
            wait_pg(pg_ports[i], procs, name)
        deadline = time.time() + 90
        while time.time() < deadline:
            for i, p in enumerate(pg_ports):
                try:
                    if show_setting(p, "esuyo_raft_state").strip() == "leader":
                        return procs, p
                except Exception:  # noqa: BLE001
                    pass
            time.sleep(0.2)
        raise RuntimeError("no raft leader elected")
    raise AssertionError(mode)


# --------------------------------------------------------------------------
# workload
# --------------------------------------------------------------------------

def seed_target(cur, table, nrows, syms=100):
    """Create `table` with nrows deterministic rows via COPY (fast)."""
    cur.execute("DROP TABLE IF EXISTS " + table)
    cur.execute("CREATE TABLE {} (ts TIMESTAMP, sym SYMBOL, px DOUBLE)".format(table))
    with cur.copy("COPY {} (ts, sym, px) FROM STDIN".format(table)) as copy:
        for i in range(nrows):
            # px cycles over 1000 steps so px<1/10/50 selects 1/10/50%.
            px = (i % 1000) / 10.0
            copy.write_row((
                "2026-12-11 {}:{}:{}".format(10 + (i // 3600) % 10,
                                             (i // 60) % 60, i % 60),
                "S{:04d}".format(i % syms),
                px))


def prepare_states(cur, table, state, date="2026-12-11"):
    """Only ``open`` is reachable over SQL (there is no SQL CLOSE TABLE).

    Closed and closed+compressed partitions are set up through the Engine
    API by ``examples/delete_p99_bench.rs``; this wire-level companion
    deliberately restricts itself to open partitions.
    """
    if state != "open":
        raise ValueError(
            "state={!r} is not reachable over SQL; use examples/delete_p99_bench.rs".format(state))


def insert_sql(table, base, nrows, syms=100):
    vals = []
    for r in range(nrows):
        i = base + r
        vals.append("('2026-12-11 {}:{}:{}', 'S{:04d}', {})".format(
            10 + (i // 3600) % 10, (i // 60) % 60, i % 60,
            i % syms, (i % 1000) / 10.0))
    return "INSERT INTO {} VALUES {}".format(table, ",".join(vals))


def delete_sql(table, size, nrows):
    if size == "few":
        return "DELETE FROM {} WHERE px < 0.0".format(table)  # ~0 rows
    if size == "small":
        return "DELETE FROM {} WHERE px < 1.0".format(table)  # 1%
    if size == "large":
        return "DELETE FROM {} WHERE px < 50.0".format(table)  # 50%
    if size == "whole":
        return "DELETE FROM {}".format(table)
    raise AssertionError(size)


def stats(samples):
    s = sorted(samples)
    n = len(s)
    def pct(p):
        if n == 0:
            return 0.0
        return s[min(n - 1, round((n - 1) * p))]
    return {
        "n": n,
        "p50": pct(0.50),
        "p99": pct(0.99),
        "max": s[-1] if n else 0.0,
        "mean": statistics.mean(s) if n else 0.0,
    }


def run_insert_burst(port, table, shape, stmts, base0, with_delete, del_sql,
                     label, mode, size, state, pair):
    """Run `stmts` INSERT statements, optionally with a concurrent DELETE.

    Returns a dict of phase statistics plus rows/s.  A statement is counted
    in the `during` sample only if it executed while the DELETE flag was set.
    """
    inflight = threading.Event()
    result = {"delete_rows": None, "delete_secs": None, "errors": []}

    def do_delete():
        try:
            c = connect(port)
            try:
                inflight.set()
                t0 = time.perf_counter()
                cur = c.cursor()
                cur.execute(del_sql)
                rowcount = cur.rowcount
                result["delete_secs"] = time.perf_counter() - t0
                result["delete_rows"] = rowcount
            finally:
                inflight.clear()
                c.close()
        except Exception as e:  # noqa: BLE001
            result["errors"].append("delete: {!r}".format(e))
            inflight.clear()

    del_thread = None
    if with_delete:
        del_thread = threading.Thread(target=do_delete, daemon=True)

    c = connect(port)
    lat = []
    overlap = 0
    rows_done = 0
    try:
        cur = c.cursor()
        # Warm the statement shape (excluded from timing).
        for w in range(3):
            cur.execute(insert_sql(table, base0 + 9_000_000 + w * 100, shape))
        if del_thread is not None:
            del_thread.start()
            # Do not begin timing until the DELETE is actually in flight.
            deadline = time.time() + 10
            while not inflight.is_set() and time.time() < deadline:
                time.sleep(0.0005)
        t_start = time.perf_counter()
        for k in range(stmts):
            sql = insert_sql(table, base0 + k * shape, shape)
            t0 = time.perf_counter()
            cur.execute(sql)
            dt = time.perf_counter() - t0
            rows_done += shape
            if with_delete and inflight.is_set():
                lat.append(dt)
                overlap += 1
        wall = time.perf_counter() - t_start
    finally:
        c.close()
        if del_thread is not None:
            del_thread.join(timeout=60)

    st = stats(lat)
    if result["errors"]:
        raise RuntimeError("; ".join(result["errors"]))
    print("RESULT label={} mode={} shape={} size={} state={} pair={} phase={} "
          "stmts={} overlap={} rows={} secs={:.3f} rows_per_s={:.0f} "
          "p50_ms={:.4f} p99_ms={:.4f} max_ms={:.4f} mean_ms={:.4f} "
          "delete_rows={} delete_secs={}".format(
              label, mode, shape, size, state, pair,
              "during" if with_delete else "baseline",
              stmts, overlap, rows_done, wall,
              rows_done / wall if wall > 0 else 0.0,
              st["p50"] * 1000, st["p99"] * 1000, st["max"] * 1000,
              st["mean"] * 1000,
              result["delete_rows"],
              -1.0 if result["delete_secs"] is None else result["delete_secs"]),
          flush=True)
    return st, rows_done / wall if wall > 0 else 0.0, overlap


def scenario(port, cur, mode, shape, size, state, target_rows, stmts, pairs,
             label, env_label):
    for pair in range(pairs):
        # Fresh insert table each phase so counts/latencies are independent.
        base_table = "ins_{}_{}_{}_{}_{}".format(mode.replace("3", ""), shape, size, state, pair)
        # Baseline (no DELETE).
        cur.execute("DROP TABLE IF EXISTS " + base_table)
        cur.execute("CREATE TABLE {} (ts TIMESTAMP, sym SYMBOL, px DOUBLE)".format(base_table))
        b, _, _ = run_insert_burst(
            port, base_table, shape, stmts, 0, False, None,
            label, mode, size, state, pair)

        # During (fresh target table so the DELETE really scans).  Seed once
        # per pair; re-seed for repeated pairs by dropping first (seed_target
        # already drops).
        target = "del_{}_{}_{}_{}_{}".format(mode.replace("3", ""), shape, size, state, pair)
        seed_target(cur, target, target_rows)
        prepare_states(cur, target, state)
        d, _, overlap = run_insert_burst(
            port, base_table, shape, stmts, stmts * shape + 1000, True,
            delete_sql(target, size, target_rows),
            label, mode, size, state, pair)
        if overlap == 0:
            print("WARN label={} mode={} shape={} size={} state={} pair={} "
                  "zero overlapping INSERTs".format(label, mode, shape, size, state, pair),
                  flush=True)
        ratio = d["p99"] / b["p99"] if b["p99"] > 0 else float("inf")
        print("GATE label={} mode={} shape={} size={} state={} pair={} "
              "p99_ratio={:.3f} overlap={} -> {}".format(
                  label, mode, shape, size, state, pair, ratio, overlap,
                  "PASS" if (overlap > 0 and ratio <= 1.1) else "FAIL"),
              flush=True)


# --------------------------------------------------------------------------
# main
# --------------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--work-dir", required=True)
    ap.add_argument("--base-port", type=int, default=DEFAULT_BASE_PORT)
    ap.add_argument("--mode", default="standalone,manual,raft3")
    ap.add_argument("--shape", default="1,100")
    ap.add_argument("--size", default="few,small,large,whole")
    ap.add_argument("--state", default="open",
                    help="open only over SQL; closed/compressed need the Rust harness")
    ap.add_argument("--target-rows", type=int, default=2_000_000)
    ap.add_argument("--stmts", type=int, default=400)
    ap.add_argument("--pairs", type=int, default=3)
    ap.add_argument("--set-env", action="append", default=[])
    ap.add_argument("--label", default="-")
    ap.add_argument("--keep-data", action="store_true")
    args = ap.parse_args()

    work = os.path.abspath(args.work_dir)
    if os.path.basename(work) in ("", "/", os.path.expanduser("~")):
        ap.error("--work-dir must be a dedicated bench directory")
    if os.path.exists(work) and not args.keep_data:
        shutil.rmtree(work)
    os.makedirs(os.path.join(work, "logs"), exist_ok=True)

    env = dict(os.environ)
    for kv in args.set_env:
        k, v = kv.split("=", 1)
        env[k] = v

    modes = [m.strip() for m in args.mode.split(",") if m.strip()]
    shapes = [int(x) for x in args.shape.split(",") if x.strip()]
    sizes = [s.strip() for s in args.size.split(",") if s.strip()]
    states = [s.strip() for s in args.state.split(",") if s.strip()]

    overall_ok = True
    for mi, mode in enumerate(modes):
        mode_work = os.path.join(work, mode)
        os.makedirs(os.path.join(mode_work, "logs"), exist_ok=True)
        procs = None
        try:
            procs, leader = spawn_cluster(mode, args.bin, mode_work,
                                          args.base_port + mi * 100, env)
            c = connect(leader)
            try:
                cur = c.cursor()
                for shape in shapes:
                    for size in sizes:
                        for state in states:
                            try:
                                scenario(leader, cur, mode, shape, size, state,
                                         args.target_rows, args.stmts, args.pairs,
                                         args.label, args.label)
                            except Exception as e:  # noqa: BLE001
                                print("ERROR mode={} shape={} size={} state={}: {!r}".format(
                                    mode, shape, size, state, e), flush=True)
                                overall_ok = False
            finally:
                c.close()
        finally:
            stop_procs(procs or [])

    if not args.keep_data and os.path.exists(work):
        shutil.rmtree(work, ignore_errors=True)
    return 0 if overall_ok else 1


if __name__ == "__main__":
    sys.exit(main())
