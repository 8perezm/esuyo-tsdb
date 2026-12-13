#!/usr/bin/env python3
"""Small-INSERT throughput matrix through the real PG wire.

Spawns real ``esuyo-server`` processes (loopback only) in one of:

  standalone        disk, default WAL (batch sync, ack local, no follower)
  standalone-memory :memory: engine (no WAL; statement-path diagnostic)
  manual-local      leader + replica, ``--ack-mode local``
  manual-replicas   leader + replica, ``--ack-mode replicas=1``
  raft1             1-node Raft cluster
  raft3             3-node Raft cluster

For each (clients, rows_per_stmt) pair it runs synchronous clients
(one outstanding statement per connection, psycopg autocommit,
literal multi-row VALUES, pre-built SQL strings) and prints one
``RESULT`` CSV-ish line per scenario.  Run the matrix several times
and take medians; the shared bench host is contended.

``--pipeline-depth N`` switches the timed loop to psycopg pipeline
mode: up to N statements are sent per pipeline flush (extended
protocol without per-statement Sync), measuring how much extra
client-side concurrency (beyond the synchronous barrier rounds)
buys on the same server.

Usage (Linux bench host):

    PYTHONPATH=~/bench/pyclient python3 scripts/small_insert_bench.py \
        --bin ~/bench/wt-raftwrites/target/release/esuyo-server \
        --work-dir ~/bench/wt-raftwrites/bench-smallinsert \
        --mode raft3 --base-port 28600 --label before

Extra environment for the servers can be passed with repeated
``--set-env KEY=VALUE`` (e.g. RAFT_WRITE_BATCH tuning experiments).
"""

import argparse
import os
import shutil
import subprocess
import sys
import threading
import time

SYMS = ["AAPL", "MSFT", "GOOG", "TSLA"]


def build_sql(table, base_idx, rows_per_stmt):
    vals = []
    for r in range(rows_per_stmt):
        i = base_idx + r
        ts = "2026-12-11 {:02d}:{:02d}:{:02d}".format(
            10 + (i // 3600) % 10, (i // 60) % 60, i % 60)
        vals.append("('{}','{}',{:.2},{})".format(
            ts, SYMS[i % len(SYMS)], 100.0 + (i % 1000) * 0.01, i % 100000))
    return "INSERT INTO {} VALUES {}".format(table, ",".join(vals))


def connect(port):
    import psycopg
    return psycopg.connect(
        "host=127.0.0.1 port={} user=esuyo dbname=esuyo connect_timeout=5".format(port),
        autocommit=True)


def wait_pg(port, procs, name, timeout_s=60.0):
    deadline = time.time() + timeout_s
    last_exc = None
    while time.time() < deadline:
        for pname, p in procs:
            if p.poll() is not None:
                raise RuntimeError("{} exited rc={} (see log in work-dir)".format(pname, p.returncode))
        try:
            c = connect(port)
            try:
                c.execute("SELECT 1").fetchone()
            finally:
                c.close()
            return
        except Exception as e:  # server not up yet
            last_exc = e
            time.sleep(0.1)
    raise RuntimeError("{} never came up on {}: {}".format(name, port, last_exc))


def show_setting(port, name):
    c = connect(port)
    try:
        return c.execute("SHOW " + name).fetchone()[0]
    finally:
        c.close()


def build_row_params(base_idx, nrows):
    out = []
    for r in range(nrows):
        i = base_idx + r
        ts = "2026-12-11 {:02d}:{:02d}:{:02d}".format(
            10 + (i // 3600) % 10, (i // 60) % 60, i % 60)
        out.append((ts, SYMS[i % len(SYMS)], 100.0 + (i % 1000) * 0.01, i % 100000))
    return out


def run_scenario(port, table, clients, rows_per_stmt, stmts_per_client, warmup_stmts, label, mode, pipeline_depth=0, executemany=False):
    # Pre-build every statement string (client formatting is not timed).
    per_client = []
    for c in range(clients):
        sqls = []
        base0 = (c * stmts_per_client + rows_per_stmt) * rows_per_stmt * 1000
        for s in range(stmts_per_client):
            sqls.append(build_sql(table, base0 + s * rows_per_stmt, rows_per_stmt))
        warm = [build_sql(table, base0 + 900000 + s * rows_per_stmt, rows_per_stmt)
                for s in range(warmup_stmts)]
        params = []
        for s in range(stmts_per_client):
            params.extend(build_row_params(base0 + s * rows_per_stmt, rows_per_stmt))
        per_client.append((warm, sqls, params))

    errors = []
    barrier = threading.Barrier(clients + 1)

    def worker(idx, warm, sqls, params):
        try:
            with connect(port) as conn:
                with conn.cursor() as cur:
                    for sql in warm:
                        cur.execute(sql)
                    barrier.wait(timeout=30)
                    if executemany:
                        # Parameterized executemany: psycopg pipelines
                        # the binds; the server coalesces each chunk
                        # into one insert-many append (deferred
                        # executemany path in pg/mod.rs).
                        chunk = pipeline_depth if pipeline_depth and pipeline_depth > 1 else 100
                        stmt = "INSERT INTO {} VALUES (%s,%s,%s,%s)".format(table)
                        for i in range(0, len(params), chunk):
                            cur.executemany(stmt, params[i:i + chunk])
                    elif pipeline_depth and pipeline_depth > 1:
                        for i in range(0, len(sqls), pipeline_depth):
                            with conn.pipeline():
                                for sql in sqls[i:i + pipeline_depth]:
                                    cur.execute(sql)
                    else:
                        for sql in sqls:
                            cur.execute(sql)
        except Exception as e:  # noqa: BLE001 - reported below
            errors.append("client{}: {!r}".format(idx, e))
            try:
                barrier.wait(timeout=1)
            except Exception:
                pass

    threads = [threading.Thread(target=worker, args=(i, w, s, p), daemon=True)
               for i, (w, s, p) in enumerate(per_client)]
    for t in threads:
        t.start()
    t0 = time.perf_counter()
    barrier.wait(timeout=30)
    for t in threads:
        t.join(timeout=600)
    secs = time.perf_counter() - t0
    if errors:
        raise RuntimeError("; ".join(errors[:4]))
    total_stmts = clients * stmts_per_client
    total_rows = total_stmts * rows_per_stmt
    rps = total_rows / secs
    sps = total_stmts / secs
    # Per-client perceived statement latency (Little's law): with one
    # outstanding statement per client this is secs*clients/stmts.
    us_per_stmt_client = secs * clients * 1e6 / total_stmts
    print("RESULT mode={} label={} pipeline={} clients={} rows_per_stmt={} stmts={} rows={} "
          "secs={:.3f} rows_per_s={:.0f} stmts_per_s={:.0f} us_per_stmt_client={:.0f}".format(
              mode, label, pipeline_depth, clients, rows_per_stmt, total_stmts, total_rows,
              secs, rps, sps, us_per_stmt_client), flush=True)
    return secs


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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--work-dir", required=True)
    ap.add_argument("--mode", required=True,
                    choices=["standalone", "standalone-memory", "manual-local",
                             "manual-replicas", "raft1", "raft3"])
    ap.add_argument("--base-port", type=int, default=28600)
    ap.add_argument("--label", default="-")
    ap.add_argument("--clients", default="1,8,16")
    ap.add_argument("--rows", default="1,10")
    ap.add_argument("--stmts-per-client-1row", type=int, default=600)
    ap.add_argument("--stmts-per-client-10row", type=int, default=300)
    ap.add_argument("--warmup-stmts", type=int, default=10)
    ap.add_argument("--pipeline-depth", type=int, default=0,
                    help="statements (or executemany rows) per pipeline flush (0/1 = synchronous)")
    ap.add_argument("--executemany", action="store_true",
                    help="parameterized executemany chunks instead of literal statements")
    ap.add_argument("--set-env", action="append", default=[],
                    help="KEY=VALUE passed to server processes (repeatable)")
    ap.add_argument("--keep-data", action="store_true")
    args = ap.parse_args()

    work = os.path.abspath(args.work_dir)
    if os.path.basename(work) == "" or work in ("/", os.path.expanduser("~")):
        ap.error("--work-dir must be a dedicated bench directory")
    if os.path.exists(work) and not args.keep_data:
        shutil.rmtree(work)
    os.makedirs(work, exist_ok=True)
    logs = os.path.join(work, "logs")
    os.makedirs(logs, exist_ok=True)

    env = dict(os.environ)
    for kv in args.set_env:
        k, v = kv.split("=", 1)
        env[k] = v

    secret_path = os.path.join(work, "secret.txt")
    with open(secret_path, "w") as f:
        f.write("small-insert-bench-secret\n")

    procs = []
    ports = {}  # name -> pg port

    def spawn(name, argv):
        log = open(os.path.join(logs, name + ".log"), "ab")
        p = subprocess.Popen(argv, stdout=log, stderr=log, env=env)
        procs.append((name, p))
        return p

    base = args.base_port
    pg_leader = base
    table = "t_small"

    try:
        if args.mode == "standalone":
            ports["n1"] = base
            spawn("n1", [args.bin, "--data-dir", os.path.join(work, "n1"),
                         "--listen", "127.0.0.1:{}".format(base),
                         "--auth", "trust", "--user", "esuyo",
                         "--wal-sync", "batch"])
            wait_pg(base, procs, "n1")
        elif args.mode == "standalone-memory":
            ports["n1"] = base
            spawn("n1", [args.bin, "--data-dir", ":memory:",
                         "--listen", "127.0.0.1:{}".format(base),
                         "--auth", "trust", "--user", "esuyo"])
            wait_pg(base, procs, "n1")
        elif args.mode in ("manual-local", "manual-replicas"):
            ack = "local" if args.mode == "manual-local" else "replicas=1"
            leader_repl = base + 1
            repl_pg, repl_repl = base + 2, base + 3
            ports["leader"] = base
            ports["replica"] = repl_pg
            spawn("leader", [args.bin, "--data-dir", os.path.join(work, "leader"),
                             "--listen", "127.0.0.1:{}".format(base),
                             "--auth", "trust", "--user", "esuyo",
                             "--role", "leader",
                             "--repl-listen", "127.0.0.1:{}".format(leader_repl),
                             "--wal-sync", "batch", "--ack-mode", ack,
                             "--node-id", "leader",
                             "--cluster-secret-file", secret_path])
            wait_pg(base, procs, "leader")
            spawn("replica", [args.bin, "--data-dir", os.path.join(work, "replica"),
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
        elif args.mode in ("raft1", "raft3"):
            nnodes = 1 if args.mode == "raft1" else 3
            pg_ports = [base + 10 * i for i in range(nnodes)]
            repl_ports = [base + 10 * i + 1 for i in range(nnodes)]
            peers = []
            for i in range(nnodes):
                peers.append("--raft-peer")
                peers.append("{}=127.0.0.1:{}@127.0.0.1:{}".format(i + 1, pg_ports[i], repl_ports[i]))
            for i in range(nnodes):
                name = "raft{}".format(i + 1)
                ports[name] = pg_ports[i]
                argv = [args.bin, "--data-dir", os.path.join(work, name),
                        "--listen", "127.0.0.1:{}".format(pg_ports[i]),
                        "--raft-listen", "127.0.0.1:{}".format(repl_ports[i]),
                        "--auth", "trust", "--user", "esuyo",
                        "--raft-id", str(i + 1),
                        "--wal-sync", "batch",
                        "--cluster-secret-file", secret_path]
                argv += peers
                if nnodes == 1:
                    argv += ["--raft-peer", "1=127.0.0.1:{}@127.0.0.1:{}".format(pg_ports[0], repl_ports[0])]
                spawn(name, argv)
                wait_pg(pg_ports[i], procs, name)
            # Find the leader.
            deadline = time.time() + 60
            leader_port = None
            while time.time() < deadline and leader_port is None:
                for i in range(nnodes):
                    try:
                        if show_setting(pg_ports[i], "esuyo_raft_state").strip() == "leader":
                            leader_port = pg_ports[i]
                            break
                    except Exception:
                        pass
                if leader_port is None:
                    time.sleep(0.2)
            if leader_port is None:
                raise RuntimeError("no raft leader elected")
            pg_leader = leader_port
            print("raft leader pg port={}".format(leader_port), flush=True)
        else:  # pragma: no cover
            raise AssertionError(args.mode)

        # Create table (retry for raft leader settling).
        deadline = time.time() + 60
        while True:
            try:
                with connect(pg_leader) as c:
                    c.execute("CREATE TABLE {} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)".format(table))
                break
            except Exception:
                if time.time() > deadline:
                    raise
                time.sleep(0.5)
                if args.mode.startswith("raft"):
                    # re-discover leader
                    nnodes = 1 if args.mode == "raft1" else 3
                    for i in range(nnodes):
                        p = base + 10 * i
                        try:
                            if show_setting(p, "esuyo_raft_state").strip() == "leader":
                                pg_leader = p
                        except Exception:
                            pass

        clients_list = [int(x) for x in args.clients.split(",") if x.strip()]
        rows_list = [int(x) for x in args.rows.split(",") if x.strip()]
        for rows_per_stmt in rows_list:
            spc = args.stmts_per_client_1row if rows_per_stmt == 1 else args.stmts_per_client_10row
            for clients in clients_list:
                run_scenario(pg_leader, table, clients, rows_per_stmt, spc,
                             args.warmup_stmts, args.label, args.mode,
                             pipeline_depth=args.pipeline_depth,
                             executemany=args.executemany)
        # Verify count on leader.
        with connect(pg_leader) as c:
            n = c.execute("SELECT count(*) FROM {}".format(table)).fetchone()[0]
        print("RESULT mode={} label={} final_count={}".format(args.mode, args.label, n), flush=True)
    finally:
        stop_procs(procs)
        if not args.keep_data and os.path.exists(work):
            shutil.rmtree(work, ignore_errors=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
