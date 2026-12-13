#!/usr/bin/env python3
"""Rerun the full real-client compatibility check.

Runs the real (unmodified) client scripts against esuyo-server directly
and through esuyo-gateway:

  * psql 18: meta-commands (\\d, \\dt, \\d <table>, ...) via check_psql.sh,
    plus \\copy in both directions and a BEGIN/COMMIT transaction;
  * psycopg 3: check_psycopg.py (DDL, typed binary params, RETURNING,
    savepoints, Grafana epoch/interval shapes);
  * psycopg 3 pipeline/transaction mode: check_pipeline.py;
  * Grafana query shapes (macros expanded): check_grafana.py;
  * pgjdbc 42.7.x: JdbcCheck.java + JdbcExtra.java (metadata, prepared
    statements, batches, generated keys, fetchSize cursors, CopyManager,
    savepoints, DatabaseMetaData).

Tools are user-space only (no sudo): a portable JDK, the pgjdbc jar and a
psql client extracted from the distro's postgresql-client package, all
under $TOOLS (default ~/bench/wt-clients/tools). Binaries come from
$TARGET (default ~/bench/wt-clients/target/release).

Usage:
  python3 scripts/check_clients.py                    # direct AND gateway
  python3 scripts/check_clients.py --direct           # direct only
  python3 scripts/check_clients.py --gateway          # gateway only
  python3 scripts/check_clients.py --target-dir DIR --tools DIR

PYTHONPATH must include the psycopg wheels (default ~/bench/pyclient).
Every child process has a timeout; all spawned servers are killed in the
finally guard. Exit status is non-zero if any suite failed.
"""
import argparse
import os
import pathlib
import shutil
import signal
import subprocess
import sys
import time

import psycopg

HOME = pathlib.Path.home()
ROOT = pathlib.Path(__file__).resolve().parent.parent
SCRIPTS = ROOT / "scripts"
WORK = ROOT / "work" / "client-check"
PYTHONPATH = str(HOME / "bench" / "pyclient")

# Loopback ports, below the ephemeral range so a restarted node can rebind.
DIRECT = 25480
L_PG, L_REPL = 25482, 25483
R_PG, R_REPL = 25484, 25485
GW = 25486

procs = []


def spawn(args, name, env, logdir):
    log = open(logdir / f"{name}.log", "wb")
    p = subprocess.Popen(args, stdout=log, stderr=log, start_new_session=True, env=env)
    procs.append((name, p))
    print(f"  started {name} pid={p.pid}", flush=True)
    return p


def wait_pg(port, name, proc, logdir):
    for _ in range(150):
        if proc.poll() is not None:
            tail = (logdir / f"{name}.log").read_text(errors="replace")[-800:]
            raise RuntimeError(f"{name} exited ({proc.returncode}) before listening:\n{tail}")
        try:
            psycopg.connect(
                f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=2",
                autocommit=True,
            ).close()
            return
        except Exception:
            time.sleep(0.2)
    raise RuntimeError(f"{name} did not come up on {port}")


def run(cmd, name, env, timeout=300, show=25):
    print(f"--- {name} ---", flush=True)
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
    except subprocess.TimeoutExpired:
        print(f"  {name}: TIMEOUT after {timeout}s")
        return False
    out = r.stdout + r.stderr
    for line in out.splitlines():
        if any(k in line for k in ("FAIL", "ERROR", "Exception", "PASSED", "FAILURES", "ALL ")):
            print("   ", line)
    print(f"  exit={r.returncode}")
    (WORK / f"{name}.out").write_text(out)
    return r.returncode == 0


def psql_copy_check(port, psql, env):
    """\\copy both directions + a transaction, all through real psql."""
    common = [str(psql), "-h", "127.0.0.1", "-p", str(port),
              "-U", "esuyo", "-d", "esuyo", "-X", "-v", "ON_ERROR_STOP=0"]
    ok = True

    def q(args, name, to=60):
        nonlocal ok
        r = subprocess.run(common + args, capture_output=True, text=True, timeout=to, env=env)
        if r.returncode != 0 or "ERROR:" in (r.stdout + r.stderr):
            print(f"  psql_copy {name} FAILED: {(r.stdout + r.stderr)[-500:]}")
            ok = False
        return r

    q(["-c", "DROP TABLE IF EXISTS cp;",
       "-c", "CREATE TABLE cp (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG);"], "create")
    infile = WORK / "cp_in.csv"
    infile.write_text("2026-12-11 10:00:00,AAPL,1.5,10\n2026-12-11 10:01:00,MSFT,2.5,20\n")
    q(["-c", f"\\copy cp FROM '{infile}' WITH (FORMAT csv)"], "copy-from")
    r = q(["-t", "-A", "-c", "SELECT count(*) FROM cp;"], "count-after-from")
    if "2" not in r.stdout:
        print(f"  psql_copy count-after-from FAILED: {r.stdout!r}")
        ok = False
    outfile = WORK / "cp_out.csv"
    q(["-c", f"\\copy cp TO '{outfile}' WITH (FORMAT csv)"], "copy-to")
    if not outfile.exists() or outfile.read_text().count("\n") != 2:
        print(f"  psql_copy copy-to FAILED: {outfile.read_text() if outfile.exists() else '(missing)'!r}")
        ok = False
    r = q(["-t", "-A", "-c", "BEGIN; INSERT INTO cp VALUES "
           "('2026-12-11 10:02:00','TX',3.5,30); COMMIT; SELECT count(*) FROM cp;"], "tx")
    if "3" not in r.stdout:
        print(f"  psql_copy tx FAILED: {r.stdout!r}")
        ok = False
    print(f"  psql \\copy + tx: {'PASS' if ok else 'FAIL'}")
    return ok


def client_checks(port, label, tools, env, compiled):
    psql = tools / "pg18" / "usr" / "lib" / "postgresql" / "18" / "bin" / "psql"
    java = tools / "jdk" / "bin" / "java"
    jar = tools / "pgjdbc.jar"
    dsn = (f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo password=x")
    results = {}
    results["psycopg"] = run([sys.executable, str(SCRIPTS / "check_psycopg.py"), dsn],
                             f"{label}-psycopg", env)
    results["pipeline"] = run([sys.executable, str(SCRIPTS / "check_pipeline.py"), str(port)],
                              f"{label}-pipeline", env)
    results["grafana"] = run([sys.executable, str(SCRIPTS / "check_grafana.py"), str(port)],
                             f"{label}-grafana", env)
    results["psql"] = run(["bash", str(SCRIPTS / "check_psql.sh"), "127.0.0.1", str(port)],
                          f"{label}-psql", env)
    results["psql-copy"] = psql_copy_check(port, psql, env)
    # JdbcCheck takes host/port/user/password; JdbcExtra takes port only.
    results["JdbcCheck"] = run([str(java), "-cp", f"{jar}:{compiled}", "JdbcCheck",
                                "127.0.0.1", str(port), "esuyo", "x"],
                               f"{label}-JdbcCheck", env)
    results["JdbcExtra"] = run([str(java), "-cp", f"{jar}:{compiled}", "JdbcExtra", str(port)],
                               f"{label}-JdbcExtra", env)
    return results


def compile_java(tools):
    javac = tools / "jdk" / "bin" / "javac"
    jar = tools / "pgjdbc.jar"
    cl = WORK / "classes"
    cl.mkdir(parents=True, exist_ok=True)
    c = subprocess.run([str(javac), "-cp", str(jar), "-d", str(cl),
                        str(SCRIPTS / "JdbcCheck.java"), str(SCRIPTS / "JdbcExtra.java")],
                       capture_output=True, text=True, timeout=180)
    if c.returncode != 0:
        raise RuntimeError(f"javac failed:\n{c.stdout[-2000:]}\n{c.stderr[-2000:]}")
    return cl


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--direct", action="store_true")
    ap.add_argument("--gateway", action="store_true")
    ap.add_argument("--target-dir", default=str(HOME / "bench" / "wt-clients" / "target" / "release"))
    ap.add_argument("--tools", default=str(HOME / "bench" / "wt-clients" / "tools"))
    args = ap.parse_args()
    do_direct = args.direct or not args.gateway
    do_gateway = args.gateway or not args.direct

    tools = pathlib.Path(args.tools)
    bindir = pathlib.Path(args.target_dir)
    server, gateway = bindir / "esuyo-server", bindir / "esuyo-gateway"
    psql = tools / "pg18" / "usr" / "lib" / "postgresql" / "18" / "bin" / "psql"
    for p in (server, gateway, psql, tools / "pgjdbc.jar",
              tools / "jdk" / "bin" / "java", tools / "jdk" / "bin" / "javac"):
        if not p.exists():
            raise SystemExit(f"required tool missing, STOP: {p}")

    if WORK.exists():
        shutil.rmtree(WORK)
    WORK.mkdir(parents=True)
    env = dict(os.environ)
    env["PYTHONPATH"] = PYTHONPATH
    env["LD_LIBRARY_PATH"] = str(tools / "pg18" / "usr" / "lib" / "x86_64-linux-gnu")
    env["PATH"] = str(psql.parent) + ":" + env["PATH"]
    compiled = compile_java(tools)
    sec = WORK / "secret.txt"
    sec.write_text("client-check-secret\n")

    failed = []
    try:
        if do_direct:
            print("=== DIRECT (esuyo-server) ===", flush=True)
            spawn([str(server), "--data-dir", str(WORK / "direct"), "--listen", f"127.0.0.1:{DIRECT}",
                   "--auth", "trust", "--role", "leader", "--cluster-secret-file", str(sec),
                   "--node-id", "direct1"], "direct", env, WORK)
            wait_pg(DIRECT, "direct", procs[-1][1], WORK)
            time.sleep(0.5)
            for name, ok in client_checks(DIRECT, "direct", tools, env, compiled).items():
                if not ok:
                    failed.append("direct/" + name)

        if do_gateway:
            print("=== GATEWAY (esuyo-gateway over leader+replica) ===", flush=True)
            spawn([str(server), "--data-dir", str(WORK / "leader"), "--listen", f"127.0.0.1:{L_PG}",
                   "--auth", "trust", "--role", "leader", "--repl-listen", f"127.0.0.1:{L_REPL}",
                   "--cluster-secret-file", str(sec), "--node-id", "leader1"], "leader", env, WORK)
            wait_pg(L_PG, "leader", procs[-1][1], WORK)
            spawn([str(server), "--data-dir", str(WORK / "replica"), "--listen", f"127.0.0.1:{R_PG}",
                   "--auth", "trust", "--role", "replica", "--repl-listen", f"127.0.0.1:{R_REPL}",
                   "--follow", f"127.0.0.1:{L_REPL}", "--cluster-secret-file", str(sec),
                   "--node-id", "repl1"], "replica", env, WORK)
            wait_pg(R_PG, "replica", procs[-1][1], WORK)
            spawn([str(gateway), "--listen", f"127.0.0.1:{GW}", "--auth", "trust",
                   "--backend-auth", "trust", "--backend-user", "esuyo",
                   "--cluster-secret-file", str(sec), "--poll-interval-ms", "200",
                   "--node", f"127.0.0.1:{L_PG}@127.0.0.1:{L_REPL}",
                   "--node", f"127.0.0.1:{R_PG}@127.0.0.1:{R_REPL}"], "gateway", env, WORK)
            wait_pg(GW, "gateway", procs[-1][1], WORK)
            time.sleep(1.5)
            for name, ok in client_checks(GW, "gw", tools, env, compiled).items():
                if not ok:
                    failed.append("gw/" + name)
    finally:
        for name, p in procs:
            if p.poll() is None:
                os.killpg(os.getpgid(p.pid), signal.SIGTERM)
                print(f"  killed {name} (pid {p.pid})")

    print("\n=== SUMMARY ===")
    if failed:
        print("FAILED SUITES:", ", ".join(failed))
        return 1
    print("ALL REAL-CLIENT CHECKS PASSED (direct and/or gateway as selected)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
