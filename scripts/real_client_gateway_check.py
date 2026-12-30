"""Run the unchanged real-client scripts THROUGH esuyo-gateway.

Starts a real 3-node cluster (leader + 2 replicas, trust auth) and an
esuyo-gateway (trust client auth, trust backend auth) as child
processes, then runs:

  * scripts/check_psycopg.py  (psycopg 3, venv python)
  * scripts/JdbcCheck.java    (pgjdbc 42.7.4, JDK 21 javac/java)

both pointed at the GATEWAY port, unchanged. Every child process is
killed by PID in the finally guard. Client tool paths are verified
first; the run aborts if any is missing.

Usage:  python scripts/real_client_gateway_check.py [--raft]
        (set ESUYO_CLIENTS_DIR to the clients directory holding venv/, jdk/
        and jar/; ESUYO_TARGET overrides the cargo target dir)

--raft runs the identical client checks against a 3-node Raft
cluster (automatic election, no --role/--follow) behind the gateway.
"""
import os
import pathlib
import shutil
import subprocess
import sys
import time

import psycopg

CLIENTS = pathlib.Path(
    os.environ.get("ESUYO_CLIENTS_DIR", str(pathlib.Path.home() / ".esuyo-clients"))
)
VENV_PY = CLIENTS / "venv" / "Scripts" / "python.exe"
JAVA_BIN = CLIENTS / "jdk" / "jdk-21.0.13.1+2" / "bin" / "java.exe"
JAVAC_BIN = CLIENTS / "jdk" / "jdk-21.0.13.1+2" / "bin" / "javac.exe"
JAR = CLIENTS / "jar" / "postgresql-42.7.4.jar"

BIN_DIR = pathlib.Path(os.environ.get("ESUYO_TARGET", str(pathlib.Path.home() / ".cargo" / "target"))) / "release"  # ESUYO_TARGET overrides the cargo target dir (default: ~/.cargo/target)
EXE = str(BIN_DIR / "esuyo-server.exe")
GW_EXE = str(BIN_DIR / "esuyo-gateway.exe")

L_PG, L_REPL = 26432, 26433
R1_PG, R1_REPL = 26532, 26533
R2_PG, R2_REPL = 26632, 26633
GW_PG = 26732

SCRIPTS = pathlib.Path(__file__).parent
ROOT = SCRIPTS / "work-realclients"


def wait_pg(port, name, proc, root):
    for _ in range(150):
        if proc.poll() is not None:
            tail = (root / f"{name}.log").read_text(errors="replace")[-500:]
            raise SystemExit(f"{name} exited ({proc.returncode}) before listening:\n{tail}")
        try:
            psycopg.connect(
                f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=2",
                autocommit=True,
            ).close()
            return
        except Exception:
            time.sleep(0.2)
    raise SystemExit(f"{name} did not come up on port {port}")


def main():
    raft_mode = "--raft" in sys.argv[1:]
    for p in (VENV_PY, JAVA_BIN, JAVAC_BIN, JAR, pathlib.Path(EXE), pathlib.Path(GW_EXE)):
        if not p.exists():
            raise SystemExit(f"required path missing, STOP: {p}")
    for s in ("check_psycopg.py", "JdbcCheck.java"):
        if not (SCRIPTS / s).exists():
            raise SystemExit(f"required script missing, STOP: {SCRIPTS / s}")

    if ROOT.exists():
        shutil.rmtree(ROOT)
    ROOT.mkdir(parents=True)
    sec = ROOT / "secret.txt"
    sec.write_text("realclient-secret")
    procs = []

    def spawn(args, name):
        log = open(ROOT / f"{name}.log", "ab")
        p = subprocess.Popen(args, stdout=log, stderr=log)
        procs.append((name, p))
        print(f"  started {name} pid={p.pid}")
        return p

    try:
        leader_repl = f"127.0.0.1:{L_REPL}"
        raft_peers = []
        for pid, pg_x, repl_x in [(1, L_PG, L_REPL), (2, R1_PG, R1_REPL), (3, R2_PG, R2_REPL)]:
            raft_peers += ["--raft-peer", f"{pid}=127.0.0.1:{pg_x}@127.0.0.1:{repl_x}"]
        for name, pg, repl, role, follow, raft_id in [
            ("leader", L_PG, L_REPL, "leader", None, 1),
            ("r1", R1_PG, R1_REPL, "replica", leader_repl, 2),
            ("r2", R2_PG, R2_REPL, "replica", leader_repl, 3),
        ]:
            if raft_mode:
                args = [
                    EXE,
                    "--data-dir", str(ROOT / name),
                    "--listen", f"127.0.0.1:{pg}",
                    "--auth", "trust",
                    "--raft-id", str(raft_id),
                    "--raft-listen", f"127.0.0.1:{repl}",
                    "--raft-election-timeout-ms", "1000-2000",
                    "--raft-heartbeat-ms", "150",
                    "--cluster-secret-file", str(sec),
                ] + raft_peers
            else:
                args = [
                    EXE,
                    "--data-dir", str(ROOT / name),
                    "--listen", f"127.0.0.1:{pg}",
                    "--auth", "trust",
                    "--role", role,
                    "--repl-listen", f"127.0.0.1:{repl}",
                    "--cluster-secret-file", str(sec),
                ]
                if follow:
                    args += ["--follow", follow]
            p = spawn(args, name)
            wait_pg(pg, name, p, ROOT)

        gw_args = [
            GW_EXE,
            "--listen", f"127.0.0.1:{GW_PG}",
            "--auth", "trust",
            "--backend-auth", "trust",
            "--backend-user", "esuyo",
            "--cluster-secret-file", str(sec),
            "--poll-interval-ms", "200",
            "--node", f"127.0.0.1:{L_PG}@127.0.0.1:{L_REPL}",
            "--node", f"127.0.0.1:{R1_PG}@127.0.0.1:{R1_REPL}",
            "--node", f"127.0.0.1:{R2_PG}@127.0.0.1:{R2_REPL}",
        ]
        gp = spawn(gw_args, "gateway")
        wait_pg(GW_PG, "gateway", gp, ROOT)
        # First leader polls (+ automatic election in raft mode).
        time.sleep(5.0 if raft_mode else 1.0)

        print("[real-clients] psycopg 3 through gateway (scripts/check_psycopg.py, unchanged)")
        dsn = (
            f"host=127.0.0.1 port={GW_PG} dbname=esuyo user=esuyo "
            "password=esuyo-test-pw"
        )
        r = subprocess.run(
            [str(VENV_PY), str(SCRIPTS / "check_psycopg.py"), dsn],
            capture_output=True, text=True, timeout=300,
        )
        print("\n".join((r.stdout + r.stderr).splitlines()[-15:]))
        print(f"  psycopg exit={r.returncode}")
        assert r.returncode == 0, "psycopg check FAILED through gateway"

        print("[real-clients] pgjdbc through gateway (scripts/JdbcCheck.java, unchanged)")
        classes = ROOT / "classes"
        classes.mkdir()
        c = subprocess.run(
            [str(JAVAC_BIN), "-cp", str(JAR), "-d", str(classes),
             str(SCRIPTS / "JdbcCheck.java")],
            capture_output=True, text=True, timeout=120,
        )
        if c.returncode != 0:
            print(c.stdout[-2000:], c.stderr[-2000:])
            raise SystemExit("javac failed")
        r = subprocess.run(
            [str(JAVA_BIN), "-cp", f"{JAR};{classes}", "JdbcCheck",
             "127.0.0.1", str(GW_PG), "esuyo", "esuyo-test-pw"],
            capture_output=True, text=True, timeout=300,
        )
        print("\n".join((r.stdout + r.stderr).splitlines()[-15:]))
        print(f"  jdbc exit={r.returncode}")
        assert r.returncode == 0, "JDBC check FAILED through gateway"

        print("ALL REAL-CLIENT GATEWAY CHECKS PASSED")
    finally:
        for name, p in procs:
            if p.poll() is None:
                subprocess.run(["taskkill", "/F", "/PID", str(p.pid)], capture_output=True)
                print(f"  cleaned up {name} (pid {p.pid})")


if __name__ == "__main__":
    main()
