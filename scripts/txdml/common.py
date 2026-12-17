"""Shared process/connection helpers for the transactional DML proof harness."""

from __future__ import annotations

import contextlib
import getpass
import os
import signal
import socket
import subprocess
import time
from decimal import Decimal
from pathlib import Path
from typing import Iterator

HOME = Path.home()
BENCH = HOME / "bench"
PGBIN = Path(
    os.environ.get("TXDML_PGBIN", str(BENCH / "tools/pgserver/usr/lib/postgresql/18/bin"))
)
PGLIB = [
    str(BENCH / "tools/pgserver/usr/lib/x86_64-linux-gnu"),
    str(BENCH / "tools/libpq/usr/lib/x86_64-linux-gnu"),
]
PYCLIENT = str(BENCH / "pyclient")
ESUYO_BIN = Path(
    os.environ.get("TXDML_ESUYO_BIN", str(BENCH / "wt-feat-txdml-srv/target/debug/esuyo-server"))
)
OLD_BIN = Path(os.environ.get("TXDML_OLD_BIN", str(BENCH / "review-int14/esuyo-server")))
PGUSER = os.environ.get("TXDML_PGUSER") or os.environ.get("USER") or getpass.getuser()


def pg_env() -> dict[str, str]:
    env = os.environ.copy()
    old = env.get("LD_LIBRARY_PATH")
    env["LD_LIBRARY_PATH"] = ":".join(PGLIB) + ((":" + old) if old else "")
    env["PATH"] = str(PGBIN) + ":" + env.get("PATH", "")
    return env


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@contextlib.contextmanager
def deadline(seconds: float, what: str) -> Iterator[None]:
    def handler(signum, frame):
        raise TimeoutError(f"timed out after {seconds}s: {what}")

    old = signal.signal(signal.SIGALRM, handler)
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, old)


def wait_pg(port: int, timeout_s: float = 30.0) -> None:
    import psycopg

    deadline_at = time.time() + timeout_s
    last = None
    while time.time() < deadline_at:
        try:
            c = psycopg.connect(
                host="127.0.0.1",
                port=port,
                user=PGUSER,
                dbname="postgres",
                connect_timeout=2,
                autocommit=True,
            )
            c.close()
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(0.2)
    raise RuntimeError(f"PostgreSQL on {port} did not become ready: {last}")


def wait_esuyo(port: int, proc: subprocess.Popen | None, log: Path, timeout_s: float = 40.0) -> None:
    import psycopg

    deadline_at = time.time() + timeout_s
    last = None
    while time.time() < deadline_at:
        if proc is not None and proc.poll() is not None:
            break
        try:
            c = psycopg.connect(
                host="127.0.0.1",
                port=port,
                user="esuyo",
                dbname="esuyo",
                connect_timeout=2,
                autocommit=True,
            )
            c.close()
            return
        except Exception as exc:  # noqa: BLE001
            last = exc
            time.sleep(0.15)
    tail = ""
    if log.exists():
        tail = log.read_text(errors="replace")[-4000:]
    raise RuntimeError(f"esuyo server on {port} did not become ready: {last}\n{tail}")


class PgServer:
    def __init__(self, basedir: Path, port: int, proc: subprocess.Popen):
        self.basedir = basedir
        self.pgdata = basedir / "pgdata"
        self.sockdir = basedir / "pgsock"
        self.port = port
        self.proc = proc
        self.log = basedir / "pg.log"

    def connect(self, autocommit: bool = True):
        import psycopg

        return psycopg.connect(
            host="127.0.0.1",
            port=self.port,
            user=PGUSER,
            dbname="postgres",
            autocommit=autocommit,
            connect_timeout=5,
        )

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGINT)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)


class EsuyoServer:
    def __init__(self, basedir: Path, port: int, proc: subprocess.Popen, data_dir: Path, log: Path, extra: list[str]):
        self.basedir = basedir
        self.port = port
        self.proc = proc
        self.data_dir = data_dir
        self.log = log
        self.extra = extra

    def connect(self, autocommit: bool = True):
        import psycopg

        return psycopg.connect(
            host="127.0.0.1",
            port=self.port,
            user="esuyo",
            dbname="esuyo",
            autocommit=autocommit,
            connect_timeout=5,
        )

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)

    def kill9(self) -> None:
        if self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=5)


def start_pg(basedir: Path, port: int | None = None) -> PgServer:
    port = port or free_port()
    basedir.mkdir(parents=True, exist_ok=True)
    pgdata = basedir / "pgdata"
    sockdir = basedir / "pgsock"
    sockdir.mkdir(exist_ok=True)
    env = pg_env()
    log = basedir / "pg.log"
    if not (pgdata / "PG_VERSION").exists():
        pgdata.mkdir(parents=True, exist_ok=True)
        with log.open("ab") as lf:
            subprocess.run(
                [
                    str(PGBIN / "initdb"),
                    "-D",
                    str(pgdata),
                    "--encoding=UTF8",
                    "--no-locale",
                    "--auth=trust",
                    "--no-instructions",
                    "--no-sync",
                ],
                env=env,
                stdout=lf,
                stderr=subprocess.STDOUT,
                check=True,
                timeout=120,
            )
    # Ensure no stale postmaster from an earlier run on this data directory.
    subprocess.run(
        [str(PGBIN / "pg_ctl"), "-D", str(pgdata), "-m", "immediate", "stop"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        check=False,
        timeout=30,
    )
    log = basedir / "pg.log"
    lf = log.open("ab")
    args = [
        str(PGBIN / "postgres"),
        "-D",
        str(pgdata),
        "-p",
        str(port),
        "-k",
        str(sockdir),
        "-h",
        "127.0.0.1",
        "-c",
        "fsync=off",
        "-c",
        "synchronous_commit=off",
        "-c",
        "timezone=UTC",
        "-c",
        "jit=off",
        "-c",
        "io_method=sync",
    ]
    proc = subprocess.Popen(args, env=env, stdout=lf, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    try:
        wait_pg(port)
    except Exception:
        proc.kill()
        lf.close()
        raise
    return PgServer(basedir, port, proc)


def start_esuyo(
    basedir: Path,
    port: int | None = None,
    data_dir: Path | None = None,
    binary: Path | None = None,
    extra: list[str] | None = None,
    log_name: str = "esuyo.log",
    ready_timeout: float = 40.0,
) -> EsuyoServer:
    port = port or free_port()
    basedir.mkdir(parents=True, exist_ok=True)
    data_dir = data_dir or (basedir / "esuyo-data")
    data_dir.mkdir(parents=True, exist_ok=True)
    log = basedir / log_name
    extra = list(extra or [])
    binary = Path(binary) if binary else ESUYO_BIN
    args = [
        str(binary),
        "--data-dir",
        str(data_dir),
        "--listen",
        f"127.0.0.1:{port}",
        "--auth",
        "trust",
        "--user",
        "esuyo",
        "--wal-sync",
        "batch",
    ] + extra
    lf = log.open("ab")
    proc = subprocess.Popen(args, stdout=lf, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    try:
        wait_esuyo(port, proc, log, timeout_s=ready_timeout)
    except Exception:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        lf.close()
        raise
    return EsuyoServer(basedir, port, proc, data_dir, log, extra)


def restart_esuyo(srv: EsuyoServer, extra: list[str] | None = None) -> EsuyoServer:
    srv.stop()
    return start_esuyo(
        srv.basedir,
        data_dir=srv.data_dir,
        binary=ESUYO_BIN,
        extra=srv.extra if extra is None else extra,
        log_name=srv.log.name,
    )


def pg_version(env: dict[str, str] | None = None) -> str:
    out = subprocess.run(
        [str(PGBIN / "postgres"), "--version"],
        env=env or pg_env(),
        capture_output=True,
        text=True,
        check=True,
        timeout=20,
    )
    return out.stdout.strip()


def exec_sql(conn, sql: str, timeout: float = 20.0):
    """Run one statement, returning (rows or None, rowcount)."""
    if os.environ.get("TXDML_TRACE"):
        port = getattr(getattr(conn, "info", None), "port", "?")
        print(f"[{port}] {sql}", flush=True)
    with deadline(timeout, sql[:100]):
        cur = conn.execute(sql)
        if cur.description is None:
            return None, cur.rowcount
        return [tuple(r) for r in cur.fetchall()], cur.rowcount


def norm_val(v):
    if v is None:
        return None
    if isinstance(v, bool):
        return v
    if isinstance(v, float):
        return round(v, 6)
    if isinstance(v, Decimal):
        return Decimal(v).normalize()
    if isinstance(v, int):
        return v
    return str(v)


def norm_rows(rows):
    if rows is None:
        return None
    return sorted(tuple(norm_val(v) for v in r) for r in rows)


def sql_lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"
