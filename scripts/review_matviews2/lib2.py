#!/usr/bin/env python3
"""Shared helpers for the review-matviews2 independent review harness."""
import os, pathlib, sys, time, random, psycopg

HERE = pathlib.Path(__file__).resolve().parent
MV_DIR = pathlib.Path(os.environ.get("MV_ROOT", str(HERE.parent.parent / "srv")))
BIN = pathlib.Path(os.environ.get("ESUYO_BIN", str(MV_DIR / "target" / "debug" / "esuyo-server")))
WORK = MV_DIR / "work"
PG = dict(host=os.environ.get("PG_HOST", "192.168.5.40"),
          port=int(os.environ.get("PG_PORT", "19560")),
          dbname="postgres", user="postgres", connect_timeout=10)

sys.path.insert(0, str(HERE.parent / "review_matviews"))
from lib import Server, q, try_sql, rows_sorted, free_port  # noqa: E402


class Engine:
    """Wrapper around the round-1 Server that adds restart-on-read."""
    def __init__(self, name, extra_args=(), fresh=True, bin=BIN):
        WORK.mkdir(parents=True, exist_ok=True)
        self.name = name
        self.srv = Server(name, extra_args=extra_args, port=free_port(),
                          data_dir=str(WORK / name), fresh=fresh, bin=bin)
        self.srv.name = name  # lib.py error paths reference self.name
        self._setup()

    def _setup(self):
        self.c = self.srv.conn()

    def restart(self):
        self.srv.kill9()
        self.srv.start()
        self._setup()

    def conn(self):
        return self.srv.conn()

    def dsn(self):
        return self.srv.dsn()

    def stop(self):
        self.srv.stop()

    def alive(self):
        return self.srv.alive()

    def log_tail(self, n=30):
        return self.srv.tail_log(n)


def pg_conn():
    return psycopg.connect(**PG)


def canon(rows):
    """Canonical string form of a psycopg result set, order-insensitive."""
    out = []
    for r in rows or []:
        out.append(tuple("<NULL>" if v is None else str(v) for v in r))
    return sorted(out)


def qrows(c, sql):
    return c.execute(sql).fetchall()
