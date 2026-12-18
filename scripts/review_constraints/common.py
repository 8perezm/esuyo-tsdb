"""Shared helpers for the independent constraints review (PG 18 vs esuyo).

Connects to a running PostgreSQL 18 oracle and esuyo-server (ports passed
via env variables or CLI).  Everything is deterministic and prints a
JSON-lines record per statement so the harness output can be diffed.
"""
import os
import re
import sys
import time

import psycopg


def to_pg_sql(sql):
    """Translate the engine's SQL type aliases to PostgreSQL spellings.

    The same logical table is created on both servers; only type names
    that PostgreSQL does not accept are mapped (LONG->BIGINT,
    SYMBOL->TEXT).
    """
    sql = re.sub(r"\bLONG\b", "BIGINT", sql)
    sql = re.sub(r"\bSYMBOL\b", "TEXT", sql)
    return sql


def env_ports():
    pg_port = int(os.environ.get("PG_PORT", "19650"))
    es_port = int(os.environ.get("ES_PORT", "19651"))
    return pg_port, es_port


def connect_pair():
    pg_port, es_port = env_ports()
    pg = psycopg.connect(
        host="127.0.0.1", port=pg_port, user="postgres", dbname="postgres",
        autocommit=True,
    )
    es = psycopg.connect(
        host="127.0.0.1", port=es_port, user="esuyo", dbname="esuyo",
        autocommit=True,
    )
    return pg, es


def reset_pg_public(pg):
    # Keep the oracle deterministic between runs.
    with pg.cursor() as c:
        c.execute("DROP SCHEMA IF EXISTS public CASCADE")
        c.execute("CREATE SCHEMA public")
        c.execute("GRANT ALL ON SCHEMA public TO public")


def exec_step(conn, sql, params=None, fetch=True):
    """Run one statement and return a JSON-friendly dict."""
    t0 = time.time()
    try:
        with conn.cursor() as c:
            c.execute(sql, params) if params is not None else c.execute(sql)
            rows = []
            if fetch and c.description is not None:
                try:
                    rows = c.fetchall()
                except Exception:
                    rows = []
            tag = c.statusmessage if c.statusmessage is not None else ""
            return {
                "ok": True,
                "rows": rows,
                "rowcount": c.rowcount,
                "status": tag,
                "ms": round((time.time() - t0) * 1000, 3),
            }
    except Exception as e:  # noqa: BLE001
        return {
            "ok": False,
            "sqlstate": getattr(e, "sqlstate", None),
            "message": str(e).splitlines()[0] if str(e) else repr(e),
            "ms": round((time.time() - t0) * 1000, 3),
        }


def norm_row(row):
    out = []
    for v in row:
        if v is None:
            out.append(None)
        elif isinstance(v, bool):
            out.append("t" if v else "f")
        elif isinstance(v, float):
            if v != v:
                out.append("NaN")
            elif v == float("inf"):
                out.append("Infinity")
            elif v == float("-inf"):
                out.append("-Infinity")
            elif v == 0.0 and str(v).startswith("-"):
                out.append("-0")
            else:
                out.append(repr(v))
        else:
            out.append(str(v))
    return tuple(out)


def norm_rows(rows):
    return sorted((norm_row(r) for r in rows), key=lambda r: tuple("" if x is None else x for x in r))


def run_sql(conn, sql, fetch=True):
    return exec_step(conn, sql, fetch=fetch)
