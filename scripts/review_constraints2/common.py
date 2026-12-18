"""Shared helpers for the constraints2 independent re-review.

PostgreSQL 18.7 is the oracle; esuyo-server is the target.  Ports are taken
from the environment (PG_PORT / ES_PORT) so the same harness works for
standalone, manual-replication and Raft nodes.
"""
import os
import re
import time
import uuid

import psycopg


def pg_port():
    return int(os.environ.get("PG_PORT", "19660"))


def es_port():
    return int(os.environ.get("ES_PORT", "19661"))


def connect_es(port=None, user="esuyo", dbname="esuyo", autocommit=True, host="127.0.0.1"):
    return psycopg.connect(host=host, port=port or es_port(), user=user,
                           dbname=dbname, autocommit=autocommit)


def connect_pg(port=None, autocommit=True):
    return psycopg.connect(host="127.0.0.1", port=port or pg_port(),
                           user="postgres", dbname="postgres", autocommit=autocommit)


def connect_pair():
    return connect_pg(), connect_es()


def to_pg_sql(sql):
    """Translate engine type aliases to PostgreSQL spellings."""
    sql = re.sub(r"\bLONG\b", "BIGINT", sql)
    sql = re.sub(r"\bSYMBOL\b", "TEXT", sql)
    return sql


def exec_step(conn, sql, params=None, fetch=True):
    t0 = time.time()
    try:
        with conn.cursor() as c:
            if params is not None:
                c.execute(sql, params)
            else:
                c.execute(sql)
            rows = []
            if fetch and c.description is not None:
                try:
                    rows = c.fetchall()
                except Exception:
                    rows = []
            tag = c.statusmessage if c.statusmessage is not None else ""
            return {"ok": True, "rows": rows, "rowcount": c.rowcount,
                    "status": tag, "ms": round((time.time() - t0) * 1000, 3)}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "sqlstate": getattr(e, "sqlstate", None),
                "message": str(e).splitlines()[0] if str(e) else repr(e),
                "ms": round((time.time() - t0) * 1000, 3)}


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
    return sorted((norm_row(r) for r in rows),
                  key=lambda r: tuple("" if x is None else x for x in r))


def outcome(r, with_rows=False):
    """Compact comparable outcome of an exec_step result."""
    if not r["ok"]:
        return ("ERR", r.get("sqlstate"), r.get("message", "")[:60])
    rows = norm_rows(r.get("rows", [])) if with_rows else None
    return ("OK", r.get("rowcount"), rows) if with_rows else ("OK", r.get("rowcount"))


def reset_pg_public(pg):
    with pg.cursor() as c:
        c.execute("DROP SCHEMA IF EXISTS public CASCADE")
        c.execute("CREATE SCHEMA public")
        c.execute("GRANT ALL ON SCHEMA public TO public")


def newtag():
    return uuid.uuid4().hex[:8]
