"""Crash-kill persistence probe for standalone ALTER constraint changes.

Starts its own esuyo-server on a private data dir/port, builds a
multi-partition table, runs an ALTER while a watcher kills -9 the server
as soon as the standalone ALTER journal appears under <root>/.tx, then
restarts the server (journal roll-forward) and checks whether the
constraint/enforcement half of the ALTER survived.
"""
import datetime
import glob
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import uuid

import psycopg

SRV = os.path.expanduser("~/bench/wt-review-constraints-srv/target/debug/esuyo-server")
WORK = os.path.expanduser("~/bench/wt-review-constraints-srv/work/crash_probe")
PORT = 19655


def connect():
    return psycopg.connect(host="127.0.0.1", port=PORT, user="esuyo",
                           dbname="esuyo", autocommit=True, connect_timeout=2)


def wait_conn(timeout=20.0):
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout:
        try:
            c = connect()
            c.close()
            return
        except Exception as e:  # noqa: BLE001
            last = e
            time.sleep(0.05)
    raise RuntimeError(f"connect timeout: {last}")


def start(data_dir):
    p = subprocess.Popen(
        [SRV, "--data-dir", data_dir, "--listen", f"127.0.0.1:{PORT}",
         "--auth", "trust", "--user", "esuyo"],
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    try:
        wait_conn()
    except Exception:
        if p.poll() is None:
            p.kill()
        err = b""
        try:
            err = p.stderr.read()[:2000]
        except Exception:
            pass
        raise RuntimeError(f"server failed to start: {err!r}")
    return p


def stop_clean(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(timeout=15)
        except subprocess.TimeoutExpired:
            p.kill()
            p.wait(timeout=5)


def q(conn, sql):
    try:
        with conn.cursor() as c:
            c.execute(sql)
            rows = c.fetchall() if c.description else None
            return {"ok": True, "rows": rows, "status": c.statusmessage}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "sqlstate": getattr(e, "sqlstate", None),
                "message": str(e).splitlines()[0] if str(e) else repr(e)}


def build_table(data_dir, table, n_dates=300, rows_per_date=40):
    """Create table + COPY spanning many partitions so apply_now takes long enough."""
    root = data_dir
    c = connect()
    r = q(c, f"CREATE TABLE {table} (ts TIMESTAMP, id LONG, v LONG)")
    assert r["ok"], r
    days = []
    buf = []
    rid = 0
    base = datetime.date(2020, 1, 1)
    for d in range(n_dates):
        day = base + datetime.timedelta(days=d)
        ts = day.isoformat() + " 00:00:00"
        for _ in range(rows_per_date):
            buf.append(f"{ts}\t{rid}\t1\n")
            rid += 1
    with c.cursor() as cur:
        with cur.copy(f"COPY {table} (ts, id, v) FROM STDIN") as cp:
            cp.write("".join(buf))
    c.close()
    return rid


def watcher_kill_on_journal(p, data_dir, seen):
    tx = os.path.join(data_dir, ".tx")
    deadline = time.time() + 30
    while time.time() < deadline:
        if p.poll() is not None:
            return
        try:
            names = os.listdir(tx)
        except FileNotFoundError:
            names = []
        hit = [n for n in names if n.startswith("alter-")]
        if hit:
            seen["journal_seen"] = hit
            # record sidecar state at the moment we kill
            seen["constraints_at_kill"] = sorted(
                os.path.basename(x) for x in glob.glob(os.path.join(data_dir, "*.constraints")))
            try:
                os.kill(p.pid, 9)
            except ProcessLookupError:
                pass
            return
        time.sleep(0.0005)


def run_case(name, table, alter_sql, post_checks):
    data_dir = os.path.join(WORK, f"{name}_{uuid.uuid4().hex[:6]}")
    os.makedirs(os.path.join(data_dir, ".tx"), exist_ok=True)
    out = {"case": name, "data_dir": data_dir, "alter_sql": alter_sql}
    p = start(data_dir)
    try:
        n = build_table(data_dir, table)
        out["rows_loaded"] = n
        seen = {}
        th = threading.Thread(target=watcher_kill_on_journal, args=(p, data_dir, seen))
        th.start()
        alter_res = {}
        try:
            c = connect()
            alter_res = q(c, alter_sql)
            try:
                c.close()
            except Exception:
                pass
        except Exception as e:  # noqa: BLE001
            alter_res = {"ok": False, "client_error": str(e).splitlines()[0] if str(e) else repr(e)}
        th.join(timeout=35)
        try:
            rc = p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            p.kill()
            rc = p.wait(timeout=5)
        out["watcher"] = seen
        out["server_exit_code"] = rc
        out["alter_client"] = alter_res
        out["journal_after_kill"] = [os.path.basename(x) for x in glob.glob(os.path.join(data_dir, ".tx", "alter-*"))]
        out["constraints_after_kill"] = sorted(
            os.path.basename(x) for x in glob.glob(os.path.join(data_dir, "*.constraints")))
    finally:
        if p.poll() is None:
            p.kill()
            p.wait(timeout=5)

    # Restart: journal roll-forward
    p2 = start(data_dir)
    try:
        out["journal_after_restart"] = [os.path.basename(x) for x in glob.glob(os.path.join(data_dir, ".tx", "alter-*"))]
        out["constraints_after_restart"] = sorted(
            os.path.basename(x) for x in glob.glob(os.path.join(data_dir, "*.constraints")))
        c = connect()
        # schema version and columns
        out["info_columns"] = q(
            c, "SELECT column_name, is_nullable, column_default, is_generated, generation_expression "
               f"FROM information_schema.columns WHERE table_name='{table}' ORDER BY ordinal_position")
        out["checks"] = []
        for label, sql in post_checks:
            out["checks"].append({"label": label, "sql": sql, "res": q(c, sql)})
        c.close()
    finally:
        stop_clean(p2)
    return out


def main():
    os.makedirs(WORK, exist_ok=True)
    results = []
    # Case 1: ADD COLUMN ... NOT NULL DEFAULT 7 (schema + enforcement)
    results.append(run_case(
        "addcol_nn",
        "c1",
        "ALTER TABLE c1 ADD COLUMN c LONG NOT NULL DEFAULT 7",
        [
            ("select_probe", "SELECT count(*), count(c) FROM c1"),
            ("insert_omit", "INSERT INTO c1 (ts, id, v) VALUES ('2021-01-01 00:00:00', 1, 1)"),
            ("insert_null", "INSERT INTO c1 (ts, id, c) VALUES ('2021-01-01 00:00:00', 2, NULL)"),
            ("select_null_count", "SELECT count(*) FROM c1 WHERE c IS NULL"),
        ],
    ))
    # Case 2: ADD COLUMN generated (schema + enforcement)
    results.append(run_case(
        "addcol_gen",
        "c2",
        "ALTER TABLE c2 ADD COLUMN g LONG GENERATED ALWAYS AS (v * 2) STORED",
        [
            ("info_g", "SELECT column_name, is_generated, generation_expression "
                       "FROM information_schema.columns WHERE table_name='c2' ORDER BY ordinal_position"),
            ("insert_row", "INSERT INTO c2 (ts, id, v) VALUES ('2021-01-01 00:00:00', 1, 3)"),
            ("select_row", "SELECT id, v, g FROM c2 WHERE id = 1"),
            ("select_nulls", "SELECT count(*), count(g) FROM c2"),
        ],
    ))
    # Case 3: ADD CONSTRAINT CHECK
    results.append(run_case(
        "addcheck",
        "c3",
        "ALTER TABLE c3 ADD CONSTRAINT ck CHECK (v > 0)",
        [
            ("info_tc", "SELECT constraint_name, constraint_type FROM information_schema.table_constraints "
                        "WHERE table_name='c3' ORDER BY constraint_name"),
            ("insert_bad", "INSERT INTO c3 (ts, id, v) VALUES ('2021-01-01 00:00:00', 1, -1)"),
            ("select_rows", "SELECT count(*) FROM c3"),
        ],
    ))
    print(json.dumps(results, indent=1, default=str))


if __name__ == "__main__":
    main()
