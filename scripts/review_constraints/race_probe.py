"""Concurrency race: INSERT vs ALTER ADD CONSTRAINT / SET NOT NULL.

Builds a moderately large table on esuyo-server, runs ALTER validation in
one connection while another inserts a violating row.  If the violating
row survives once the constraint is published, the ALTER validation and
publish are not serialized against writes.
"""
import json
import os
import sys
import threading
import time
import uuid

import psycopg

from common import env_ports


def connect_es():
    _, es_port = env_ports()
    return psycopg.connect(host="127.0.0.1", port=es_port, user="esuyo",
                           dbname="esuyo", autocommit=True)


def make_table(conn, t, rows):
    with conn.cursor() as c:
        c.execute(f"CREATE TABLE {t} (ts TIMESTAMP, id LONG, v LONG)")
        with c.copy(f"COPY {t} (ts, id, v) FROM STDIN") as cp:
            buf = []
            for i in range(rows):
                buf.append(f"2020-01-01 00:00:00\t{i}\t1\n")
                if len(buf) >= 20000:
                    cp.write("".join(buf))
                    buf.clear()
            if buf:
                cp.write("".join(buf))


def one_trial(kind, rows, delay, idx):
    conn = connect_es()
    t = f"race_{kind}_{idx}_{uuid.uuid4().hex[:4]}"
    make_table(conn, t, rows)
    res = {"trial": idx, "kind": kind, "rows": rows, "delay_ms": delay * 1000}
    alter_err = []

    def run_alter():
        c2 = connect_es()
        try:
            with c2.cursor() as c:
                if kind == "check":
                    c.execute(f"ALTER TABLE {t} ADD CONSTRAINT ck CHECK (v > 0)")
                else:
                    c.execute(f"ALTER TABLE {t} ALTER COLUMN v SET NOT NULL")
            alter_err.append({"ok": True})
        except Exception as e:  # noqa: BLE001
            alter_err.append({"ok": False, "sqlstate": getattr(e, "sqlstate", None),
                              "message": str(e).splitlines()[0] if str(e) else repr(e)})
        finally:
            c2.close()

    th = threading.Thread(target=run_alter)
    th.start()
    time.sleep(delay)
    ins = None
    try:
        with conn.cursor() as c:
            if kind == "check":
                c.execute(f"INSERT INTO {t} (ts, id, v) VALUES ('2020-01-01 00:00:00', {rows + idx + 1}, -1)")
            else:
                c.execute(f"INSERT INTO {t} (ts, id, v) VALUES ('2020-01-01 00:00:00', {rows + idx + 1}, NULL)")
        ins = {"ok": True}
    except Exception as e:  # noqa: BLE001
        ins = {"ok": False, "sqlstate": getattr(e, "sqlstate", None),
               "message": str(e).splitlines()[0] if str(e) else repr(e)}
    th.join()
    res["alter"] = alter_err[0] if alter_err else None
    res["insert_during"] = ins
    with conn.cursor() as c:
        if kind == "check":
            c.execute(f"SELECT count(*) FROM {t} WHERE v <= 0")
        else:
            c.execute(f"SELECT count(*) FROM {t} WHERE v IS NULL")
        res["violating_rows_after"] = c.fetchone()[0]
        # Does the published constraint reject a fresh violating insert?
        probe_err = None
        try:
            with conn.cursor() as c2:
                if kind == "check":
                    c2.execute(f"INSERT INTO {t} (ts, id, v) VALUES ('2020-01-02 00:00:00', 999999999, -2)")
                else:
                    c2.execute(f"INSERT INTO {t} (ts, id, v) VALUES ('2020-01-02 00:00:00', 999999999, NULL)")
            probe_err = {"ok": True}
        except Exception as e:  # noqa: BLE001
            probe_err = {"ok": False, "sqlstate": getattr(e, "sqlstate", None),
                         "message": str(e).splitlines()[0] if str(e) else repr(e)}
        res["probe_after"] = probe_err
        c.execute(f"SELECT count(*) FROM information_schema.table_constraints WHERE table_name='{t}' AND constraint_name='ck'")
        res["ck_catalog"] = c.fetchone()[0]
    try:
        with conn.cursor() as c:
            c.execute(f"DROP TABLE {t}")
    except Exception:
        pass
    conn.close()
    return res


def main():
    kind = sys.argv[1] if len(sys.argv) > 1 else "check"
    rows = int(sys.argv[2]) if len(sys.argv) > 2 else 150000
    delays_ms = [float(x) for x in (sys.argv[3].split(",") if len(sys.argv) > 3 else ["0", "2", "10", "30", "80"])]
    out = []
    for i, d_ms in enumerate(delays_ms):
        out.append(one_trial(kind, rows, d_ms / 1000.0, i))
        print(json.dumps(out[-1]), flush=True)


if __name__ == "__main__":
    main()
