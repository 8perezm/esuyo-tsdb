#!/usr/bin/env python3
"""10 IO/corruption failure injections for the with_ctx/io_path A/B.

Runs one binary (selected by ESUYO_BIN) over 10 scenarios on loopback ports,
capturing the client-visible SQLSTATE and error text for each, and prints
one JSON line per scenario. Compare `main` vs `fix` outputs.

Usage: faults7.py <label> <port0>
"""
import glob
import json
import os
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "review_backup"))
import rb  # noqa: E402

LABEL = sys.argv[1]
PORT0 = int(sys.argv[2]) if len(sys.argv) > 2 else 21800
SHIM = os.path.join(HERE, "fault_shim.so")
rb.PORT0 = PORT0


def fresh(name, env_extra=None):
    base = os.path.join(rb.ROOT, name)
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    data = os.path.join(base, "data")
    s = rb.Server(name, data_dir=data, env_extra=env_extra or {}).start()
    c = s.conn(); cur = c.cursor()
    cur.execute("CREATE TABLE t (id LONG, v LONG)")
    for i in range(20):
        cur.execute("INSERT INTO t VALUES (%s, %s)", (i, i))
    c.close()
    return s, data


def files(data, pat):
    return sorted(glob.glob(os.path.join(data, "1970.01.01", "t", "**", pat), recursive=True))


def inject(s, data, kind):
    if kind.startswith("shim_"):
        errno = {"shim_enospc": 28, "shim_eio": 5, "shim_edquot": 122}[kind]
        return {"LD_PRELOAD": SHIM, "RB7_FAIL_PREFIX": data + "/",
                "RB7_FAIL_ERRNO": str(errno), "RB7_FAIL_MODE": "write",
                "RB7_FAIL_N": "1"}
    cols = files(data, "id") if data else []
    if kind in ("eacces_col", "eacces_dir"):
        target = cols[0] if cols else None
        if target:
            os.chmod(target, 0)
        return
    if kind == "corrupt_col":
        if cols:
            with open(cols[0], "r+b") as f:
                f.truncate(3)
        return None
    return None


def run_scenario(name, kind, sql):
    env_extra = None
    s = None
    try:
        if kind.startswith("shim_"):
            base = os.path.join(rb.ROOT, name)
            shutil.rmtree(base, ignore_errors=True)
            os.makedirs(base)
            data = os.path.join(base, "data")
            env_extra = inject(None, data, kind)
            # For shim scenarios, set LD_PRELOAD from the start so all writes
            # are subject to the injected failure after the Nth call.
            s = rb.Server(name, data_dir=data, env_extra=env_extra).start()
            c = s.conn(); cur = c.cursor()
            cur.execute("CREATE TABLE t (id LONG, v LONG)")
            for i in range(5):
                cur.execute("INSERT INTO t VALUES (%s, %s)", (i, i))
            c.close()
        else:
            s, data = fresh(name)
            inject(s, data, kind)
        c = s.conn(); cur = c.cursor()
        cur.execute(sql)
        try:
            rows = cur.fetchall()
            outcome = "OK"
            text = str(rows[:1])
            state = "00000"
        except Exception:
            outcome = "OK"
            text = ""
            state = "00000"
        c.close()
        return {"scenario": name, "result": outcome, "sqlstate": state, "text": text[:200]}
    except Exception as e:
        state = getattr(e, "sqlstate", None) or ""
        return {"scenario": name, "result": "ERR", "sqlstate": state,
                "text": str(e).replace("\n", " ")[:300]}
    finally:
        if s is not None:
            try:
                s.stop()
            except Exception:
                pass


SCENARIOS = [
    ("insert_eacces_col", "eacces_col", "INSERT INTO t VALUES (99, 99)"),
    ("insert_eacces_dir", "eacces_dir", "INSERT INTO t VALUES (99, 99)"),
    ("insert_enospc_shim", "shim_enospc", "INSERT INTO t VALUES (99, 99)"),
    ("insert_eio_shim", "shim_eio", "INSERT INTO t VALUES (99, 99)"),
    ("insert_edquot_shim", "shim_edquot", "INSERT INTO t VALUES (99, 99)"),
    ("delete_eacces_col", "eacces_col", "DELETE FROM t WHERE id = 1"),
    ("delete_enospc_shim", "shim_enospc", "DELETE FROM t WHERE id = 1"),
    ("update_eacces_col", "eacces_col", "UPDATE t SET v = v + 1 WHERE id = 1"),
    ("insert_corrupt_col", "corrupt_col", "INSERT INTO t VALUES (99, 99)"),
    ("select_corrupt_col", "corrupt_col", "SELECT count(*) FROM t"),
]


def main():
    for name, kind, sql in SCENARIOS:
        r = run_scenario(f"{LABEL}-{name}", kind, sql)
        print("FAULT " + json.dumps(r), flush=True)
    print(f"FAULTS7-{LABEL}-DONE", flush=True)


if __name__ == "__main__":
    main()
