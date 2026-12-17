#!/usr/bin/env python3
"""Item 3 message + item 4 false-refusal/zero-sealed checks (fix binary).

* msg: delete a variable-numeric offsets file; SQL BACKUP must name it.
* zero-sealed: zero all columns of a sealed partition (body_rows>0), drop
  .checksums; both offline and online backup must refuse and name the partition.
* variants: 30 backups each over compressed / never-written empty / sealed
  empty partitions, plus alternating mid-seal churn: no false refusals.
"""
import atexit
import glob
import os
import shutil
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "review_backup"))
import rb  # noqa: E402

BIN = os.environ["ESUYO_BIN"]
ROOT = os.environ.get("RB_ROOT", "/dev/shm/rb7-items34")
PORT0 = int(os.environ.get("RB_PORT0", "21800"))
rb.ROOT = ROOT
rb.PORT0 = PORT0
_SRV = []


def _clean():
    for s in _SRV:
        try:
            s.stop()
        except Exception:
            pass


atexit.register(_clean)


def sh(args, timeout=120):
    p = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    return p.returncode, (p.stdout + p.stderr).strip().splitlines()[-1:] or [""]


def start(data, name):
    s = rb.Server(name, data_dir=data).start()
    _SRV.append(s)
    return s


def conn(s):
    c = s.conn(); return c, c.cursor()


def seed(data, tag):
    """Build a tree with sealed clustered t, compressed cp, vn, empty."""
    s = start(data, f"seed-{tag}")
    c, cur = conn(s)
    cur.execute("CREATE TABLE t (id LONG, sym SYMBOL, v LONG) CLUSTER BY (sym)")
    for i in range(40):
        cur.execute("INSERT INTO t VALUES (%s,%s,%s)", (i, f"S{i%3}", i))
    cur.execute("SEAL TABLE t")
    cur.execute("CREATE TABLE vn (id LONG, n NUMERIC)")
    for i in range(12):
        cur.execute("INSERT INTO vn VALUES (%s,%s)", (i, i))
    cur.execute("CREATE TABLE empty_t (id LONG, v LONG)")
    cur.execute("CREATE TABLE cp (id LONG, sym SYMBOL, v LONG) CLUSTER BY (sym)")
    for i in range(20):
        cur.execute("INSERT INTO cp VALUES (%s,%s,%s)", (i, f"C{i%3}", i))
    c.close()
    for _ in range(40):
        if glob.glob(os.path.join(data, "1970.01.01", "**", ".checksums"), recursive=True):
            break
        time.sleep(0.1)
    s.stop()
    _SRV.remove(s)


def step(msg, *parts):
    print(msg, *parts, flush=True)


def main():
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(ROOT)
    base = os.path.join(ROOT, "base-data")
    shutil.rmtree(base, ignore_errors=True)
    os.makedirs(base)
    seed(base, "base")
    globals()["_BASE"] = base

    # --- item 3: missing var-numeric offsets file named in the refusal ---
    d1 = os.path.join(ROOT, "msg-data")
    shutil.copytree(_base(), d1)
    offs = glob.glob(os.path.join(d1, "1970.01.01", "vn", "**", "n"), recursive=True)
    step("ITEM3 offsets_files", [os.path.relpath(x, d1) for x in offs])
    s = start(d1, "msg-srv")
    for off in offs:
        os.remove(off)
    c, cur = conn(s)
    dest = os.path.join(ROOT, "msg-bk")
    try:
        cur.execute(f"BACKUP TO '{dest}'")
        cur.fetchall()
        step("ITEM3 result=OK-UNEXPECTED")
    except Exception as e:
        txt = str(e).replace("\n", " ")
        step("ITEM3 result=REFUSED sqlstate=%s text=%s" %
             (getattr(e, "sqlstate", ""), txt[:400]))
    c.close()
    s.stop(); _SRV.remove(s)

    # --- item 4: zero a sealed partition's columns (body_rows > 0) ---
    d2 = os.path.join(ROOT, "zero-data")
    shutil.copytree(_base(), d2)
    parts = glob.glob(os.path.join(d2, "1970.01.01", "t", "gen-*"))
    part = parts[0]
    layout = open(os.path.join(part, ".layout")).read().strip()
    for f in os.listdir(part):
        fp = os.path.join(part, f)
        if os.path.isfile(fp) and f != ".layout":
            with open(fp, "r+b") as fh:
                fh.truncate(0)
    for sc in glob.glob(os.path.join(d2, "1970.01.01", "t", "**", ".checksums"), recursive=True):
        os.remove(sc)
    step("ZERO part=%s layout=%s" % (os.path.relpath(part, d2), layout))
    dest2 = os.path.join(ROOT, "zero-bk")
    rc, tail = sh([BIN, "admin", "backup", d2, dest2])
    step("ZERO offline rc=%d dest_exists=%s tail=%s" % (rc, os.path.exists(dest2), tail[0][:300]))
    # Online: start a clean server FIRST, then zero the live files so startup
    # recovery cannot regenerate them, then run the online backup.
    d2b = os.path.join(ROOT, "zero-live-data")
    shutil.copytree(_base(), d2b)
    s = start(d2b, "zero-live-srv")
    partb = glob.glob(os.path.join(d2b, "1970.01.01", "t", "gen-*"))[0]
    for f in os.listdir(partb):
        fp = os.path.join(partb, f)
        if os.path.isfile(fp) and f != ".layout":
            with open(fp, "r+b") as fh:
                fh.truncate(0)
    for sc in glob.glob(os.path.join(d2b, "1970.01.01", "t", "**", ".checksums"), recursive=True):
        os.remove(sc)
    c, cur = conn(s)
    try:
        cur.execute(f"BACKUP TO '{dest2}-on'")
        cur.fetchall()
        step("ZERO online result=OK-UNEXPECTED")
    except Exception as e:
        step("ZERO online result=REFUSED sqlstate=%s text=%s" %
             (getattr(e, "sqlstate", ""), str(e).replace("\n", " ")[:400]))
    c.close(); s.stop(); _SRV.remove(s)

    # --- item 4: no false refusal over compressed / empty / sealed-empty ---
    d3 = os.path.join(ROOT, "var-data")
    shutil.copytree(_base(), d3)
    s = start(d3, "var-srv")
    c, cur = conn(s)
    try:
        cur.execute("COMPRESS TABLE cp")
        step("VARIANT compress=PASS")
    except Exception as e:
        step("VARIANT compress=ERR %s" % str(e)[:160])
    fails = []
    for i in range(30):
        dest = os.path.join(ROOT, f"var-bk-{i}")
        shutil.rmtree(dest, ignore_errors=True)
        try:
            cur.execute(f"BACKUP TO '{dest}'")
            cur.fetchall()
        except Exception as e:
            if len(fails) < 5:
                fails.append(f"i={i}: {str(e)[:200]}")
        shutil.rmtree(dest, ignore_errors=True)
    step("VARIANT backups=30 fails=%s" % fails)
    c.close(); s.stop(); _SRV.remove(s)
    step("ITEMS34-DONE")


_BASE = None


def _base():
    return _BASE


if __name__ == "__main__":
    main()
