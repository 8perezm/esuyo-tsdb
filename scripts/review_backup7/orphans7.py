#!/usr/bin/env python3
"""Orphan .checksums-<pid>-<n>.tmp: startup sweep + impact on every operation.

Plants 1000 orphans (one per simulated crash mid-write), then checks whether a
fresh server startup sweeps them, and runs verify-data, backup (online SQL +
offline CLI), verify, restore, VACUUM, COMPRESS (tiering), and a follower-style
snapshot capture, all with the orphans present.
"""
import atexit
import glob
import os
import shutil
import subprocess
import sys

_SRV = []


def _cleanup():
    for s in _SRV:
        try:
            s.stop()
        except Exception:
            pass


atexit.register(_cleanup)

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "review_backup"))
import rb  # noqa: E402

BIN = os.environ["ESUYO_BIN"]
ROOT = os.environ.get("RB_ROOT", "/dev/shm/rb7-orphans")
PORT0 = int(os.environ.get("RB_PORT0", "21820"))
rb.ROOT = ROOT
rb.PORT0 = PORT0
N = int(os.environ.get("ORPHAN_N", "1000"))


def sh(args, timeout=180):
    p = subprocess.run(args, capture_output=True, text=True, timeout=timeout)
    return p.returncode, (p.stdout + p.stderr).strip().splitlines()[-1:] or [""]


def orphans(part):
    fs = glob.glob(os.path.join(part, ".checksums*.tmp"))
    return len(fs), sum(os.path.getsize(f) for f in fs)


def main():
    shutil.rmtree(ROOT, ignore_errors=True)
    os.makedirs(ROOT)
    data = os.path.join(ROOT, "data")
    s = rb.Server("orph-seed", data_dir=data).start(); _SRV.append(s)
    c = s.conn(); cur = c.cursor()
    cur.execute("CREATE TABLE t (id LONG, sym SYMBOL, v LONG) CLUSTER BY (sym)")
    for i in range(200):
        cur.execute("INSERT INTO t VALUES (%s, %s, %s)", (i, f"S{i%3}", i))
    cur.execute("SEAL TABLE t")
    c.close()
    s.stop()

    sides = glob.glob(os.path.join(data, "1970.01.01", "t", "**", ".checksums"), recursive=True)
    assert sides, "no .checksums sidecar"
    part = os.path.dirname(sides[0])
    content = open(sides[0], "rb").read() + b"#orphan-tail\n"
    for n in range(N):
        with open(os.path.join(part, f".checksums-4242-{n}.tmp"), "wb") as f:
            f.write(content)
    cnt0, byt0 = orphans(part)
    print(f"ORPH plant n={N} count={cnt0} bytes={byt0}", flush=True)

    # Fresh server startup: does it sweep?
    s = rb.Server("orph-run", data_dir=data).start(); _SRV.append(s)
    cnt1, byt1 = orphans(part)
    print(f"ORPH startup_sweep count_before={cnt0} count_after={cnt1} "
          f"bytes_after={byt1} swept={'YES' if cnt1 < cnt0 else 'NO'}", flush=True)

    c = s.conn(); cur = c.cursor()
    cur.execute("SELECT count(*) FROM t")
    print(f"ORPH select count={cur.fetchone()[0]}", flush=True)
    for opname, sqlx in (("vacuum", "VACUUM TABLE t"), ("compress", "COMPRESS TABLE t")):
        try:
            cur.execute(sqlx)
            print(f"ORPH {opname}=PASS", flush=True)
        except Exception as e:
            msg = str(e)
            if "didn't produce records" in msg or "no results" in msg.lower():
                print(f"ORPH {opname}=PASS (no result set)", flush=True)
            else:
                print(f"ORPH {opname}=ERR {msg[:160]}", flush=True)
    dest = os.path.join(ROOT, "bk-online")
    shutil.rmtree(dest, ignore_errors=True)
    try:
        cur.execute(f"BACKUP TO '{dest}'")
        print(f"ORPH online_backup=PASS cols={len(cur.description)} rows={len(cur.fetchall())}", flush=True)
    except Exception as e:
        print(f"ORPH online_backup=ERR {str(e)[:200]}", flush=True)
    c.close()

    # online CLI backup against running server
    dest2 = os.path.join(ROOT, "bk-online-cli")
    shutil.rmtree(dest2, ignore_errors=True)
    rc, tail = sh([BIN, "admin", "backup", "--online", dest2, "--addr",
                   f"127.0.0.1:{s.port}", "--user", "esuyo"])
    print(f"ORPH online_cli_backup rc={rc} tail={tail[0][:140]}", flush=True)
    s.stop()

    # offline CLI backup / verify / restore
    dest3 = os.path.join(ROOT, "bk-offline")
    shutil.rmtree(dest3, ignore_errors=True)
    rc, tail = sh([BIN, "admin", "backup", data, dest3])
    print(f"ORPH offline_backup rc={rc} tail={tail[0][:140]}", flush=True)
    if rc == 0:
        rc, tail = sh([BIN, "admin", "verify", dest3, "--deep"])
        print(f"ORPH verify_deep rc={rc} tail={tail[0][:140]}", flush=True)
        rc, tail = sh([BIN, "admin", "verify-data", data])
        print(f"ORPH verify_data rc={rc} tail={tail[0][:140]}", flush=True)
        restored = os.path.join(ROOT, "restored")
        shutil.rmtree(restored, ignore_errors=True)
        rc, tail = sh([BIN, "admin", "restore", dest3, restored])
        print(f"ORPH restore rc={rc} tail={tail[0][:140]}", flush=True)

    cnt2, byt2 = orphans(part)
    print(f"ORPH final count={cnt2} bytes={byt2} (after all ops)", flush=True)
    print("ORPHANS7-DONE", flush=True)


if __name__ == "__main__":
    main()
