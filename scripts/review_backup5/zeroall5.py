#!/usr/bin/env python3
"""Sibling case the author flagged as unhandled: a partition whose every
column file is zero-length and whose sidecar has been removed (offline).
"""
import json
import os
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import corrupt5 as C  # noqa: E402
import rb5_util as U  # noqa: E402
from rb5_util import rb, run_cli, cli_verify, cli_restore, report  # noqa: E402

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup5-run/zeroall")


def main():
    work = os.path.join(ROOT, "work")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    data = os.path.join(work, "data")
    C.copy_tree(C.build_pristine(), data)
    # Sealed generation of clustered t.
    target = None
    for dp, txt in C.schema_dirs(data):
        if "qty" in txt and "1970.01.01/t" in dp.replace("\\", "/") and "CURRENT" in os.listdir(dp):
            target = C.storage_of(dp)
            break
    if target is None:
        report("zeroall", "offline", "FAIL", "no sealed t generation found")
        return
    for name in os.listdir(target):
        p = os.path.join(target, name)
        if os.path.isfile(p) and not name.startswith("."):
            open(p, "wb").close()
    sc = os.path.join(target, ".checksums")
    if os.path.isfile(sc):
        os.remove(sc)
    dest = os.path.join(work, "bk")
    rc, out, dur = run_cli(["backup", data, dest], timeout=180)
    detail = {"partition": os.path.relpath(target, data), "rc": rc,
              "dest": os.path.exists(dest), "out": out[-300:]}
    if os.path.exists(dest):
        vok, vout = cli_verify(dest)
        dok, dout = cli_verify(dest, deep=True)
        detail.update(verify_rc0=vok, deep_rc0=dok,
                      tail=(vout[-160:], dout[-160:]))
    # Shipped silently (rc 0 and verify/deep clean) is the flagged gap.
    good = rc != 0 and not os.path.exists(dest)
    report("zeroall", "offline", "PASS" if good else "GAP-SHIPPED", json.dumps(detail, default=str))
    shutil.rmtree(work, ignore_errors=True)


if __name__ == "__main__":
    main()
