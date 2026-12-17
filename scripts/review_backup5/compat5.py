#!/usr/bin/env python3
"""Manifest compatibility between the branch and the pre-fix binary."""
import json
import os
import shutil
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import corrupt5 as C  # noqa: E402
import rb5_util as U  # noqa: E402
from rb5_util import rb, Server, report, sql_backup  # noqa: E402

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup5-run/compat")
OLD = os.environ["ESUYO_OLD_BIN"]
NEW = os.environ["ESUYO_NEW_BIN"]


def cli(binary, args, timeout=180):
    p = subprocess.run([binary, "admin"] + args, capture_output=True, text=True, timeout=timeout)
    return p.returncode, (p.stdout + p.stderr).strip()


def one(name, make_bin, check_bin, marked):
    work = os.path.join(ROOT, name)
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    data = os.path.join(work, "data")
    C.copy_tree(C.build_pristine(), data)
    rb.ROOT = work
    s = None
    try:
        if make_bin == "new":
            os.environ["ESUYO_BIN"] = NEW
            rb.BIN = NEW
            s = Server("compat5-" + name, data_dir=data).start()
            dest = os.path.join(work, "bk")
            ok, rows = sql_backup(s, dest, suffix=" ALLOW CORRUPT" if marked else "")
            if not ok:
                raise RuntimeError(str(rows))
        else:
            rc, out = cli(OLD, ["backup", data, os.path.join(work, "bk")])
            if rc != 0:
                raise RuntimeError(out)
            dest = os.path.join(work, "bk")
        binary = NEW if check_bin == "new" else OLD
        vrc, vout = cli(binary, ["verify", dest])
        vdrc, vdout = cli(binary, ["verify", dest, "--deep"])
        target = os.path.join(work, "r")
        rrc, rout = cli(binary, ["restore", dest, target])
        untouched = not os.path.exists(target)
        detail = {"make": make_bin, "check": check_bin, "marked": marked,
                  "verify_rc": vrc, "deep_rc": vdrc, "restore_rc": rrc,
                  "target_untouched": untouched, "vout": vout[-200:], "rout": rout[-200:]}
        if marked:
            # An old reader must not silently accept a corrupt-marked backup.
            good = vrc != 0 and rrc != 0 and untouched
        else:
            good = vrc == 0 and vdrc == 0 and rrc == 0 and not untouched
        report("compat", name, "PASS" if good else "FAIL", json.dumps(detail, default=str))
    except Exception as e:
        report("compat", name, "FAIL", repr(e))
    finally:
        if s:
            try:
                s.stop()
            except Exception:
                pass


def main():
    one("old-offline-to-new", "old", "new", False)
    one("new-online-to-old", "new", "old", False)
    one("new-marked-to-old", "new", "old", True)
    print("COMPAT5-DONE", flush=True)


if __name__ == "__main__":
    main()
