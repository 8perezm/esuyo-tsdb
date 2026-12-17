#!/usr/bin/env python3
"""Pre-fix unmarked backup (self-consistent manifest, missing column)
must be refused by the new effective-set scan in plain verify/restore.
Also covers zero-length-in-backend and a marked-backup control.
"""
import json
import os
import shutil
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rb5_util as U  # noqa: E402
from rb5_util import rb, Server, cli_verify, cli_restore, run_cli, report, sql_backup  # noqa: E402

ROOT = os.environ.get("RB_ROOT", "/dev/shm/review-backup5-run/unmarked")
os.makedirs(ROOT, exist_ok=True)
rb.ROOT = ROOT
MAN = ".esuyo-backup-manifest"


def build_backup(work):
    data = os.path.join(work, "data")
    os.makedirs(data, exist_ok=True)
    rb.ROOT = work
    s = Server("unmarked5", data_dir=data).start()
    try:
        c = s.conn(); cur = c.cursor()
        cur.execute(rb.CREATE_T)
        for i in range(30):
            rb.ins_t(cur, i)
        cur.execute("SEAL TABLE t")
        dest = os.path.join(work, "src-bk")
        ok, rows = sql_backup(s, dest)
        if not ok or not os.path.isdir(dest):
            raise RuntimeError(f"source backup failed: {rows}")
        return dest
    finally:
        s.stop()


def rewrite_manifest(dst, drop_rel=None, zero_rel=None):
    """Produce a self-consistent v3 manifest with one file dropped (or
    replaced by a zero-length file), exactly like a pre-fix online backup
    of a tree whose column was missing at capture."""
    lines = open(os.path.join(dst, MAN)).read().splitlines()
    body = []
    end = None
    for ln in lines:
        f = ln.split("\t")
        if f[0] == "end":
            end = f
            continue
        if drop_rel and len(f) >= 6 and f[-1] == drop_rel:
            os.remove(os.path.join(dst, "data", *drop_rel.split("/")))
            continue
        if zero_rel and len(f) >= 6 and f[-1] == zero_rel:
            p = os.path.join(dst, "data", *zero_rel.split("/"))
            open(p, "wb").close()
            f[1] = "00000000"        # crc
            f[2] = "0"              # size
            f[4] = rb.crc32c(b"").to_bytes(4, "little").hex()  # placeholder, replaced below
            import hashlib
            f[4] = hashlib.sha256(b"").hexdigest()
            ln = "\t".join(f)
        body.append(ln)
    import hashlib
    crc = rb.crc32c(("\n".join(body) + "\n").encode())
    count = sum(1 for ln in body if ln.split("\t")[0] in ("file", "reffile"))
    total = sum(int(ln.split("\t")[2]) for ln in body
                if ln.split("\t")[0] in ("file", "reffile"))
    body.append(f"end\t{count}\t{total}\t{crc:08x}")
    open(os.path.join(dst, MAN), "w").write("\n".join(body) + "\n")


def pick_column(src_bk):
    """Find the sealed qty column rel path inside backup/data."""
    data = os.path.join(src_bk, "data")
    for dp, _, fs in os.walk(data):
        if ".schema" in fs:
            txt = open(os.path.join(dp, ".schema"), errors="replace").read()
            if "qty" in txt:
                cur = os.path.join(dp, "CURRENT")
                if os.path.isfile(cur):
                    gen = open(cur).read().strip()
                    dp = os.path.join(dp, gen)
                p = os.path.join(dp, "qty")
                if os.path.isfile(p) and os.path.getsize(p) > 0:
                    return os.path.relpath(p, data).replace("\\", "/")
    return None


def case(pristine_backup, name, mode):
    work = os.path.join(ROOT, name)
    shutil.rmtree(work, ignore_errors=True)
    shutil.copytree(pristine_backup, work)
    rel = pick_column(work)
    if not rel:
        report("unmarked", name, "FAIL", "no qty column in source backup")
        return
    rewrite_manifest(work, drop_rel=rel if mode == "drop" else None,
                     zero_rel=rel if mode == "zero" else None)
    detail = {"mode": mode, "rel": rel}
    vok, vout = cli_verify(work)
    dok, dout = cli_verify(work, deep=True)
    target = os.path.join(work, "..", name + "-r")
    shutil.rmtree(target, ignore_errors=True)
    rok, rout = cli_restore(work, target)
    detail.update(verify_rc0=vok, verify_marks="missing" in vout.lower(),
                  deep_rc0=dok, restore_rc0=rok,
                  target_untouched=not os.path.exists(target),
                  vout=vout[-260:], dout=dout[-260:], rout=rout[-260:])
    good = (not vok and not dok and not rok and detail["target_untouched"]
            and ("missing" in vout.lower() or "missing" in rout.lower()))
    report("unmarked", name, "PASS" if good else "FAIL", json.dumps(detail, default=str))
    shutil.rmtree(target, ignore_errors=True)


def control(pristine_backup):
    work = os.path.join(ROOT, "control-healthy")
    shutil.rmtree(work, ignore_errors=True)
    shutil.copytree(pristine_backup, work)
    vok, vout = cli_verify(work)
    dok, dout = cli_verify(work, deep=True)
    report("unmarked", "control-healthy", "PASS" if vok and dok else "FAIL",
           f"verify={vok} deep={dok} vout={vout[-160:]}")


def main():
    work = os.path.join(ROOT, "build")
    shutil.rmtree(work, ignore_errors=True)
    os.makedirs(work)
    pristine = build_backup(work)
    control(pristine)
    case(pristine, "drop-unmarked", "drop")
    case(pristine, "zero-unmarked", "zero")
    print("UNMARKED5-DONE", flush=True)


if __name__ == "__main__":
    main()
