#!/usr/bin/env python3
"""More round-3 checks: read-only target, corrupt column file, online CLI,
relocated restore, CHECKPOINT race.

RESULT rb3 <case> PASS|FAIL|INFO <detail>
"""
import os, sys, shutil, stat, time, subprocess
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(os.path.dirname(HERE), "review_backup"))
from rb import (  # noqa: E402
    BIN, ROOT, Server, CREATE_T, sql1, cli_verify, cli_restore,
    run_cli, start_restored,
)

BASE = os.path.join(ROOT, "rb3", "more")
os.makedirs(BASE, exist_ok=True)


def rep(case, status, detail=""):
    print(f"RESULT rb3 {case} {status} {detail}".rstrip(), flush=True)


def fresh(name):
    d = os.path.join(BASE, name)
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d)
    return d


def seed(d, rows=100):
    srv = Server("rb3-more-" + os.path.basename(d), data_dir=os.path.join(d, "data")).start()
    cur = srv.conn().cursor()
    cur.execute(CREATE_T)
    cur.execute("INSERT INTO t (ts,sym,px,qty) VALUES " +
                ",".join(f"('2026-12-11 10:00:00','S{v%7}',{float(v)},{v})" for v in range(rows)))
    return srv


def test_readonly():
    d = fresh("readonly")
    parent = os.path.join(d, "ro")
    os.makedirs(parent)
    srv = seed(d)
    os.chmod(parent, 0o500)
    try:
        dest = os.path.join(parent, "bk")
        sql = f"BACKUP TO '{dest}'"
        try:
            out = sql1(srv.conn().cursor(), sql)
            status = "FAIL"; detail = f"unexpected success {out}"
        except Exception as e:
            status = "PASS"; detail = f"refused: {str(e).splitlines()[0][:150]}"
        exists = os.path.exists(dest)
        if exists: status = "FAIL"; detail += " dest_created=True"
    finally:
        os.chmod(parent, 0o700)
        srv.stop()
    rep("read-only-target", status, detail)


def test_corrupt_column():
    d = fresh("corruptcol")
    srv = seed(d)
    cur = srv.conn().cursor()
    bk_ok = os.path.join(d, "bk-good")
    sql1(cur, f"BACKUP TO '{bk_ok}'")
    srv.stop()
    # truncate one column file in the (stopped) data dir
    victims = []
    for r, ds, fs in os.walk(os.path.join(d, "data")):
        for f in fs:
            if f == "qty":
                victims.append(os.path.join(r, f))
    if not victims:
        rep("corrupt-column", "INFO", "no qty column file found")
        return
    vp = victims[0]
    with open(vp, "wb") as f:
        f.write(b"\0" * 16)
    # offline backup of the damaged tree (docs literal command)
    bk = os.path.join(d, "bk-damaged")
    rc, out, _ = run_cli(["backup", os.path.join(d, "data"), bk], timeout=180)
    okv, outv = cli_verify(bk, deep=True)
    rep("corrupt-column-offline-backup", "INFO",
        f"backup_rc={rc} backup_out={out[:120]!r} deep_verify_ok={okv} verify_out={outv[:140]!r}")
    # online backup attempt on the damaged tree
    try:
        srv2 = Server("rb3-more-corrupt", data_dir=os.path.join(d, "data")).start()
        try:
            out2 = sql1(srv2.conn().cursor(), f"BACKUP TO '{os.path.join(d, 'bk-online')}'")
            rep("corrupt-column-online-backup", "INFO", f"online_backup_succeeded={out2}")
        except Exception as e:
            rep("corrupt-column-online-backup", "INFO", f"refused: {str(e).splitlines()[0][:150]}")
        srv2.stop()
    except Exception as e:
        rep("corrupt-column-online-backup", "INFO", f"server_boot_failed: {str(e).splitlines()[0][:120]}")


def test_online_cli():
    d = fresh("onlinecli")
    srv = seed(d)
    dest = os.path.join(d, "cli-bk")
    rc, out, _ = run_cli(["backup", "--online", dest, "--addr", f"127.0.0.1:{srv.port}",
                          "--user", "esuyo"], timeout=180)
    okv, outv = cli_verify(dest, deep=False)
    srv.stop()
    rep("admin-backup-online-cli", "PASS" if rc == 0 and okv else "FAIL",
        f"rc={rc} verify={okv} out={out[:130]!r}")


def test_relocated_restore():
    d = fresh("reloc")
    srv = seed(d)
    bk = os.path.join(d, "bk")
    sql1(srv.conn().cursor(), f"BACKUP TO '{bk}'")
    srv.stop()
    # move backup to a completely different path/name
    moved = os.path.join(BASE, "moved-elsewhere", "renamed-backup")
    shutil.rmtree(os.path.dirname(moved), ignore_errors=True)
    os.makedirs(os.path.dirname(moved))
    shutil.move(bk, moved)
    tgt = os.path.join(d, "rest-moved")
    ok, out = cli_restore(moved, tgt)
    got = None
    if ok:
        rs = start_restored("rb3-more-reloc", tgt)
        got = sorted(r[0] for r in sql1(rs.conn().cursor(), "SELECT qty FROM t"))
        rs.stop()
    rep("restore-relocated-backup", "PASS" if ok and len(got) == 100 else "FAIL",
        f"restore_ok={ok} rows={len(got) if got else None} out={out[:120]!r}")


def test_checkpoint():
    d = fresh("checkpoint")
    srv = seed(d)
    try:
        out = sql1(srv.conn().cursor(), "CHECKPOINT")
        rep("checkpoint-sql", "INFO", f"CHECKPOINT accepted: {out}")
    except Exception as e:
        rep("checkpoint-sql", "INFO", f"CHECKPOINT unsupported: {str(e).splitlines()[0][:120]}")
    srv.stop()


if __name__ == "__main__":
    for name, fn in [("readonly", test_readonly), ("corruptcol", test_corrupt_column),
                     ("onlinecli", test_online_cli), ("reloc", test_relocated_restore),
                     ("checkpoint", test_checkpoint)]:
        try:
            fn()
        except Exception as e:
            rep(name, "FAIL", f"harness exception: {e!r}")
