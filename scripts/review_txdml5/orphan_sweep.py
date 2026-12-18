#!/usr/bin/env python3
"""Adversarial orphan .checksums sweep probe (review-txdml5), on Linux server."""
from __future__ import annotations
import argparse, os, signal, subprocess, sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from txdml.common import ESUYO_BIN, wait_esuyo  # noqa: E402


def start(binpath, root, port):
    root.mkdir(parents=True, exist_ok=True)
    log = root.parent / f"{root.name}.log"
    lf = log.open("ab")
    cmd = [str(binpath), "--data-dir", str(root), "--listen", f"127.0.0.1:{port}",
           "--auth", "trust", "--user", "esuyo", "--wal-sync", "batch"]
    p = subprocess.Popen(cmd, stdout=lf, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL)
    wait_esuyo(port, p, log, timeout_s=60)
    return p


def stop(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(timeout=15)
        except subprocess.TimeoutExpired:
            p.kill(); p.wait(timeout=5)


def sql(port, statement):
    import psycopg
    c = psycopg.connect(host="127.0.0.1", port=port, user="esuyo", dbname="esuyo",
                        autocommit=True, connect_timeout=5)
    try:
        cur = c.execute(statement)
        return cur.fetchall() if cur.description else cur.rowcount
    finally:
        c.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default=str(ESUYO_BIN))
    ap.add_argument("--work-dir", type=Path, required=True)
    a = ap.parse_args()
    binpath = Path(a.bin)
    a.work_dir.mkdir(parents=True, exist_ok=True)
    root = a.work_dir / "data"
    port = 22070
    p = start(binpath, root, port)
    try:
        sql(port, "CREATE TABLE t (k BIGINT, ts TIMESTAMP, v BIGINT)")
        sql(port, "INSERT INTO t VALUES (1,'2026-12-11 10:00:00',1)")
        sql(port, "COMPRESS TABLE t")
    finally:
        stop(p)
    parts = [d for d in root.glob("*/*") if d.is_dir()]
    pdir = next((d for d in parts if (d / ".schema").exists()), parts[0] if parts else None)
    assert pdir is not None, "no partition dir"
    print("partition dir:", pdir, flush=True)

    live = subprocess.Popen(["sleep", "600"])
    live_pid = live.pid
    pdir.joinpath(".checksums-999999-1.tmp").write_text("orphan")
    pdir.joinpath(f".checksums-{live_pid}-1.tmp").write_text("live")
    pdir.joinpath(f".checksums-{os.getpid()}-1.tmp").write_text("own")
    pdir.joinpath(".checksums.tmp").write_text("legacy")
    old = pdir / ".checksums-999998-1.tmp"; old.write_text("old-dead")
    os.utime(old, (time.time() - 7200, time.time() - 7200))
    oldlive = pdir / f".checksums-{live_pid}-9.tmp"; oldlive.write_text("old-live")
    os.utime(oldlive, (time.time() - 7200, time.time() - 7200))
    sym = pdir / ".checksums-999997-1.tmp"
    (pdir / "symlink_target.txt").write_text("keep")
    sym.symlink_to("symlink_target.txt")
    deep = pdir / "a/b/c/d"; deep.mkdir(parents=True, exist_ok=True)   # dir depth 6 -> swept
    deep.joinpath(".checksums-999996-1.tmp").write_text("deep")
    toodeep = pdir / "a/b/c/d/e/f/g"; toodeep.mkdir(parents=True, exist_ok=True)  # depth 9 -> survives
    toodeep.joinpath(".checksums-999995-1.tmp").write_text("toodeep")

    p2 = start(binpath, root, port)
    try:
        print("data rows after sweep:", sql(port, "SELECT k,v FROM t"), flush=True)
    finally:
        stop(p2)
    live.terminate()
    try: live.wait(timeout=5)
    except subprocess.TimeoutExpired: live.kill()

    expect = {
        ".checksums-999999-1.tmp": False, f".checksums-{live_pid}-1.tmp": True,
        f".checksums-{os.getpid()}-1.tmp": True, ".checksums.tmp": True,
        ".checksums-999998-1.tmp": False, f".checksums-{live_pid}-9.tmp": False,
        ".checksums-999997-1.tmp": True, "symlink_target.txt": True,
    }
    failed = 0
    for name, want in expect.items():
        got = (pdir / name).exists()
        if got != want: failed += 1
        print(f"  {'OK ' if got == want else 'BAD'} {name}: exists={got} want={want}", flush=True)
    deepf = deep / ".checksums-999996-1.tmp"; toodeepf = toodeep / ".checksums-999995-1.tmp"
    print(f"  {'OK ' if not deepf.exists() else 'BAD'} depth6 deleted={not deepf.exists()}", flush=True)
    print(f"  {'OK ' if toodeepf.exists() else 'BAD'} depth7 survived={toodeepf.exists()}", flush=True)
    failed += int(deepf.exists()) + int(not toodeepf.exists())

    planted = []
    for i in range(40):
        name = f".checksums-{999000+i}-3.tmp"
        pdir.joinpath(name).write_text("x")
        planted.append(name)
    p3 = start(binpath, root, port)
    os.kill(p3.pid, signal.SIGKILL); p3.wait(timeout=10)
    p4 = start(binpath, root, port)
    leftover = [n for n in planted if (pdir / n).exists()]
    stop(p4)
    print(f"  crash-mid-sweep leftover={len(leftover)} (expect 0)", flush=True)
    failed += len(leftover)
    print("ORPHAN_SWEEP_RESULT:", "PASS" if failed == 0 else f"FAIL({failed})", flush=True)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
