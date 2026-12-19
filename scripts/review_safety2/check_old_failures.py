#!/usr/bin/env python3
"""Independently re-check the 10 recon dirs that failed to boot on the
old (safety1) binary: verify-data with old and new binaries, boot with the
reviewer-built HEAD binary, exact row set, and second-restart idempotence.
"""
import pathlib, shutil, subprocess, sys, time
BASE = pathlib.Path.home() / "bench/wt-fix-safety2"
sys.path.insert(0, str(pathlib.Path.home() / "bench/wt-review-safety2/src/scripts/review_durability"))
import common

OLD = str(BASE / "esuyo-server-base")
NEW = "/dev/shm/review-safety2-target/release/esuyo-server"
OUT = pathlib.Path("/dev/shm/review-safety2-recon")
CASES = [("pl-keep-101", c) for c in (427,428,430,431,436,437,438)]
CASES += [("pl-keep-202", 424)]
CASES += [("pl-keep-303", c) for c in (358,361,362)]

def vd(binary, path):
    r = subprocess.run([binary, "admin", "verify-data", str(path)], capture_output=True, text=True)
    lines = (r.stdout + r.stderr).strip().splitlines()
    return r.returncode, lines[-1] if lines else ""

def main():
    OUT.mkdir(parents=True, exist_ok=True)
    work = OUT / "work"; work.mkdir(exist_ok=True)
    fails = 0
    for name, cut in CASES:
        src = BASE / name / f"recon{cut}"
        oldrc, oldline = vd(OLD, src)
        newrc, newline = vd(NEW, src)
        dst = OUT / f"{name}-{cut}"
        shutil.rmtree(dst, ignore_errors=True); shutil.copytree(src, dst)
        port = common.free_port()
        proc, slog = common.start_server(dst, port, ["--wal-segment-bytes","1048576","--wal-sync","batch"],
                                         work=work, logname=f"{name}-{cut}-r.log")
        status = "BOOT-OK"; rows = None
        try:
            common.wait_up(port, proc, timeout=20)
            with common.conn(port) as c:
                rows = [r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall()]
            common.stop_proc(proc); proc = None
            p2 = common.free_port()
            proc, slog2 = common.start_server(dst, p2, ["--wal-segment-bytes","1048576","--wal-sync","batch"],
                                              work=work, logname=f"{name}-{cut}-r2.log")
            common.wait_up(p2, proc, timeout=20)
            with common.conn(p2) as c:
                rows2 = [r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall()]
            if rows2 != rows: status = f"SECOND-RESTART-DIFF {rows} -> {rows2}"
        except Exception as e:
            status = f"BOOT-FAIL {type(e).__name__}: {e}; tail={common.tail(slog)!r}"
        finally:
            common.stop_proc(proc)
        if "BOOT-OK" not in status: fails += 1
        print(f"{name}/recon{cut}: verify-data old_rc={oldrc} ({oldline[:80]!r}) "
              f"new_rc={newrc} ({newline[:80]!r}) {status} rows={rows}", flush=True)
    print(f"OLD-FAILURE RECONS cases={len(CASES)} bad={fails}")
    return 1 if fails else 0

if __name__ == "__main__":
    sys.exit(main())
