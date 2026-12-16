#!/usr/bin/env python3
"""Probe one preserved failing recon dir with several binaries: does it
boot, which tables exist, what are t2 rows and on-disk partition dirs."""
import os, pathlib, shutil, subprocess, sys, time
sys.path.insert(0, str(pathlib.Path.home() / "bench/wt-review-safety2/src/scripts/review_durability"))
import common

SRC = pathlib.Path("/home/agent/bench/wt-fix-safety2/pl-keep-101/recon427")
BINS = {
    "old-base": "/home/agent/bench/wt-fix-safety2/esuyo-server-base",
    "author-fixed": "/home/agent/bench/wt-fix-safety2/esuyo-server-fixed",
    "review-HEAD": "/dev/shm/review-safety2-target/release/esuyo-server",
}
OUT = pathlib.Path("/dev/shm/review-safety2-probe")

def main():
    OUT.mkdir(parents=True, exist_ok=True)
    work = OUT / "work"; work.mkdir(exist_ok=True)
    for name, binary in BINS.items():
        dst = OUT / name
        shutil.rmtree(dst, ignore_errors=True); shutil.copytree(SRC, dst)
        port = common.free_port()
        env = dict(os.environ); env["ESUYO_BIN"] = binary
        proc, slog = common.start_server(dst, port, ["--wal-segment-bytes","1048576","--wal-sync","batch"],
                                         work=work, logname=f"probe-{name}.log", env_extra=env)
        print(f"=== {name} ===", flush=True)
        try:
            common.wait_up(port, proc, timeout=20)
            with common.conn(port) as c:
                try:
                    tabs = [r[0] for r in c.execute("SHOW TABLES").fetchall()]
                except Exception as e:
                    tabs = f"SHOW TABLES err {e}"
                print(f"  tables={tabs}")
                for t in ("t", "t2"):
                    try:
                        rows = c.execute(f"SELECT id FROM {t} ORDER BY id").fetchall()
                        print(f"  {t}: {[r[0] for r in rows]}")
                    except Exception as e:
                        print(f"  {t}: ERR {e}")
        except Exception as e:
            print(f"  BOOT-FAIL {type(e).__name__}: {e}; tail={common.tail(slog)!r}")
        finally:
            common.stop_proc(proc)
        print("  disk:", sorted(str(p.relative_to(dst)) for p in dst.rglob("*") if p.is_dir())[:30], flush=True)

if __name__ == "__main__":
    main()
