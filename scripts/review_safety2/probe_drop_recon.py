#!/usr/bin/env python3
"""Boot a preserved DROP-audit recon dir and report exact rows, .repl_state,
.drop-* markers, verify-data rc, and column file sizes."""
import pathlib, shutil, subprocess, sys, json
sys.path.insert(0, str(pathlib.Path.home() / "bench/wt-review-safety2/src/scripts/review_durability"))
import common

BIN = "/dev/shm/review-safety2-target/release/esuyo-server"
BASE = pathlib.Path("/home/agent/bench/wt-review-safety2")
OUT = pathlib.Path("/dev/shm/review-safety2-dropprobe")

def main():
    OUT.mkdir(parents=True, exist_ok=True)
    work = OUT / "work"; work.mkdir(exist_ok=True)
    for name in sys.argv[1:]:
        src = BASE / name
        dst = OUT / name.replace("/", "-")
        shutil.rmtree(dst, ignore_errors=True); shutil.copytree(src, dst)
        markers = sorted(str(p.relative_to(dst)) for p in dst.rglob(".drop-*"))
        v = subprocess.run([BIN, "admin", "verify-data", str(dst)], capture_output=True, text=True)
        print(f"=== {name}: markers={markers} verify_rc={v.returncode} "
              f"last={(v.stdout+v.stderr).strip().splitlines()[-1:]}"
              f" repl_state={(dst/'.repl_state').read_text(errors='replace').strip()[:300]}")
        port = common.free_port()
        proc, slog = common.start_server(dst, port, ["--wal-segment-bytes","1048576","--wal-sync","batch"],
                                         work=work, logname=name.replace("/", "-") + ".log")
        try:
            common.wait_up(port, proc, timeout=20)
            with common.conn(port) as c:
                rows = [r[0] for r in c.execute("SELECT id FROM t ORDER BY id").fetchall()]
                try:
                    cnt = c.execute("SELECT count(id),count(ts),count(sym),count(px),count(extra) FROM t").fetchone()
                except Exception as e:
                    cnt = str(e)
            print(f"  rows={len(rows)} first={rows[:6]} last={rows[-6:]} counts={cnt}")
        except Exception as e:
            print(f"  BOOT/QUERY-FAIL {type(e).__name__}: {e}; log={common.tail(slog)!r}")
        finally:
            common.stop_proc(proc)
        sizes = sorted((str(p.relative_to(dst)), p.stat().st_size) for p in dst.rglob("*") if p.is_file())
        print("  files:", [x for x in sizes if x[0].endswith(('ts','extra','px','id'))][:20], flush=True)

if __name__ == "__main__":
    main()
