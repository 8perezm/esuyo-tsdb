#!/usr/bin/env python3
import os, sys, shutil
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ.setdefault("RB_ROOT", os.path.expanduser("~/bench/wt-review-backup/run"))
from rb import Server, sql1, cli_restore, start_restored, ROOT  # noqa

B = os.path.join(ROOT, "pitr")
src_arc = os.path.join(B, "archive-fixed")
print("archive-fixed:", [(e, os.path.getsize(os.path.join(src_arc, e))) for e in sorted(os.listdir(src_arc))])
base_bk = os.path.join(B, "base")
seg2 = sorted(e for e in os.listdir(src_arc) if e.endswith(".seg"))[-1]

def trial(name, mutate):
    arc = os.path.join(B, f"p10-{name}")
    shutil.rmtree(arc, ignore_errors=True); shutil.copytree(src_arc, arc)
    vp = os.path.join(arc, seg2)
    data = open(vp, "rb").read()
    open(vp, "wb").write(mutate(data))
    tgt = os.path.join(B, f"p10-rest-{name}")
    shutil.rmtree(tgt, ignore_errors=True)
    ok, out = cli_restore(base_bk, tgt, extra=["--until", "230", "--wal-dir", arc])
    print(f"{name}: ok={ok} out={out[:180]}")
    if ok:
        s = start_restored(f"p10-{name}", tgt)
        cur = s.conn().cursor()
        try:
            n = sql1(cur, "SELECT count(*) FROM t")[0][0]
            incoh = sql1(cur, "SELECT count(*) FROM t WHERE px <> qty::double precision AND qty <> 1005")[0][0]
            print(f"  restored t_rows={n} incoherent_excluding_update_row={incoh}")
        except Exception as e: print("  dump err", e)
        s.stop()

trial("flip-valid-8000", lambda d: d[:8000] + bytes([d[8000] ^ 0xFF]) + d[8001:])
trial("flip-valid-100", lambda d: d[:100] + bytes([d[100] ^ 0xFF]) + d[101:])
trial("trunc-valid-8000", lambda d: d[:8000])
trial("zero-valid-8000-8200", lambda d: d[:8000] + b"\0" * 200 + d[8200:])
