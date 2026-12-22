import os, sys, pathlib, shutil, time
sys.path.insert(0, os.path.dirname(__file__))
import tiering_review as tr
BIN = os.path.expanduser("~/bench/wt-review-tiering/target/debug/esuyo-server")
work = pathlib.Path(os.path.expanduser("~/bench/wt-review-tiering/dbg-rel2"))
if work.exists(): shutil.rmtree(work)
work.mkdir(parents=True)
cwdA = work / "cwdA"; cwdB = work / "cwdB"; cwdA.mkdir(); cwdB.mkdir()
hot = work / "hot"
s3 = tr.Server("relA", BIN, hot, {"warm": "relwarm"}, cwd=str(cwdA))
s3.start()
try:
    tr.q_server(s3, tr.CREATE_TRADES)
    tr.seed(s3, "2026-12-11", 0, 30, 0)
    tr.q_server(s3, "MOVE PARTITION '2026-12-11' TO TIER warm")
    print("hot date exists", (hot / "2026.12.11").exists())
finally:
    s3.stop()
(cwdB / "relwarm").mkdir(exist_ok=True)
print("tiers file", (hot / ".tiers").read_text(), "loc", (hot / ".tier-locations").read_text())
print("before s4 cwdB", tr.tree_listing(cwdB / "relwarm"))
trace = work / "trace-relB.log"
wrap = work / "wrap.sh"
wrap.write_text(f'#!/bin/sh\nexec strace -f -e trace=openat,mkdir,rename,link,write -o {trace} {BIN} "$@"\n')
wrap.chmod(0o755)
s4 = tr.Server("relB", BIN, hot, {}, cwd=str(cwdB))
s4.binary = wrap
s4.start()
try:
    print("proc cwd", os.readlink(f"/proc/{s4.proc.pid}/cwd"))
    print("after s4 start cwdB", tr.tree_listing(cwdB / "relwarm")[:8])
    print("after s4 start cwdA", tr.tree_listing(cwdA / "relwarm")[:8])
    print("query", tr.q_server(s4, "SELECT COUNT(*) FROM trades"))
finally:
    s4.stop()
print("trace hits:")
for line in trace.read_text(errors="replace").splitlines():
    if "relwarm" in line and ("2026" in line or "O_CREAT" in line or "mkdir" in line or "rename" in line or "link" in line):
        print(line[:240])
