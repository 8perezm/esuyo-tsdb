#!/usr/bin/env python3
"""Print a compact summary of one soak lane's evidence (checks + findings)."""
import json, pathlib, sys

lane = sys.argv[1] if len(sys.argv) > 1 else "single"
w = pathlib.Path.home() / "bench/wt-job9-srv/run" / lane
print(f"===== lane {lane} =====")
f = w / "findings.jsonl"
if f.exists():
    lines = [x.strip() for x in f.read_text(errors="replace").splitlines() if x.strip()]
    print(f"findings total={len(lines)}")
    for x in lines[-25:]:
        print(" ", x[:260])
else:
    print("findings total=0")
c = w / "checks.jsonl"
if c.exists():
    recs = [json.loads(x) for x in c.read_text().splitlines() if x.strip()]
    print(f"checks total={len(recs)}")
    for r in recs:
        lat = r.get("latency", {})
        nodes = {k: (v.get("count"), v.get("mismatches"), v.get("verify-data-rc"),
                     (v.get("proc") or {}).get("VmRSS"), (v.get("proc") or {}).get("Threads"),
                     (v.get("proc") or {}).get("FDSize"))
                 for k, v in r.get("checks", {}).items() if isinstance(v, dict) and "count" in v}
        b = r.get("backup", {})
        print(f"  k={r['k']} t={r['elapsed']:.0f}s disk={r.get('disk_free_gb')} "
              f"lat(n={lat.get('n')},p50={lat.get('p50')},p99={lat.get('p99')},max={lat.get('max')},err={lat.get('errors')})")
        print(f"     nodes={nodes}")
        print(f"     backup_rc={b.get('backup-rc')} verify_rc={b.get('verify-rc')} "
              f"restore_rc={b.get('restore-rc')} restore_verify_data_rc={b.get('restore-verify-data-rc')}")
s = w / "summary.json"
if s.exists():
    print("SUMMARY:", s.read_text().strip()[:800])
