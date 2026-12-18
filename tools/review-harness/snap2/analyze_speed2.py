import json
import statistics
import sys

rows = [json.loads(l) for l in open(sys.argv[1])]
for wl in ["multi", "copy"]:
    b = [r["rows_per_sec"] for r in rows if r["workload"] == wl and r["label"] == "branch"]
    m = [r["rows_per_sec"] for r in rows if r["workload"] == wl and r["label"] == "main" and r["run"] < 9]
    c = [r["rows_per_sec"] for r in rows if r["workload"] == wl and r["label"] == "main" and r["run"] >= 9]
    mb, mm = statistics.median(b), statistics.median(m)
    loads = sorted({r["load1_start"] for r in rows if r["workload"] == wl})
    print(f"{wl}: branch_med={mb:.0f} n={len(b)} {b}")
    print(f"{wl}: main_med={mm:.0f} n={len(m)} {m}")
    print(f"{wl}: delta={100*(mb-mm)/mm:+.2f}% control9v10={[round(x) for x in c]} load1_range={loads}")
