#!/usr/bin/env python3
"""tz10: summarise paths_*.log JSON records -> per-workload medians,
raw % (branch vs main seconds), control drift %, adjusted %.
Usage: python3 analyze.py [logdir]  (default ~/bench/wt-tz10-lap/log)
"""
import json, os, statistics, sys
LOGDIR = sys.argv[1] if len(sys.argv) > 1 else os.path.expanduser("~/bench/wt-tz10-lap/log")
order = ["upd_const", "upd_varying", "ins_select", "upsert", "execmany", "copy",
         "delete", "alter_fill", "single_plain", "ins_plain_multi", "ins_tstz_multi"]
for w in order:
    path = os.path.join(LOGDIR, "paths_%s.log" % w)
    if not os.path.exists(path):
        print("%-18s MISSING" % w); continue
    recs = []
    for line in open(path):
        line = line.strip()
        if line.startswith("{"):
            try: recs.append(json.loads(line))
            except Exception: pass
    def med(label):
        v = [r["seconds"] for r in recs if r["label"] == label]
        return (round(statistics.median(v), 3), len(v), min(v), max(v)) if v else (None, 0, None, None)
    b, bn, bmin, bmax = med("branch")
    m, mn, mmin, mmax = med("main")
    c, cn, _, _ = med("main-ctl")
    raw = adj = None
    if b and m and m > 0:
        raw = (b - m) / m * 100
    if c and cn == 2 and raw is not None:
        # control drift: |ctl1-ctl2|/mean in % as symmetric noise proxy;
        # adj uses signed (ctl_mean - main_median)/main_median is unreliable
        # with n=2, so report raw minus signed drift of the pair span.
        vals = sorted(r["seconds"] for r in recs if r["label"] == "main-ctl")
        drift = (vals[1] - vals[0]) / (sum(vals) / 2) * 100 if len(vals) == 2 else None
        adj = raw - drift if drift is not None else None
    print("%-18s branch_med=%s n=%d [%s..%s] main_med=%s n=%d [%s..%s] ctl=%s n=%d raw=%s adj~=%s" % (
        w, b, bn, bmin, bmax, m, mn, mmin, mmax, c, cn,
        ("+%.2f%%" % raw) if raw is not None else "?", ("+%.2f%%" % adj) if adj is not None else "?"))
