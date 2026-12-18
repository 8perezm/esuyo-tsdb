import statistics, sys
from collections import defaultdict

# usage: analyze_speed.py file.tsv [file2.tsv ...]
d = defaultdict(list)
for fn in sys.argv[1:]:
    for line in open(fn):
        r = line.rstrip("\n").split("\t")
        if len(r) < 5:
            continue
        label, w, el, ops, rate = r[0], r[1], float(r[2]), int(r[3]), float(r[4])
        lbl = label.split("/")[0]
        key = ("TIME" if w.startswith("fixed_") else "RATE") + ":" + w
        val = el if w.startswith("fixed_") else rate
        d[(lbl, key)].append(val)

for key in sorted(set(k[1] for k in d)):
    med = {l: statistics.median(d[(l, key)]) for l in ("main", "branch", "main2")}
    n = len(d[("main", key)])
    bm = (med["branch"] / med["main"] - 1) * 100
    mm = (med["main2"] / med["main"] - 1) * 100
    print(f"{key:32s} main={med['main']:.3f} branch={med['branch']:.3f} main2={med['main2']:.3f} "
          f"branch_vs_main={bm:+.2f}%  main2_vs_main={mm:+.2f}%  n={n}")
