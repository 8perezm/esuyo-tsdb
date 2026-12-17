#!/usr/bin/env python3
import json, sys, collections
for fn in sys.argv[1:]:
    r = json.load(open(fn))
    print("="*100)
    print("REPORT", fn, "counts", {k:v for k,v in r["counts"].items() if k in
          ("queries","A","B","C","D","CRASH","OK","KNOWN","raw_text_diff","binary_diff")})
    print("by_category:", json.dumps(r["counts"].get("by_category",{})))
    fs = r["findings"]
    print("distinct findings:", len(fs))
    by = collections.Counter((f["class"], f["category"], f["name"]) for f in fs)
    for (cl,cat,name),n in sorted(by.items()):
        reps = [f for f in fs if f["class"]==cl and f["category"]==cat and f["name"]==name]
        occ = sum(f["occurrences"] for f in reps)
        f = reps[0]
        print("-"*90)
        print(f"[{cl}] {cat}/{name}  patterns={n} occ={occ} seed={f['seed']} storage={f.get('storage')}")
        print("  SQL:", f["es_sql"][:300])
        if f.get("pg_sql") and f["pg_sql"]!=f["es_sql"]:
            print("  PGSQL:", f["pg_sql"][:300])
        print("  detail:", f["detail"][:250])
        print("  PG:", f["pg"][:220].replace("\n"," / "))
        print("  ES:", f["es"][:220].replace("\n"," / "))
        if reps[0].get("minimal"):
            print("  minimal:", str(reps[0]["minimal"])[:300])
