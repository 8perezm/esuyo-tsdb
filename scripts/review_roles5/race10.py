import subprocess, json, sys, os, time
H = os.path.dirname(__file__)
agg = {"rounds": 0, "missing": 0, "errors": 0, "lost": 0, "timeouts": 0, "elapsed": []}
for i in range(10):
    t0 = time.time()
    try:
        p = subprocess.run([sys.executable, "-u", "race_roles.py"], cwd=H,
                           capture_output=True, text=True, timeout=90)
    except subprocess.TimeoutExpired:
        agg["timeouts"] += 1
        print(i, "TIMEOUT", flush=True)
        continue
    secs = round(time.time() - t0, 1)
    agg["elapsed"].append(secs)
    try:
        d = json.loads(p.stdout[p.stdout.index("{"):])
        c, r = d["concurrent_create_role"], d["revoke_lost_race"]
        agg["missing"] += c["missing"]
        agg["errors"] += c["errors"]
        agg["lost"] += r["revoke_lost"]
        agg["rounds"] += 1
        print(i, "%.1fs" % secs, "missing", c["missing"], "lost", r["revoke_lost"], flush=True)
    except Exception as e:
        print(i, "PARSE-ERR", p.stdout[-150:], p.stderr[-150:], flush=True)
print("AGG", json.dumps(agg))
