"""Run the round-4 concurrent-catalog race 100 rounds and aggregate."""
import subprocess, json, sys, os, time

OUT = os.path.join(os.path.dirname(__file__), "race100.json")
agg = {"rounds": 0, "create_missing_total": 0, "create_errors_total": 0,
       "revoke_lost_total": 0, "bad_rounds": [], "samples": [], "slow_rounds": []}
for i in range(100):
    t0 = time.time()
    try:
        p = subprocess.run([sys.executable, "race_roles.py"], cwd=os.path.dirname(__file__),
                           capture_output=True, text=True, timeout=90)
    except subprocess.TimeoutExpired:
        agg["bad_rounds"].append({"round": i, "timeout": 90})
        continue
    elapsed = round(time.time() - t0, 1)
    if elapsed > 30:
        agg["slow_rounds"].append({"round": i, "secs": elapsed})
    if p.returncode != 0:
        agg["bad_rounds"].append({"round": i, "rc": p.returncode, "err": p.stderr[-300:]})
        continue
    try:
        d = json.loads(p.stdout[p.stdout.index("{"):])
    except Exception:
        agg["bad_rounds"].append({"round": i, "parse": p.stdout[-200:]})
        continue
    agg["rounds"] += 1
    c = d.get("concurrent_create_role", {})
    agg["create_missing_total"] += c.get("missing", 0)
    agg["create_errors_total"] += c.get("errors", 0)
    r = d.get("revoke_lost_race", {})
    agg["revoke_lost_total"] += r.get("revoke_lost", 0)
    if c.get("missing", 0) or r.get("revoke_lost", 0):
        agg["samples"].append({"round": i, "missing": c.get("missing"),
                               "lost": r.get("revoke_lost"),
                               "csample": c.get("missing_sample"), "rsample": r.get("sample")})
print(json.dumps(agg, indent=1))
json.dump(agg, open(OUT, "w"), indent=1)
