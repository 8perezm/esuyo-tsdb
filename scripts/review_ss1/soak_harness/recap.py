import json, sys
base = sys.argv[1]
for lane in ("run2-single", "run2-raft"):
    print("==", lane)
    for line in open(f"{base}/{lane}/checks.jsonl"):
        r = json.loads(line)
        ch = r.get("checks", {})
        nodes = {}
        for k, v in ch.items():
            if k.startswith("node") and isinstance(v, dict) and "n_examined" in v:
                nodes[k] = (v.get("oracle_findings"), v.get("n_examined"), v.get("verify-data-rc"))
        b = r.get("backup", {})
        print("k=%s qw=%s nodes=%s bk=%s/%s/%s/%s rfind=%s req=%s latmax=%s state=%s" % (
            r["k"], r.get("quiesce_wait_s"), nodes,
            b.get("backup-rc"), b.get("verify-rc"), b.get("restore-rc"), b.get("restore-verify-data-rc"),
            b.get("restore-oracle-findings"), b.get("restore-equals-leader"),
            r.get("latency", {}).get("max"), r.get("state_sizes")))
