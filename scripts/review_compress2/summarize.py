#!/usr/bin/env python3
"""Summarize `cargo test` `test result:` lines in a log file."""
import re, sys
p, failed_only = sys.argv[1], (len(sys.argv) > 2 and sys.argv[2] == "failed")
lines = open(p, errors="replace").read().splitlines()
tot = dict(binaries=0, passed=0, failed=0, ignored=0, measured=0, filtered=0)
bad = []
for ln in lines:
    m = re.match(r"test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored; (\d+) measured; (\d+) filtered out", ln)
    if m:
        tot["binaries"] += 1
        for k, v in zip(("passed", "failed", "ignored", "measured", "filtered"), m.groups()[1:]):
            tot[k] += int(v)
        if m.group(1) != "ok":
            bad.append(ln)
print(f"binaries={tot['binaries']} passed={tot['passed']} failed={tot['failed']} "
      f"ignored={tot['ignored']} measured={tot['measured']} filtered={tot['filtered']}")
if failed_only and bad:
    print("\n".join(bad[:20]))
