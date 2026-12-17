import re
s = open("/home/miguel/bench/wt-review-fuzz-sql2-srv/fulltest.out", encoding="utf-8", errors="replace").read()
p = [int(x) for x in re.findall(r"(\d+) passed", s)]
f = [int(x) for x in re.findall(r"(\d+) failed", s)]
i = [int(x) for x in re.findall(r"(\d+) ignored", s)]
print("PASSED", sum(p), "FAILED", sum(f), "IGNORED", sum(i), "RESULT_LINES", len(p))
