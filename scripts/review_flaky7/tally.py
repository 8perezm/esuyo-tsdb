import re, sys
p = f = i = 0
for line in open(sys.argv[1], errors="replace"):
    m = re.search(r"test result: (ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored", line)
    if m:
        p += int(m.group(2)); f += int(m.group(3)); i += int(m.group(4))
print(f"passed={p} failed={f} ignored={i}")
