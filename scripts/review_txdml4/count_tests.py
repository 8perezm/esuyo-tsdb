#!/usr/bin/env python3
import re
import sys
from pathlib import Path

text = Path(sys.argv[1]).read_text(errors="replace")
p = f = i = 0
for line in text.splitlines():
    m = re.match(r"test result: ok\. (\d+) passed; (\d+) failed; (\d+) ignored", line)
    if m:
        p += int(m.group(1)); f += int(m.group(2)); i += int(m.group(3))
print(f"test binaries={text.count('test result:')} passed={p} failed={f} ignored={i}")
