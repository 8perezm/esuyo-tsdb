#!/bin/bash
grep '^test result:' "$HOME/bench/lb-full-suite.log" | python3 -c '
import sys,re
p=f=e=i=0
for line in sys.stdin:
    m=re.search(r"(\d+) passed; (\d+) failed; (\d+) ignored",line)
    if m:
        p+=int(m.group(1)); f+=int(m.group(2)); i+=int(m.group(3))
print(f"TOTAL passed={p} failed={f} ignored={i}")
'
echo "--- ANY FAILED ---"
grep -nE 'FAILED|panicked at' "$HOME/bench/lb-full-suite.log" | head -20 || true
echo "--- SELECT STREAM ---"
grep -nE 'stalled_stream' "$HOME/bench/lb-full-suite.log" | head -10 || true
