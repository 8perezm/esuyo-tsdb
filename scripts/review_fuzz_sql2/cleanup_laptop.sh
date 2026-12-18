#!/bin/bash
echo "--- my listeners before ---"
for p in 19460 19461 19470 19471 19472 19473 19474 19451 19452; do
  pid=$(ss -ltnp 2>/dev/null | grep ":$p " | grep -oE 'pid=[0-9]+' | head -1 | cut -d= -f2)
  if [ -n "$pid" ]; then echo "port $p pid $pid $(ps -p $pid -o args= | cut -c1-80)"; fi
done
# kill only servers started from my paths (bench_once/quicktest/calib/compat/checkdata)
for pid in $(pgrep -f 'esuyo-server --data-dir /dev/shm/bench-' 2>/dev/null); do kill "$pid" 2>/dev/null || true; done
for pid in $(pgrep -f 'esuyo-server --data-dir :memory: --listen 127.0.0.1:1947' 2>/dev/null); do kill "$pid" 2>/dev/null || true; done
sleep 1
rm -rf /dev/shm/review-fuzz-sql2-target /dev/shm/bench-fixed-data /dev/shm/bench-base-data
rm -f /dev/shm/bench-*.log /dev/shm/win-*.log /dev/shm/qt.log /dev/shm/cal.log /dev/shm/chk.log /dev/shm/compat.log /dev/shm/q.out
echo "--- after ---"
df -h /dev/shm | tail -1
ls -d /dev/shm/review-fuzz-sql2-target /dev/shm/bench-fixed-data /dev/shm/bench-base-data 2>&1 | head
echo "--- listeners after ---"
for p in 19460 19461 19470 19471 19472 19473 19474; do
  pid=$(ss -ltnp 2>/dev/null | grep ":$p " | grep -oE 'pid=[0-9]+' | head -1 | cut -d= -f2)
  if [ -n "$pid" ]; then echo "port $p still pid $pid"; fi
done
