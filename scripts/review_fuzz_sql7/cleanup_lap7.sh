#!/bin/bash
# Cleanup of MY OWN artifacts on the laptop.
set -u
W="$HOME/bench/wt-review-fuzz-sql7"
for p in 20910 20911 20912 20913 20921 20922 20923; do
  pid=$(ps -eo pid,args | grep -E "esuyo-server .*127\.0\.0\.1:$p " | grep -v grep | awk '{print $1}')
  if [ -n "$pid" ]; then kill $pid 2>/dev/null || true; fi
done
rm -rf /dev/shm/review-fuzz-sql7-target
rm -f /dev/shm/t6-b1.tsv /dev/shm/t6-b5.tsv /dev/shm/t6-gf.tsv
rm -f /dev/shm/t7-r*.log /dev/shm/dattack-*.log
rm -f "$W"/es-final "$W"/es-main "$W"/es-prev
find "$W" -type f -size +100M -delete 2>/dev/null || true
echo CLEANUP_LAPTOP_DONE
date -u
df -h /dev/shm | tail -1
ps -ef | grep -E "esuyo-server .*127\.0\.0\.1:2091[0-3]" | grep -v grep | head -3
