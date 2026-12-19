#!/bin/bash
# Laptop cleanup: my servers, RAM-disk target/data, my probe binaries.
B=$HOME/bench
for pid in $(pgrep -f 'lb-(fixed|main)-server-lap' 2>/dev/null); do
  kill "$pid" 2>/dev/null || true
done
sleep 1
rm -rf /dev/shm/limits-review-target /dev/shm/lb-timing-* /dev/shm/lb-sample-* \
       /dev/shm/lb-scram-* /dev/shm/lb-main-server-lap.pid /dev/shm/lb-fixed-server-lap.pid
rm -f "$B/lb-fixed-server-lap" "$B/lb-main-server-lap"
echo "--- shm ---"
df -h /dev/shm | tail -1
echo "--- ports ---"
ss -ltnp 2>/dev/null | grep -E ':(213[0-3][0-9])\b' || echo none
echo CLEANUP_LAP_DONE
