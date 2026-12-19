#!/usr/bin/env bash
# usage: wait_file.sh <path> <max_seconds>
f="$1"; max="${2:-540}"
end=$(( $(date +%s) + max ))
while [ ! -e "$f" ]; do
  if [ "$(date +%s)" -ge "$end" ]; then echo "WAIT-TIMEOUT $f"; exit 2; fi
  sleep 20
done
echo "FOUND $f"
ls -l "$f"
