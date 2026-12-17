#!/usr/bin/env bash
# wait_for.sh <file> <pattern> <seconds> -- block until file contains pattern
set -u
F="$1"; P="$2"; LIMIT="${3:-170}"
i=0
while ! grep -q -- "$P" "$F" 2>/dev/null; do
  i=$((i+5))
  [ "$i" -ge "$LIMIT" ] && { echo "WAIT_TIMEOUT $F"; exit 1; }
  sleep 5
done
echo "READY $F"
grep -- "$P" "$F" | tail -20
