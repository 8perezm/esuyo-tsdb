#!/bin/bash
# Wait up to $1 seconds for a binary path to appear.
BIN="$1"; LIMIT="${2:-500}"; waited=0
until [ -x "$BIN" ]; do
  sleep 20; waited=$((waited+20))
  if [ "$waited" -ge "$LIMIT" ]; then echo "WAIT_TIMEOUT ${BIN}"; exit 1; fi
done
echo "BIN_READY $BIN"
ls -lh "$BIN"
