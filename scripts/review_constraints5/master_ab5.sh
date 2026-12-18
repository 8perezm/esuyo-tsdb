#!/bin/bash
# Prioritized A/B: no-constraint insert path first, then PK cost, COPY/SELECT.
D=/home/agent/bench/wt-review-constraints4
mkdir -p "$D/ab"
for spec in "ins plain" "execmany plain" "copy plain" "select plain" \
            "ins pk" "multi plain" "tx plain" "upsert pk"; do
  set -- $spec
  echo "=== SERIES $1 $2 $(date -u +%FT%TZ) ===" >> "$D/ab/master.log"
  bash "$D/ab5_driver.sh" "$1" "$2" >> "$D/ab/master.log" 2>&1
  echo "=== SERIES DONE $1 $2 $(date -u +%FT%TZ) ===" >> "$D/ab/master.log"
done
echo "MASTER_AB5_DONE $(date -u +%FT%TZ)" >> "$D/ab/master.log"
