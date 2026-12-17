#!/bin/bash
B=$HOME/bench
run() {
  echo "=== $1 ==="
  timeout 900 bash "$B/timing_run.sh" "$2" "$1" "$3" 2>&1 | \
    grep -E 'autocommit|multirow|executemany|copy_5m|scan_count|scan_1m|load=|FAILED|SERVER_KILLED'
}
run M1 "$B/lb-main-server-lap" 21321
run F3 "$B/lb-fixed-server-lap" 21320
run M2 "$B/lb-main-server-lap" 21321
run F4 "$B/lb-fixed-server-lap" 21320
