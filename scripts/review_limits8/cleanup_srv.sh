#!/bin/bash
# Kill only my own servers and delete only my own build/data/binary dirs.
B=$HOME/bench
for pat in 'lb-fixed-server.*21300' 'lb-main-server.*21301' 'lb-scram' 'lb-16g-' \
           'tools/pgserver.*lb-pgdata' 'postgres.*lb-pgdata'; do
  for pid in $(pgrep -f "$pat" 2>/dev/null); do
    case "$pid" in $$) ;; *) kill "$pid" 2>/dev/null || true ;; esac
  done
done
sleep 2
echo "--- surviving my ports ---"
ss -ltnp 2>/dev/null | grep -E ':(2130[0-9]|2131[0-9]|2132[0-9]|2133[0-9])\b' || echo none
rm -rf "$B/wt-review-limits-batch-srv/target" \
       "$B/lb-fixed-data" "$B/lb-main-data" "$B/lb-pgdata" \
       "$B/lb-16g-data-fixed" "$B/lb-16g-data-maincompare" \
       "$B/lb-clients/classes"
rm -f "$B/lb-fixed-server" "$B/lb-main-server"
echo "--- disk ---"
df -h "$B" | tail -1
echo "--- remaining lb files (logs kept) ---"
ls "$B"/lb-* 2>/dev/null | wc -l
echo CLEANUP_SRV_DONE
