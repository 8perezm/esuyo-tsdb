#!/bin/bash
# Cleanup of MY OWN review-fuzz-sql6 artifacts on the server.
set -u
export HOME=/home/miguel
W="$HOME/bench/wt-review-fuzz-sql6-srv"
PGBIN="$HOME/bench/tools/pgserver/usr/lib/postgresql/18/bin"
export LD_LIBRARY_PATH="$HOME/bench/tools/pgserver/usr/lib/x86_64-linux-gnu"
"$PGBIN/pg_ctl" -D "$W/pgdata" -w stop -m fast 2>/dev/null || true
# Kill only esuyo servers I started: loopback ports 209xx from my campaigns.
for p in 20901 20902 20903 20905 20906 20911 20912 20913 20921 20922 20923 20931 20932 20933 20941 20942 20951 20952 20961 20962 20963 20964 20965 20971; do
  pid=$(ps -eo pid,args | grep -E "esuyo-server .*127\.0\.0\.1:$p " | grep -v grep | awk '{print $1}')
  if [ -n "$pid" ]; then kill $pid 2>/dev/null || true; fi
done
find "$W/target/debug/build/esuyo-tsdb" -path '*/out/*' -maxdepth 4 -type f -executable -delete 2>/dev/null || true
rm -rf "$W/target" "$W/pgdata" "$W/pgsock"
rm -f "$W"/es-final "$W"/es-final2 "$W"/es-main "$W"/es-prev "$W"/es-*.log "$W"/pg.log
find "$W" -type f -size +100M -delete 2>/dev/null || true
echo CLEANUP_SERVER_DONE
date -u
df -h "$HOME" | tail -1
