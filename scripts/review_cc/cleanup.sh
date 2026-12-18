#!/bin/bash
# review-cc process cleanup. Only stops processes this review started, by PID.
# Build/data directories are intentionally NOT removed here: report them in the
# "Cleanup" section of docs/review-cc.md for the leader to remove.
set +e
for p in $(ps -eo pid,cmd | grep "[e]suyo-server" | grep "wt-review-cc" | awk '{print $1}'); do
  echo "kill own pid $p"; kill -9 "$p"
done
PGBIN="$HOME/bench/wt-review-cc/tools/pgserver/usr/lib/postgresql/18/bin"
if [ -x "$PGBIN/pg_ctl" ]; then
  "$PGBIN/pg_ctl" -D "$HOME/bench/wt-review-cc/pgdata" -m fast -w stop
fi
echo "PROCESS_CLEANUP_DONE"
