#!/usr/bin/env bash
set -u
source "$HOME/bench/wt-review-pgoracle/pg_env.sh"
export PGDATA="$HOME/bench/wt-review-tz4/pgdata"
"$PGBIN/pg_ctl" -D "$PGDATA" -m fast stop -w 2>&1 | head -3
echo "=== my esuyo procs (196xx) ==="
pgrep -af 'esuyo-server.*196[0-9][0-9]' | head -20 || echo none
echo "=== my postgres procs ==="
pgrep -af 'postgres -D .*wt-review-tz4/pgdata' | head -5 || echo none
echo "=== ports 19600-19629 ==="
ss -ltn 2>/dev/null | grep -E ':196[0-2][0-9] ' || echo none-in-my-range
echo "=== disk ==="
df -h "$HOME" | tail -1
echo CLEANUP_DONE
