#!/usr/bin/env bash
# Remote one-time setup for review-tz4 (run via: Get-Content -Raw remote_setup.sh | ssh ... bash)
set -u
W="$HOME/bench/wt-review-tz4"
mkdir -p "$W/scripts/review_tz4" "$W/logs"
cp -f "$HOME/bench/review-int11/esuyo-server" "$W/esuyo-server"
chmod +x "$W/esuyo-server"
echo "BUILD_BIN $(ls -l "$W/esuyo-server" | awk '{print $5, $6, $7, $8}')"
echo "BUILD_SHA $(sha256sum "$W/esuyo-server" | cut -c1-32)"
echo "SYS_TZDATA $(head -1 /usr/share/zoneinfo/tzdata.zi 2>/dev/null || echo none)"
echo "SYS_PY $(PYTHONPATH=$HOME/bench/pyclient python3 -c 'import sys;print(sys.version.split()[0])')"
PGTZ=$(find "$HOME/bench/tools/pgserver" -name tzdata.zi 2>/dev/null | head -1)
echo "PG_TZIFILE $PGTZ"
[ -n "$PGTZ" ] && echo "PG_TZDATA $(head -1 "$PGTZ")"
echo "PG_BIN $(ls -d "$HOME/bench/tools/pgserver/usr/lib/postgresql/18/bin" 2>/dev/null || echo none)"
echo "=== ports in use (19600-19720) ==="
ss -ltn 2>/dev/null | grep -E ':(196[0-9]{2}|197[0-2][0-9]) ' || echo none-in-range
echo "=== postgres procs ==="
pgrep -af 'bin/postgres' | head -6 || echo none
echo "=== df ==="
df -h "$HOME" | tail -1
echo "SETUP_DONE"
