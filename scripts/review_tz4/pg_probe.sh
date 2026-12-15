#!/usr/bin/env bash
set -u
W="$HOME/bench/wt-review-tz4"
source "$HOME/bench/wt-review-pgoracle/pg_env.sh"
export LD_LIBRARY_PATH="$HOME/bench/tools/pgserver/usr/lib/x86_64-linux-gnu:$HOME/bench/tools/libpq/usr/lib/x86_64-linux-gnu"
PSQL="$PGBIN/psql"
echo "PGVERSION $($PSQL -h 127.0.0.1 -p 19600 -U miguel -d postgres -Atc 'select version()')"
echo "TZNAMES $($PSQL -h 127.0.0.1 -p 19600 -U miguel -d postgres -Atc 'select count(*) from pg_timezone_names')"
echo "TIMEZONE $($PSQL -h 127.0.0.1 -p 19600 -U miguel -d postgres -Atc 'show timezone')"
echo "=== candidate tzdata markers in pgserver tree ==="
find "$HOME/bench/tools/pgserver" -maxdepth 7 -type d 2>/dev/null | grep -iE 'zone|tzdata' | head -20
echo "=== strings marker ==="
strings "$PGBIN/../postgres" 2>/dev/null | grep -iE 'tzdata[0-9]|IANA.*20[0-9][0-9][a-z]|202[0-9][a-z]' | head -15 || echo none
echo "=== distinctive zone offsets from PG (pg_timezone_names is current-only) ==="
$PSQL -h 127.0.0.1 -p 19600 -U miguel -d postgres -Atc "select name, abbrev, utc_offset, is_dst from pg_timezone_names where name in ('Europe/Kyiv','Europe/Kiev','America/Vancouver','Africa/Casablanca','Europe/Dublin') order by name" 2>&1
echo PG_PROBE_DONE
