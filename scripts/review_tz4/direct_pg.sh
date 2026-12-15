#!/usr/bin/env bash
set -u
source "$HOME/bench/wt-review-pgoracle/pg_env.sh"
P="$PGBIN/psql -h 127.0.0.1 -p 19600 -U miguel -d postgres -At"
echo "=== intervalstyle direct ==="
for st in postgres postgres_verbose sql_standard iso_8601; do
  echo "-- $st: $($P -c "SET intervalstyle $st; SELECT interval '1 year 2 mons 3 days 04:05:06';" 2>&1 | tr '\n' '|')"
done
echo "=== julian / zone direct ==="
$P -c "SET TIME ZONE 'America/New_York'; SHOW TIME ZONE; SELECT extract(julian from TIMESTAMPTZ '2024-11-03 05:30:00+00'), extract(epoch from TIMESTAMPTZ '2024-11-03 05:30:00+00'), extract(timezone_hour from TIMESTAMPTZ '2024-11-03 05:30:00+00');"
echo "=== ambiguity direct ==="
$P -c "SET TIME ZONE 'UTC'; SELECT TIMESTAMP '2024-11-03 01:30:00' AT TIME ZONE 'America/New_York', TIMESTAMP '2024-03-10 02:30:00' AT TIME ZONE 'America/New_York';"
echo DIRECT_DONE
