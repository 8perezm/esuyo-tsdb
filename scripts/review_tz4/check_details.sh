#!/usr/bin/env bash
set -u
L="$HOME/bench/wt-review-tz4/logs"
echo "############ MINI HEAD (sql_standard / to_char / PK upsert) ############"
head -45 "$L/probe_mini.log"
echo "############ NEW2 relevant ############"
grep -iE 'pg_timezone|intervalstyle|datestyle|sql_standard|12:34|to_char|_SET |startup|TO_CHAR|SET TIME|SET interval|SET date| 0A000| 22023' "$L/probe_new2.log" | head -70
