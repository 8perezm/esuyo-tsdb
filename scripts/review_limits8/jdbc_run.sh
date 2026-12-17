#!/bin/bash
set -u
B=$HOME/bench
CP="$B/tools/postgresql-42.7.4.jar:$B/lb-clients/classes"
for port in 21300 21301; do
  echo "=== JDBC fixed/main port $port ==="
  timeout 300 "$B/tools/jdk21/bin/java" -cp "$CP" JdbcCheck 127.0.0.1 "$port" esuyo x 2>&1
  echo "jdbc_rc=$?"
  timeout 300 "$B/tools/jdk21/bin/java" -cp "$CP" JdbcExtra "$port" 2>&1 | tail -20
  echo "jdbcextra_rc=${PIPESTATUS[0]}"
done
