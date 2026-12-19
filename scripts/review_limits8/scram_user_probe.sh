#!/bin/bash
# SCRAM password-file psycopg empty-user check on fixed (21302) and main (21303).
set -u
B=$HOME/bench
export PYTHONPATH="$B/pyclient"
export ESUYO_AUTH_THROTTLE=off
printf 'WireFuzzPW!42\n' > "$B/lb-scram-pw.txt"
for spec in "fixed:$B/lb-fixed-server:21302" "main:$B/lb-main-server:21303"; do
  label=${spec%%:*}; rest=${spec#*:}; bin=${rest%:*}; port=${rest##*:}
  data="/dev/shm/lb-scram-$label"
  mkdir -p "$data"
  nohup timeout 300 "$bin" --data-dir "$data" --listen "127.0.0.1:$port" \
    --auth scram --password-file "$B/lb-scram-pw.txt" --repl-listen off \
    > "/dev/shm/lb-scram-$label.log" 2>&1 < /dev/null &
  pid=$!
  sleep 2
  echo "=== $label scram pid=$pid ==="
  python3 - "$port" <<'PY'
import sys, psycopg
port = sys.argv[1]
for user, pw in [("esuyo", "WireFuzzPW!42"), ("esuyo", "wrong"), ("", "WireFuzzPW!42")]:
    dsn = f"host=127.0.0.1 port={port} dbname=esuyo user={user} password={pw} connect_timeout=3"
    try:
        c = psycopg.connect(dsn, autocommit=True)
        print(f"  user={user!r} pw={'right' if pw=='WireFuzzPW!42' else 'wrong'}: CONNECT_OK")
        c.close()
    except Exception as e:
        print(f"  user={user!r} pw={'right' if pw=='WireFuzzPW!42' else 'wrong'}: "
              f"{type(e).__name__}: {str(e).strip()[:160]}")
PY
  kill "$pid" 2>/dev/null || true
  sleep 1
done
