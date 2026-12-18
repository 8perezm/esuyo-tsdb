#!/bin/bash
# Set up a private PostgreSQL 18.7 oracle under ~/bench/wt-review-cc on dev-02.
# Loopback only, port from the review-cc range. No system changes.
set -e
export PGBIN=/home/miguel/bench/tools/pgserver/usr/lib/postgresql/18/bin
export LD_LIBRARY_PATH=/home/miguel/bench/tools/pgserver/usr/lib/x86_64-linux-gnu:/home/miguel/bench/tools/libpq/usr/lib/x86_64-linux-gnu
export PGDATA="$HOME/bench/wt-review-cc/pgdata"
export PGSOCK="$HOME/bench/wt-review-cc/pgsock"
mkdir -p "$HOME/bench/wt-review-cc" "$PGDATA" "$PGSOCK"
if [ ! -f "$PGDATA/PG_VERSION" ]; then
  "$PGBIN/initdb" -D "$PGDATA" --encoding=UTF8 --locale=C --auth=trust --no-instructions \
    > "$HOME/bench/wt-review-cc/initdb.log" 2>&1
fi
# Remove any previously appended block, then append a clean one.
python3 - "$PGDATA/postgresql.conf" "$PGSOCK" <<'PY'
import sys
p, sock = sys.argv[1], sys.argv[2]
lines = open(p).read().splitlines()
out = []
for line in lines:
    if line.startswith("listen_addresses") or line.startswith("port =") or \
       line.startswith("unix_socket_directories") or line.startswith("shared_buffers") or \
       line.startswith("jit =") or line.startswith("io_method") or \
       line.startswith("fsync =") or line.startswith("synchronous_commit") or \
       line.startswith("# review-cc oracle settings"):
        continue
    out.append(line)
out += [
    "# review-cc oracle settings",
    "listen_addresses = '127.0.0.1'",
    "port = 23400",
    "unix_socket_directories = '" + sock + "'",
    "shared_buffers = 32MB",
    "jit = off",
    "io_method = sync",
    "fsync = off",
    "synchronous_commit = off",
    "",
]
open(p, "w").write("\n".join(out))
PY
"$PGBIN/pg_ctl" -D "$PGDATA" -l "$HOME/bench/wt-review-cc/pg.log" -w start
echo PG_START_RC=$?
"$PGBIN/pg_config" --version
