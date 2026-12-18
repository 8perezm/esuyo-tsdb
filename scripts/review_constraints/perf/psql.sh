#!/bin/bash
export LD_LIBRARY_PATH=$HOME/bench/tools/libpq/usr/lib/x86_64-linux-gnu
exec $HOME/bench/tools/pgclient/usr/lib/postgresql/16/bin/psql -X -q -h 127.0.0.1 -p "$PORT" -U esuyo -d esuyo -v ON_ERROR_STOP=1 "$@"
