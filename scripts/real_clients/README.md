# Real-client catalog checks

These scripts exercise the catalog and wire-type work with actual client
programs (not just in-process engine tests). They are meant to run on the
Linux benchmark host, in user space, against a loopback server started by
`run_checks.sh`. No sudo, no system packages, no host other than the one
named by the orchestrator.

## Tool paths (user space under `~/bench/tools`)

* psql 16 (from `postgresql-client-16` via `apt-get download` + `dpkg -x`):
  `~/bench/tools/pgclient/usr/lib/postgresql/16/bin/psql`, with
  `LD_LIBRARY_PATH=~/bench/tools/libpq/usr/lib/x86_64-linux-gnu`.
* psycopg 3.3.10: `PYTHONPATH=$HOME/bench/pyclient`.
* SQLAlchemy 2.1.10 + asyncpg 0.32.0 (+ greenlet): installed into
  `~/bench/tools/pylib` with `python3 -m pip install --target`.
* pgjdbc 42.7.4: `~/bench/tools/postgresql-42.7.4.jar`, with system `javac` /
  `java` (OpenJDK 25 is sufficient).

## Run

```bash
BIN=~/bench/wt-catalog-fix/esuyo-server PORT=18740 \
  bash scripts/real_clients/run_checks.sh
```

`run_checks.sh` starts exactly one server with `--listen 127.0.0.1:$PORT`,
waits for the port, runs every client with a `timeout`, and kills only the
PID it started. Each Python/Java script can also be run on its own against
an already-started server by passing the port as its only argument (see the
docstring at the top of each file).
