# review_pgoracle — differential testing against a REAL PostgreSQL

Compares `esuyo-server` (int10 build) against a genuine PostgreSQL server
running in user space on `miguel@192.168.5.40`. Both listen on loopback only.

## Layout

- `dataset.py` — identical deterministic schema + data (NULLs, ties, negative
  zero, NaN/inf, empty strings, unicode, boundary ints) for both engines.
- `queries.py` — randomized query generator across expressions/casts,
  aggregates, windows, joins, set ops, subqueries/CTEs, ORDER/LIMIT, DML
  RETURNING and error cases.
- `compare.py` — type-aware canonical comparison, SQLSTATE-*class* comparison,
  and A/B/C/D/E classification.
- `harness.py` — driver: connects to both servers, recreates tables per case,
  executes every query on both, classifies, deduplicates, delta-debug
  minimizes A/B findings, checkpoints JSON.

## One-time setup (remote, user space, no sudo)

`bash setup_remote.sh` performs this idempotently. The full worked commands
and rationale are in `docs/review-pgoracle.md`. Summary:

```sh
# PG 18 server debs (16 is not in this Ubuntu repo) into a private prefix
mkdir -p ~/bench/pgoracle-dl ~/bench/tools/pgserver
cd ~/bench/pgoracle-dl
apt-get download postgresql-18 postgresql-client-18 libpq5 liburing2
for d in postgresql-18 libpq5 postgresql-client-18 liburing2; do
  dpkg -x ${d}_*.deb ~/bench/tools/pgserver
done
source ~/bench/wt-review-pgoracle/pg_env.sh
"$PGBIN/initdb" -D "$PGDATA" --encoding=UTF8 --no-locale --auth=trust
# postgresql.conf: listen_addresses='127.0.0.1', port=19700,
#   unix_socket_directories=<your dir>, shared_buffers=32MB, jit=off,
#   io_method=sync
"$PGBIN/pg_ctl" -D "$PGDATA" -l ~/bench/wt-review-pgoracle/pg.log start -w

# esuyo int10 server (loopback, trust)
cp ~/bench/review-int10/esuyo-server ~/bench/wt-review-pgoracle/
nohup ~/bench/wt-review-pgoracle/esuyo-server --data-dir :memory: \
  --listen 127.0.0.1:19710 --auth trust --user esuyo > esuyo19710.log 2>&1 &
```

`pg_env.sh` must set `LD_LIBRARY_PATH` to the extracted `liburing`/`libpq`
directory (this is the client's LD_LIBRARY_PATH trick).

## Run

```sh
ssh -o BatchMode=yes miguel@192.168.5.40
cd ~/bench/wt-review-pgoracle
scp -r <repo>/scripts/review_pgoracle .   # copy harness (leader commits it)
export PYTHONPATH="$HOME/bench/pyclient:$PWD"
python -m review_pgoracle.harness \
  --pg-port 19700 --esuyo-port 19710 --cases 250 \
  --minimize --max-report 60 --out pgoracle-report.json
```

Use `--cases 1 --quick` for a smoke test. Ports 19700 (PG) and 19710-19719
(esuyo) are the only ones used. Kill only the PIDs you started; leave nothing
running when finished.
