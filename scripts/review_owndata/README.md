# Harnesses for the own-data adversarial review

All run against a loopback `esuyo-server` with `--auth trust`. On the laptop:

```
export PYTHONPATH=$HOME/bench/pyclient
./esuyo-fixed --data-dir data --listen 127.0.0.1:19560 --auth trust --wal-sync none &
python3 stress_pk.py --port 19560 --sessions 24 --keys 48 --rounds 10 --seed 3 \
    --cluster --unique --tag t
python3 upsert_counter.py --port 19560 --sessions 16 --iters 40 --cluster
python3 numeric_paths.py --port 19560 --tag t
```

- `stress_pk.py`: concurrent plain INSERT / ON CONFLICT DO NOTHING / DO UPDATE /
  UPDATE-key over overlapping PKs with a SEAL/VACUUM/CREATE INDEX/DROP INDEX/
  DELETE noise thread. Verifies `count(*) = count(DISTINCT k)` and dumps every
  duplicate group. Exit 0 = invariant held.
- `upsert_counter.py`: N sessions doing `ON CONFLICT DO UPDATE SET v = v + 1`
  on one key; lost updates show as `final_v < successes`.
- `numeric_paths.py`: LATEST ON / SAMPLE BY aggregates / top-N with
  variable-width NUMERIC vs generic ORDER BY / GROUP BY, across fresh, sealed,
  tombstoned and overlaid states.

Findings and full results are in `docs/review-owndata.md`.
