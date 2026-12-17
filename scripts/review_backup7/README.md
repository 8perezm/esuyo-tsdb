# review-backup7 harnesses (independent review of fix/backup5, round 6)

All scripts run on `agent@192.168.5.56` with
`PYTHONPATH=$HOME/bench/pyclient`, `ESUYO_BIN` pointing at a release binary,
and loopback `RB_PORT0=21800` (ports 21801–21849). Run data lives under
`/dev/shm/rb7-*`.

* `to_main.patch` — `git diff HEAD main -- src Cargo.toml`; apply with
  `patch -p1` to a copy of the branch source to build the true-`main` oracle.
* `to_prefix.patch` — reverse of `adc030f`; apply to build the pre-fix oracle.
* `poison_driver.py` — runs `scripts/review_backup6/nasty_loop.py` N times and
  tallies apply-poison (exit 2). Usage: `poison_driver.py <label> <nasty-rounds>
  <count> <port0>`. `NASTY_ROUNDS=0` is the no-backup control.
* `faults7.py` + `fault_shim.c` — 10 failure injections (ENOSPC/EDQUOT/EIO via
  configurable-errno LD_PRELOAD, EACCES, corrupt column) with main-vs-fix
  SQLSTATE/text comparison. Build: `gcc -shared -fPIC -o fault_shim.so
  fault_shim.c -ldl`.
* `orphans7.py` — plants 1,000 orphan `.checksums-*.tmp`, checks startup sweep
  and runs verify-data/backup/verify/restore/VACUUM/COMPRESS with them present.
* `items34_7.py` — missing var-numeric offsets message, zeroed sealed partition
  refusal (offline + online), and compressed/empty/sealed-empty backup variants.
* `stress_and_sql7.py` — copy of `review_backup4/stress_and_sql.py` with ONLY
  the stale intruder assertion patched to accept `(ERR, msg, SQLSTATE)` as well
  as the old `(ERR, dest_exists)` shape; the product harness is untouched.
