#!/bin/bash
# tz11 dev-02 gates + correctness, SEQUENTIAL (one cargo process at a time).
# Logs under ~/bench/wt-tz11-fix-srv/log/. Ports: PG 23710, ES 23713.
set -u
W=$HOME/bench/wt-tz11-fix-srv
LOG=$W/log
mkdir -p "$LOG"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
export PYTHONPATH=$HOME/bench/pyclient
D=$W/target/debug/esuyo-server
step() { echo "=== STEP $1 $(date -u) ===" >> "$LOG/gates_driver.log"; }
cd "$W" || exit 9

step fmt
touch /tmp/tz11_fmt_marker; sleep 1
flock -s -w 3600 ~/bench/bench.lock timeout 600 cargo fmt > "$LOG/fmt_apply.log" 2>&1
echo "FMT_APPLY_RC=$?" >> "$LOG/gates_driver.log"
flock -s -w 3600 ~/bench/bench.lock timeout 600 cargo fmt --check > "$LOG/fmt.log" 2>&1
echo "FMT_CHECK_RC=$?" >> "$LOG/gates_driver.log"
find src tests -name "*.rs" -newer /tmp/tz11_fmt_marker >> "$LOG/gates_driver.log" 2>/dev/null

step clippy
flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo clippy --all-features --all-targets -- -D warnings > "$LOG/clippy.log" 2>&1
echo "CLIPPY_RC=$?" >> "$LOG/gates_driver.log"

step targeted_x3
for i in 1 2 3; do
  flock -s -w 3600 ~/bench/bench.lock timeout 1200 cargo test --all-features --test sql_timezones --test tz6_fixes --test pg_protocol --test constraints --test transactions_pg --test roles > "$LOG/targeted$i.log" 2>&1
  echo "TARGETED${i}_RC=$?" >> "$LOG/gates_driver.log"
done
# tz11 unit tests (memo/parse/fill classification) once, release-independent:
step tz11_unittests
flock -s -w 3600 ~/bench/bench.lock timeout 1200 cargo test --all-features --lib tz11_ > "$LOG/tz11_unittests.log" 2>&1
echo "TZ11_UNIT_RC=$?" >> "$LOG/gates_driver.log"
grep -E "^test |test result" "$LOG/tz11_unittests.log" >> "$LOG/gates_driver.log" 2>/dev/null

step build_debug_bin
flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo build --bin esuyo-server > "$LOG/build_bin.log" 2>&1
echo "BUILD_BIN_RC=$?" >> "$LOG/gates_driver.log"
ls -l "$D" >> "$LOG/gates_driver.log" 2>&1

step pg_oracle
bash "$W/tz11scripts/pg_start_tz11.sh" 23710 > "$LOG/pg_start.log" 2>&1
echo "PG_RC=$?" >> "$LOG/gates_driver.log"

PGDSN="host=127.0.0.1 port=23710 dbname=postgres user=miguel"

step diff702
ESUYO_BIN=$D ES_PORT=23713 PG_DSN="$PGDSN" ES_DATA=$W/tz11diff702 timeout 900 python3 "$W/scripts/tz9/write_paths_diff.py" > "$LOG/diff702.log" 2>&1
echo "DIFF702_RC=$?" >> "$LOG/gates_driver.log"
grep -E "^SEED|^N_CASES|MISMATCHES" "$LOG/diff702.log" >> "$LOG/gates_driver.log" 2>/dev/null

step reviewer_diff_1344
ESUYO_BIN=$D ES_DATA=$W/tz11revdiff timeout 900 python3 "$W/tz11scripts/diff.py" > "$LOG/diff1344.log" 2>&1
echo "DIFF1344_RC=$?" >> "$LOG/gates_driver.log"
grep -E "^SEED|^N_CASES|MISMATCHES" "$LOG/diff1344.log" >> "$LOG/gates_driver.log" 2>/dev/null

step pk_zones
ESUYO_BIN=$D ES_DATA=$W/tz11pkdata ES_PORT=23713 timeout 600 python3 "$W/tz11scripts/pk_zones.py" > "$LOG/pk_zones.log" 2>&1
echo "PK_RC=$?" >> "$LOG/gates_driver.log"
tail -3 "$LOG/pk_zones.log" >> "$LOG/gates_driver.log" 2>/dev/null

step parallel_zone
ESUYO_BIN=$D ES_DATA=$W/run_par timeout 900 python3 "$W/tz11scripts/parallel_zone.py" > "$LOG/parallel_zone.log" 2>&1
echo "PAR_RC=$?" >> "$LOG/gates_driver.log"
tail -3 "$LOG/parallel_zone.log" >> "$LOG/gates_driver.log" 2>/dev/null

step memo_zones
ESUYO_BIN=$D ES_DATA=$W/tz11memo ES_PORT=23713 PG_DSN="$PGDSN" TAG=branch timeout 900 python3 "$W/tz11scripts/memo_zones.py" > "$LOG/memo_branch.log" 2>&1
echo "MEMO_RC=$?" >> "$LOG/gates_driver.log"
grep -E "N=|MISMATCH" "$LOG/memo_branch.log" | tail -5 >> "$LOG/gates_driver.log" 2>/dev/null

step defaults_probe
ESUYO_BIN=$D ES_DATA=$W/tz11defaults ES_PORT=23713 PG_DSN="$PGDSN" TAG=branch timeout 900 python3 "$W/tz11scripts/defaults_probe.py" > "$LOG/defaults_probe.log" 2>&1
echo "DEFAULTS_RC=$?" >> "$LOG/gates_driver.log"
grep -E "^TAG=|MISMATCH" "$LOG/defaults_probe.log" >> "$LOG/gates_driver.log" 2>/dev/null

step negctl_pristine
mkdir -p $HOME/bench/wt-tz11-pristine-dbg
tar -xzf ~/bench/pristine-main-f534fec.tgz -C $HOME/bench/wt-tz11-pristine-dbg
find $HOME/bench/wt-tz11-pristine-dbg/src $HOME/bench/wt-tz11-pristine-dbg/tests -type f -exec touch {} + 2>/dev/null
cd $HOME/bench/wt-tz11-pristine-dbg || exit 9
flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo build --bin esuyo-server > "$LOG/negctl_pristine_build.log" 2>&1
echo "NEGCTL_PRISTINE_BUILD_RC=$?" >> "$LOG/gates_driver.log"
cd "$W" || exit 9
ESUYO_BIN=$HOME/bench/wt-tz11-pristine-dbg/target/debug/esuyo-server ES_DATA=$W/tz11revdiff-pristine timeout 900 python3 "$W/tz11scripts/diff.py" > "$LOG/diff1344_pristine_negctl.log" 2>&1
echo "NEGCTL_PRISTINE_DIFF_RC=$?" >> "$LOG/gates_driver.log"
grep -E "^SEED|^N_CASES|MISMATCHES" "$LOG/diff1344_pristine_negctl.log" >> "$LOG/gates_driver.log" 2>/dev/null

step negctl_scratch
mkdir -p $HOME/bench/wt-tz11-scratch
tar -cf - --exclude=target --exclude=.git -C "$W" . | tar -xf - -C $HOME/bench/wt-tz11-scratch
python3 - <<'PY' >> "$LOG/gates_driver.log" 2>&1
import os
p=os.path.expanduser('~/bench/wt-tz11-scratch/src/sql/exec.rs')
s=open(p).read()
old='RawScalar::Timestamp(ns) => out.push(convert_temporal_ns(SqlType::Timestamp, *ns, def)),'
new='RawScalar::Timestamp(ns) => out.push(*ns), // NEGCTL tz11: funnel call removed'
assert s.count(old)==1, s.count(old)
open(p,'w').write(s.replace(old,new))
print('SCRATCH_PATCH_OK')
PY
cd $HOME/bench/wt-tz11-scratch || exit 9
flock -s -w 3600 ~/bench/bench.lock timeout 1800 cargo build --bin esuyo-server > "$LOG/negctl_scratch_build.log" 2>&1
echo "NEGCTL_SCRATCH_BUILD_RC=$?" >> "$LOG/gates_driver.log"
cd "$W" || exit 9
ESUYO_BIN=$HOME/bench/wt-tz11-scratch/target/debug/esuyo-server ES_DATA=$W/tz11revdiff-scratch timeout 900 python3 "$W/tz11scripts/diff.py" > "$LOG/diff1344_scratch_negctl.log" 2>&1
echo "NEGCTL_SCRATCH_DIFF_RC=$?" >> "$LOG/gates_driver.log"
grep -E "^SEED|^N_CASES|MISMATCHES" "$LOG/diff1344_scratch_negctl.log" >> "$LOG/gates_driver.log" 2>/dev/null
# Scratch must ALSO fail the tz11 defaults probe (ALTER fill funnel):
ESUYO_BIN=$HOME/bench/wt-tz11-scratch/target/debug/esuyo-server ES_DATA=$W/tz11defaults-scratch ES_PORT=23713 PG_DSN="$PGDSN" TAG=scratch timeout 900 python3 "$W/tz11scripts/defaults_probe.py" > "$LOG/defaults_scratch_negctl.log" 2>&1
echo "NEGCTL_SCRATCH_DEFAULTS_RC=$?" >> "$LOG/gates_driver.log"
grep -E "^TAG=|MISMATCH" "$LOG/defaults_scratch_negctl.log" >> "$LOG/gates_driver.log" 2>/dev/null

step suites_x2
acquire_slot() {
  local n
  for n in 1 2 3; do
    exec 9>~/bench/suite-slot-$n.lock
    if flock -n 9; then echo "SLOT=$n" >> "$LOG/gates_driver.log"; return 0; fi
    exec 9>&-
  done
  for n in 1 2 3; do
    exec 9>~/bench/suite-slot-$n.lock
    if flock -w 5400 9; then echo "SLOT_WAITED=$n" >> "$LOG/gates_driver.log"; return 0; fi
    exec 9>&-
  done
  return 1
}
for i in 1 2; do
  acquire_slot || { echo "NO_SLOT_SUITE$i" >> "$LOG/gates_driver.log"; continue; }
  echo "SUITE${i}_START $(date -u) load=$(cut -d' ' -f1 /proc/loadavg)" >> "$LOG/gates_driver.log"
  flock -s -w 3600 ~/bench/bench.lock timeout 3600 cargo test --all-features --no-fail-fast > "$LOG/suite$i.log" 2>&1
  echo "SUITE${i}_RC=$? $(date -u)" >> "$LOG/gates_driver.log"
  flock -u 9; exec 9>&-
done

step done
echo "GATES_ALL_DONE $(date -u)" >> "$LOG/gates_driver.log"
