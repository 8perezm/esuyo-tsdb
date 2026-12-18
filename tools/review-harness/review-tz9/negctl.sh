#!/bin/bash
# Negative controls for the review-tz9 differential, on dev-02.
set -u
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC=$HOME/bench/run/ccwrap.sh
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_BUILD_JOBS=6 RUST_TEST_THREADS=6
B=~/bench
W=$B/wt-review-tz9-srv
LOG=$W/log
mkdir -p "$LOG"
export PYTHONPATH=$HOME/bench/pyclient

echo "=== BUILD PRISTINE MAIN (debug) $(date -u) ==="
cd $B/wt-review-tz9-pristine || exit 9
flock -s -w 3600 $B/bench.lock timeout 1800 cargo build --bin esuyo-server 2>&1 | tail -8
echo "PRISTINE_BUILD_RC=${PIPESTATUS[0]}"
echo "=== DIFF vs PRISTINE $(date -u) ==="
cd $W || exit 9
ESUYO_BIN=$B/wt-review-tz9-pristine/target/debug/esuyo-server ES_DATA=$B/wt-review-tz9-srv/tz9revdiffdata-pristine \
  timeout 600 python3 diff.py > "$LOG/diff_pristine.log" 2>&1
echo "DIFF_PRISTINE_RC=$?"
grep -E "^SEED|^N_CASES" "$LOG/diff_pristine.log"
echo "PRISTINE_MISMATCH_LABELS:"
grep "^MISMATCH" "$LOG/diff_pristine.log" | sed -E 's/ +zone=.*//' | sort | uniq -c | head -30

echo "=== SCRATCH COPY: remove one funnel call $(date -u) ==="
mkdir -p $B/wt-review-tz9-scratch
tar -cf - --exclude=target --exclude=.git -C $B/wt-review-tz9-srv . | tar -xf - -C $B/wt-review-tz9-scratch
S=$B/wt-review-tz9-scratch
# Break ONLY the naive-timestamp arm of push_typed's funnel: identity instead of zone cast.
python3 - <<'PY'
import os
p=os.path.expanduser('~/bench/wt-review-tz9-scratch/src/sql/exec.rs')
s=open(p).read()
old='RawScalar::Timestamp(ns) => out.push(convert_temporal_ns(SqlType::Timestamp, *ns, def)),'
new='RawScalar::Timestamp(ns) => out.push(*ns), // NEGCTL: funnel call removed'
assert s.count(old)==1, s.count(old)
open(p,'w').write(s.replace(old,new))
print('SCRATCH_PATCH_OK')
PY
cd $S || exit 9
flock -s -w 3600 $B/bench.lock timeout 1800 cargo build --bin esuyo-server 2>&1 | tail -8
echo "SCRATCH_BUILD_RC=${PIPESTATUS[0]}"
echo "=== DIFF vs SCRATCH $(date -u) ==="
cd $W || exit 9
ESUYO_BIN=$S/target/debug/esuyo-server ES_DATA=$B/wt-review-tz9-srv/tz9revdiffdata-scratch \
  timeout 600 python3 diff.py > "$LOG/diff_scratch.log" 2>&1
echo "DIFF_SCRATCH_RC=$?"
grep -E "^SEED|^N_CASES" "$LOG/diff_scratch.log"
echo "SCRATCH_MISMATCH_LABELS:"
grep "^MISMATCH" "$LOG/diff_scratch.log" | sed -E 's/ +zone=.*//' | sort | uniq -c | head -30
echo "=== NEGCTL DONE $(date -u) ==="
