#!/bin/bash
# Round-6 flake classification. Usage: flake_run.sh <src-dir> <target-dir> <label>
# Runs the two select_stream timing tests N times alone and under CPU load.
set -u
SRC="$1"; TGT="$2"; LABEL="$3"
B="$HOME/bench/wt-review-powerloss6"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export CC="$HOME/bench/run/ccwrap.sh"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export CARGO_TARGET_DIR="$TGT"
cd "$SRC" || exit 2
LOG="$B/runs7/flake-$LABEL.log"; mkdir -p "$B/runs7"

run_one() {
  local t="$1"
  local out
  out=$(timeout 180 cargo test --all-features --test select_stream "$t" -- --exact 2>&1)
  local rc=$?
  echo "$rc $(echo "$out" | grep -E '^test result:' | tail -1)"
}

echo "=== $LABEL $(date -u) load=$(cut -d' ' -f1 /proc/loadavg) ===" | tee -a "$LOG"
for t in cancel_request_aborts_stalled_stream stalled_stream_statement_timeout_frees_blocking_thread; do
  a=0
  for i in $(seq 1 20); do
    r=$(run_one "$t"); echo "ALONE $t #$i $r" | tee -a "$LOG"
    case "$r" in 0*) ;; *) a=$((a+1));; esac
  done
  echo "ALONE_TOTAL $t fails=$a/20" | tee -a "$LOG"

  # CPU load ~15: 15 timeout-wrapped burners, tracked by PID, killed by us only.
  pids=""
  for i in $(seq 1 15); do
    timeout 900 bash -c 'while :; do :; done' >/dev/null 2>&1 &
    pids="$pids $!"
  done
  sleep 2
  b=0
  for i in $(seq 1 10); do
    r=$(run_one "$t"); echo "LOAD $t #$i $r load=$(cut -d' ' -f1 /proc/loadavg)" | tee -a "$LOG"
    case "$r" in 0*) ;; *) b=$((b+1));; esac
  done
  # kill only our own burner PIDs
  for p in $pids; do kill "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  echo "LOAD_TOTAL $t fails=$b/10" | tee -a "$LOG"
done
echo "=== $LABEL DONE $(date -u) ===" | tee -a "$LOG"
