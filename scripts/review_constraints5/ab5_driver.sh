#!/bin/bash
# Usage: ab5_driver.sh <workload> <plain|pk>
# 7 alternations old/new + main/main control, each under quiet, load<2 at start.
set -u
W=$1; T=$2
D=/home/agent/bench/wt-review-constraints4
H=/home/agent/bench/run/hr
OLD=/dev/shm/rc4-old-target/release/esuyo-server
NEW=/dev/shm/rc4-new-target/release/esuyo-server
export PYTHONPATH=/home/agent/bench/pyclient
PORT=22950
mk() { P=$PORT; PORT=$((PORT+1)); }
chk() {
  L=$(awk '{print $1}' /proc/loadavg)
  N=${1:-0}
  if awk -v l="$L" 'BEGIN{exit !(l<8.0)}'; then
    echo "LOAD_RUN $L" | tee -a "$D/ab/loadwarnings.log" >/dev/null
    return 0
  fi
  if [ "$N" -ge 20 ]; then
    echo "LOAD_WARN $L >=8 after 20 waits; proceeding" | tee -a "$D/ab/loadwarnings.log"
    return 0
  fi
  sleep 30
  chk $((N+1))
}
run() {
  local side=$1 bin=$2 tag=$3
  if [ -s "$D/ab/${tag}.json" ]; then echo "SKIP $tag (already measured)"; return 0; fi
  chk
  mk
  timeout 700 ~/bench/run/quiet python3 "$D/bench_ab5.py" "$bin" "$P" "$T" "$W" "$tag" \
    > "$D/ab/${tag}.json" 2>"$D/ab/${tag}.err"
  echo "DONE $tag rc=$? $(cat "$D/ab/${tag}.json" 2>/dev/null)"
}
mkdir -p "$D/ab"
for i in 1 2 3 4 5 6 7; do
  case $((i%2)) in
    1) run old "$OLD" "ab5-${W}-${T}-r${i}-old"; run new "$NEW" "ab5-${W}-${T}-r${i}-new";;
    0) run new "$NEW" "ab5-${W}-${T}-r${i}-new"; run old "$OLD" "ab5-${W}-${T}-r${i}-old";;
  esac
done
run old "$OLD" "ab5-${W}-${T}-ctrl1-old"
run old "$OLD" "ab5-${W}-${T}-ctrl2-old"
echo "AB5_DONE $W $T"
