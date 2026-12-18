#!/bin/bash
# reviewer cat9 speed runner: 9 alternations in 3 quiet chunks (<600 s each).
# usage: run_speed9r.sh <group>
set -u
G="$1"
D="$HOME/bench/cat9rev"
mkdir -p "$D/logs"
for chunk in "0 2" "3 5" "6 8"; do
  set -- $chunk; r0=$1; r1=$2
  tag="${G}-r${r0}-${r1}"
  echo "CHUNK_START $tag $(date -u)"
  $HOME/bench/run/quiet python3 "$D/speed9r.py" "$G" "$r0" "$r1" "$D/logs/${tag}.tsv" > "$D/logs/${tag}.console" 2>&1
  rc=$?
  echo "CHUNK_END $tag rc=$rc lines=$(wc -l < $D/logs/${tag}.tsv 2>/dev/null) $(date -u)"
  tail -2 "$D/logs/${tag}.console"
done
echo "RUN_SPEED9R_DONE group=$G $(date -u)"
