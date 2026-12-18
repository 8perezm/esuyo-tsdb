#!/bin/bash
# Runs remaining speed chunks sequentially, each under the laptop quiet wrapper.
set -u
cd "$HOME/bench/cat8rev"
run_chunk() {
  g="$1"; r0="$2"; r1="$3"; tag="$4"
  echo "CHUNK_START $tag $(date -u)"
  ~/bench/run/quiet python3 "$HOME/bench/cat8rev/speed8r.py" "$g" "$r0" "$r1" "$HOME/bench/cat8rev/logs/$tag.tsv" > "$HOME/bench/cat8rev/logs/$tag.console" 2>&1
  echo "CHUNK_END $tag rc=$? lines=$(wc -l < $HOME/bench/cat8rev/logs/$tag.tsv 2>/dev/null) $(date -u)"
}
run_chunk point 6 9 point-r6-9
run_chunk bulk1 1 7 bulk1-r1-7
run_chunk bulk2 1 7 bulk2-r1-7
echo "RUN_SPEED8R_DONE $(date -u)"
