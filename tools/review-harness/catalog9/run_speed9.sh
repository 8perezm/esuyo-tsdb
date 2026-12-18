#!/bin/bash
# catalog9: reviewer-style speed under the laptop quiet wrapper.
# usage: run_speed9.sh <tag>   (groups point/bulk1/bulk2 rounds 0-2 each)
set -u
TAG="${1:-all}"
mkdir -p "$HOME/bench/catalog9/logs"
run_chunk() {
  g="$1"; r0="$2"; r1="$3"; tag="$4"
  echo "CHUNK_START $tag $(date -u)"
  ~/bench/run/quiet python3 "$HOME/bench/catalog9/speed9.py" "$g" "$r0" "$r1" "$HOME/bench/catalog9/logs/$tag.tsv" > "$HOME/bench/catalog9/logs/$tag.console" 2>&1
  echo "CHUNK_END $tag rc=$? lines=$(wc -l < $HOME/bench/catalog9/logs/$tag.tsv 2>/dev/null) $(date -u)"
}
if [ "$TAG" = point ] || [ "$TAG" = all ]; then run_chunk point 0 2 point-r0-2; fi
if [ "$TAG" = bulk1 ] || [ "$TAG" = all ]; then run_chunk bulk1 0 2 bulk1-r0-2; fi
if [ "$TAG" = bulk2 ] || [ "$TAG" = all ]; then run_chunk bulk2 0 2 bulk2-r0-2; fi
echo "RUN_SPEED9_DONE $(date -u)"
