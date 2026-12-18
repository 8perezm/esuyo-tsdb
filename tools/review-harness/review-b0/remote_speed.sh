#!/bin/bash
# 7-alternation release A/B on the laptop, quiet, load<2, main/main control.
set -uo pipefail
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
export PYTHONPATH="$HOME/bench/pyclient${PYTHONPATH:+:$PYTHONPATH}"
B=~/bench/review-b0/perf
EV=$B/speed
mkdir -p "$EV"
P=$B/bins/bin-pristine
S=$B/bins/bin-split
echo "load at start: $(cut -d' ' -f1-3 /proc/loadavg)"
shapes="insert1 copy1m point_simple agg"
for shape in $shapes; do
  echo "=== $shape ==="
  for i in 1 2 3 4 5 6 7; do
    if (( i % 2 == 1 )); then bin="$S"; tag="s-${shape}-$i"; else bin="$P"; tag="m-${shape}-$i"; fi
    ESUYO_BIN="$bin" timeout 120 ~/bench/run/quiet python3 $B/speed_ab.py "$shape" "$tag" > "$EV/$tag.json" 2>"$EV/$tag.err"
    echo "  $tag $(cat "$EV/$tag.json" | head -c 160)"
  done
done
echo "=== control: pristine vs pristine, insert1 ==="
for i in 1 2 3 4 5 6 7; do
  ESUYO_BIN="$P" timeout 120 ~/bench/run/quiet python3 $B/speed_ab.py insert1 "ctrl-$i" > "$EV/ctrl-$i.json" 2>"$EV/ctrl-$i.err"
  echo "  ctrl-$i $(cat "$EV/ctrl-$i.json" | head -c 160)"
done
echo SPEED_DONE
