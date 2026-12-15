#!/bin/bash
# Finish the before/after benchmark suite. Detached on the bench laptop.
BASE="$HOME/bench/wt-perf-hunt"
cd "$BASE/src" || exit 1
export PYTHONPATH="$HOME/bench/pyclient"
C1=$(python3 -c 'print(",".join(f"Q{i:02d}" for i in range(1,21)))')
C2=$(python3 -c 'print(",".join(f"Q{i:02d}" for i in range(21,41)))')
run() {  # label port chunk
    echo "START $1 $3 $(date -Is)"
    flock -s -w 1800 "$HOME/bench/bench.lock" timeout 900 \
        python3 scripts/perf_hunt.py --port "$2" --repeat 5 \
        --only "$3" --label "$1" --out "$BASE/full-$1.jsonl" >> "$BASE/runall.log" 2>&1
    echo "DONE  $1 $3 rc=$? $(date -Is)"
}
# Wait for an already-running orphaned first chunk to finish.
while pgrep -f "perf_hunt.py --port 28720" >/dev/null 2>&1; do sleep 5; done
n=$(wc -l < "$BASE/full-before.jsonl" 2>/dev/null || echo 0)
[ "$n" -lt 20 ] && run before 28720 "$C1"
run before 28720 "$C2"
run after 28721 "$C1"
run after 28721 "$C2"
echo "ALL DONE $(date -Is)"
