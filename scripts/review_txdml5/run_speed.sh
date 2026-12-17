#!/bin/bash
# 5 alternations, each under ~/bench/run/quiet, laptop. Builds already done.
set -u
export PATH="$HOME/.cargo/bin:$PATH"
export PYTHONPATH="$HOME/bench/pyclient"
NEW=/dev/shm/txdml5-new-target/release/esuyo-server
OLD=/dev/shm/txdml5-main-target/release/esuyo-server
WORK=/dev/shm/txdml5-speed
OUT=/dev/shm/txdml5-speed/results.jsonl
mkdir -p "$WORK"
: > "$OUT"
for rep in 0 1 2 3 4; do
  if [ $((rep % 2)) -eq 0 ]; then order="new,old"; else order="old,new"; fi
  echo "=== rep $rep order $order $(date -u) ==="
  $HOME/bench/run/quiet python3 $HOME/bench/wt-review-txdml5-speed.py \
    --new-bin "$NEW" --old-bin "$OLD" --work-dir "$WORK" --order "$order" --rep "$rep" --out "$OUT"
  echo "REP_${rep}_RC=$?"
done
python3 - "$OUT" <<'PY'
import json, statistics, sys
recs=[json.loads(l) for l in open(sys.argv[1]) if l.strip()]
keys=recs[0]["new"].keys()
print("SUMMARY (new=fix, old=main; +pct means fix slower)")
for k in keys:
    nv=[r["new"][k] for r in recs]; ov=[r["old"][k] for r in recs]
    mn,mo=statistics.median(nv),statistics.median(ov)
    print(f"  {k}: new_med={mn:.3f}s old_med={mo:.3f}s regression={100*(mn-mo)/mo:+.1f}%")
print("REPS", len(recs))
PY
echo SPEED_DONE
