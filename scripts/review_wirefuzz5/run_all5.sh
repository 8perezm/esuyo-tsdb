#!/bin/bash
# Bench runner for the wirefuzz audit. Run on the Linux benchmark laptop
# from the copied worktree src dir:
#   bash scripts/review_wirefuzz/run_all.sh [phase...]
# Starts loopback-only servers on ports 20100-20149, runs the Python
# harness phases, kills only its own PIDs. Logs/results land in
# /dev/shm/wf5/runall5/ (round-2: binaries via WF3_BIN/WF3_GW).
set -u
cd "$(dirname "$0")/../.." || exit 1
SRC=$PWD
RUN=/dev/shm/wf5/runall5
TARGET=${CARGO_TARGET_DIR:-$HOME/bench/wt-review-wirefuzz/target}
BIN=${WF3_BIN:-/dev/shm/wf3/esuyo-server}
BINDBG=$TARGET/debug/esuyo-server
GW=${WF3_GW:-/dev/shm/wf3/esuyo-gateway}
mkdir -p "$RUN/logs" "$RUN/data-a" "$RUN/data-b" "$RUN/copyroot/subdir" "$RUN/results"
export REPL_SECRET='wirefuzz-cluster-secret-7f3a'
printf '%s' "$REPL_SECRET" > "$RUN/cluster.secret"
printf '%s\n' 'WireFuzzPW!42' > "$RUN/client.password"
printf '2024-01-01 00:00:00+00\tAAA\t7\n' > "$RUN/copyroot/in_ok.csv"
printf '2024-01-01 00:00:00+00\tAAA\t7\n' > "$RUN/copyroot/seed.csv"
ln -sf /etc/passwd "$RUN/copyroot/alink.csv" 2>/dev/null || true
mkfifo "$RUN/copyroot/afifo" 2>/dev/null || true
ln "$RUN/copyroot/seed.csv" "$RUN/copyroot/hard.csv" 2>/dev/null || true
OUT=$RUN/results/results.jsonl
: > "$OUT"
PIDS=()

start() { # name logfile -- cmd...
  local name=$1; shift
  local log=$1; shift
  # setsid: own process group so killall_mine can TERM the whole tree
  # (killing a bare `timeout` wrapper would orphan the server child).
  setsid timeout 1800 "$@" >"$RUN/logs/$log" 2>&1 &
  local p=$!
  PIDS+=($p)
  echo "$p" > "$RUN/logs/$name.pid"
  echo "started $name pid=$p"
}

kill_group() {
  local p=$1
  kill -TERM "-$p" 2>/dev/null || kill "$p" 2>/dev/null || true
}

killall_mine() {
  for p in "${PIDS[@]}"; do
    kill_group "$p"
  done
  sleep 1
  for p in "${PIDS[@]}"; do
    kill -9 "-$p" 2>/dev/null || kill -9 "$p" 2>/dev/null || true
  done
  PIDS=()
}
trap killall_mine EXIT

wait_pg() { # port
  local port=$1
  for _ in $(seq 1 60); do
    if (echo > "/dev/tcp/127.0.0.1/$port") 2>/dev/null; then return 0; fi
    sleep 0.5
  done
  echo "port $port never came up" >&2
  return 1
}

want() { # phase-name ; no args = all
  [ $# -eq 0 ] && return 0
  case " $* " in *" $1 "*) return 0;; *) return 1;; esac
}

# ---- config-refusal probes (fast-fail binaries) ---------------------------
if want config "$@"; then
  echo "== config refusals =="
  timeout 10 "$BIN" --data-dir :memory: --listen 0.0.0.0:20130 --auth trust \
      > "$RUN/logs/refuse-trust-nonloopback.log" 2>&1
  echo "trust-nonloopback exit=$? : $(head -c 300 $RUN/logs/refuse-trust-nonloopback.log)"
  timeout 10 "$BIN" --data-dir :memory: --listen 127.0.0.1:20131 --auth trust \
      --role leader --repl-listen 0.0.0.0:20132 \
      > "$RUN/logs/refuse-repl-nosecret-nonloopback.log" 2>&1
  echo "repl-nosecret-nonloopback exit=$? : $(head -c 300 $RUN/logs/refuse-repl-nosecret-nonloopback.log)"
  timeout 10 "$BIN" --data-dir "$RUN/data-a" --listen 127.0.0.1:20133 --auth trust \
      --metrics-listen 0.0.0.0:20134 \
      > "$RUN/logs/refuse-metrics-nonloopback.log" 2>&1
  echo "metrics-nonloopback exit=$? : $(head -c 300 $RUN/logs/refuse-metrics-nonloopback.log)"
  # M-1: a loopback repl listener without a secret is refused too,
  # unless --repl-insecure-loopback is passed explicitly.
  timeout 10 "$BIN" --data-dir "$RUN/data-b" --listen 127.0.0.1:20135 --auth trust \
      --role leader --repl-listen 127.0.0.1:20136 \
      > "$RUN/logs/refuse-repl-nosecret-loopback.log" 2>&1
  echo "repl-nosecret-loopback exit=$? : $(head -c 300 $RUN/logs/refuse-repl-nosecret-loopback.log)"
fi

# ---- Server A: trust PG + secret repl + metrics + copy-dir ----------------
if want main "$@" || want startup "$@" || want protocol "$@" || want mutation "$@" \
   || want flood "$@" || want repl "$@" || want gateway "$@" || want metrics "$@" \
   || want copyfile "$@" || want hostile "$@"; then
  start a a.log "$BIN" --data-dir "$RUN/data-a" \
    --listen 127.0.0.1:20100 --auth trust \
    --max-connections 20 --statement-timeout-ms 5000 \
    --role leader --repl-listen 127.0.0.1:20104 \
    --cluster-secret-file "$RUN/cluster.secret" \
    --metrics-listen 127.0.0.1:20110 \
    --copy-dir "$RUN/copyroot"
  APID=$(cat "$RUN/logs/a.pid")
  wait_pg 20100 || exit 1
  wait_pg 20104 || true
  APG=$(ss -ltnp 2>/dev/null | grep 20100 | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2)
  echo "server A shell-pid=$APID pg-pid=${APG:-unknown}"
fi

if want startup "$@" || [ $# -eq 0 ]; then
  python3 scripts/review_wirefuzz/wirefuzz.py --phase startup --pg 20100 --out "$OUT"
fi
if want protocol "$@" || [ $# -eq 0 ]; then
  python3 scripts/review_wirefuzz/wirefuzz.py --phase protocol --pg 20100 --out "$OUT"
fi
if want mutation "$@" || [ $# -eq 0 ]; then
  python3 scripts/review_wirefuzz/wirefuzz.py --phase mutation --pg 20100 --out "$OUT" --iterations 250
fi

# ---- Server B: no-secret repl (loopback, explicit insecure opt-in) ----------
if want repl "$@" || [ $# -eq 0 ]; then
  start b b.log "$BIN" --data-dir "$RUN/data-b" \
    --listen 127.0.0.1:20111 --auth trust \
    --role leader --repl-listen 127.0.0.1:20112 \
    --repl-insecure-loopback
  wait_pg 20112 || exit 1
  export REPL_SECRET='wirefuzz-cluster-secret-7f3a'
  BPG=$(ss -ltnp 2>/dev/null | grep 20112 | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2)
  python3 scripts/review_wirefuzz/wirefuzz.py --phase repl \
    --repl-secret-port 20104 --repl-nosecret-port 20112 \
    --repl-pid "${BPG:-}" --out "$OUT"
  echo "== repl logs (secret must not appear) =="
  grep -n "wirefuzz-cluster-secret" "$RUN/logs/a.log" "$RUN/logs/b.log" && echo SECRET-LEAK-IN-REPL-LOG || echo "no secret in repl logs"
fi

# ---- gateway ---------------------------------------------------------------
if want gateway "$@" || [ $# -eq 0 ]; then
  if [ -x "$GW" ]; then
    start gw gw.log "$GW" --listen 127.0.0.1:20107 \
      --node 127.0.0.1:20100@127.0.0.1:20104 \
      --auth scram --password-file "$RUN/client.password" \
      --backend-auth trust \
      --cluster-secret-file "$RUN/cluster.secret" \
      --max-connections 20
    wait_pg 20107 || echo "gateway did not come up (see gw.log)"
    python3 scripts/review_wirefuzz/wirefuzz.py --phase gateway --gateway 20107 --pg 20100 --out "$OUT"
  else
    echo "gateway binary missing, skipping"
  fi
fi

# ---- auth modes (:memory: servers, all three up for one phase run) ----------
if want auth "$@" || [ $# -eq 0 ]; then
  start auth-scram "auth-scram.log" "$BIN" --data-dir :memory: \
    --listen 127.0.0.1:20101 --auth scram --password-file "$RUN/client.password" \
    --max-connections 50
  start auth-md5 "auth-md5.log" "$BIN" --data-dir :memory: \
    --listen 127.0.0.1:20102 --auth md5 --password-file "$RUN/client.password" \
    --max-connections 50
  start auth-cleartext "auth-cleartext.log" "$BIN" --data-dir :memory: \
    --listen 127.0.0.1:20103 --auth cleartext --password-file "$RUN/client.password" \
    --max-connections 50
  wait_pg 20101 && wait_pg 20102 && wait_pg 20103
  python3 scripts/review_wirefuzz/wirefuzz.py --phase auth \
    --pg-scram 20101 --pg-md5 20102 --pg-cleartext 20103 --out "$OUT"
  for n in auth-scram auth-md5 auth-cleartext; do
    p=$(cat "$RUN/logs/$n.pid")
    kill_group "$p"
    PIDS=("${PIDS[@]/$p/}")
  done
  sleep 1
fi

# ---- metrics + copyfile ------------------------------------------------------
if want metrics "$@" || [ $# -eq 0 ]; then
  python3 scripts/review_wirefuzz/wirefuzz.py --phase metrics --metrics 20110 --out "$OUT"
fi
if want copyfile "$@" || [ $# -eq 0 ]; then
  python3 scripts/review_wirefuzz/wirefuzz.py --phase copyfile --pg 20100 \
    --copy-root "$RUN/copyroot" --out "$OUT"
fi

# ---- flood / slowloris --------------------------------------------------------
if want flood "$@" || [ $# -eq 0 ]; then
  python3 scripts/review_wirefuzz/wirefuzz.py --phase flood --pg 20100 \
    --pid "${APG:-}" --out "$OUT"
fi

# ---- hostile SQL corpus ---------------------------------------------------------
if want hostile "$@" || [ $# -eq 0 ]; then
  python3 scripts/review_wirefuzz/wirefuzz.py --phase timeout-probe --pg 20100 --out "$OUT"
  python3 scripts/review_wirefuzz/hostile_sql.py --pg 20100 \
    --pid "${APG:-}" --out "$OUT" \
    --corpus scripts/review_wirefuzz/corpus/hostile.sql \
    > "$RUN/logs/hostile.log" 2>&1 || true
  tail -n 25 "$RUN/logs/hostile.log"
fi

# ---- leakage + permission probes -------------------------------------------------
echo "== secret leakage scan (logs) =="
grep -l "WireFuzzPW" "$RUN"/logs/*.log 2>/dev/null && echo "LEAK: client password in logs" || echo "no client password in logs"
grep -l "wirefuzz-cluster-secret" "$RUN"/logs/*.log 2>/dev/null && echo "LEAK: cluster secret in logs" || echo "no cluster secret in logs"
echo "== data dir permissions =="
stat -c '%a %n' "$RUN/data-a" "$RUN/data-a"/* 2>/dev/null | head -n 15
echo "== cmdline check (passwords must not be argv) =="
for f in "$RUN"/logs/*.pid; do
  p=$(cat "$f"); tr '\0' ' ' < "/proc/$p/cmdline" 2>/dev/null | head -c 300; echo " [pid $p]"
done

killall_mine
trap - EXIT
echo "RUN_ALL_DONE results=$OUT"
wc -l "$OUT" || true


