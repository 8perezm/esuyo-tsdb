#!/usr/bin/env bash
# Smoke-test a locally built esuyo-tsdb container image. No push, no
# registry: the image must already exist on this host's Docker.
#
# Usage: container-smoke.sh <image> [expected-version] [name-prefix]
#   image             image reference (e.g. esuyo-tsdb:1.2.3-amd64)
#   expected-version  plain X.Y.Z the binaries must report via
#                     --version (default: empty = only check that
#                     --version answers with a version line)
#   name-prefix       prefix for the throwaway container/volume
#                     (default: esuyo-smoke)
#
# Needs on the host: docker and psql (postgresql-client). The test
# binds 127.0.0.1:$ESUYO_SMOKE_PORT (default 15432) only.
#
# What it proves, in order:
#   1. --version of both server and gateway names the expected version
#   2. starting without ESUYO_PASSWORD refuses (the default listen
#      address is non-loopback, so a password is required)
#   3. with ESUYO_PASSWORD: create a table, insert a row, select it
#      back through psql
#   4. after `docker restart`, the row is still there (named volume)
# Prints one PASS line per step plus a final count; exits 1 at the
# first failing step. The container and volume are removed on exit.
set -euo pipefail

image=${1:?usage: container-smoke.sh <image> [expected-version] [name-prefix]}
expected=${2:-}
prefix=${3:-esuyo-smoke}
port=${ESUYO_SMOKE_PORT:-15432}
name="${prefix}-$$"
volume="${prefix}-data-$$"
# The --rm runs below (--version, no-password refusal) would each
# leave an anonymous volume behind for the image's /data VOLUME;
# they share this named one instead, removed by the same trap.
check_volume="${prefix}-checkdata-$$"
steps=0

fail() {
    echo "container-smoke: FAIL: $*" >&2
    exit 1
}

note() {
    steps=$((steps + 1))
    echo "container-smoke: PASS [$steps] $*"
}

command -v docker >/dev/null 2>&1 || fail "docker is not on PATH"
command -v psql >/dev/null 2>&1 \
    || fail "psql is not on PATH (install postgresql-client)"
docker image inspect "$image" >/dev/null 2>&1 \
    || fail "image '$image' is not present locally"

cleanup() {
    docker rm -f "$name" >/dev/null 2>&1 || true
    docker volume rm "$volume" >/dev/null 2>&1 || true
    docker volume rm "$check_volume" >/dev/null 2>&1 || true
}
trap cleanup EXIT

docker volume create "$check_volume" >/dev/null \
    || fail "could not create volume '$check_volume'"

# --- 1. version lines -------------------------------------------------
got=$(docker run --rm -v "$check_volume:/data" "$image" --version 2>&1) \
    || fail "esuyo-server --version failed: $got"
if [[ -n $expected ]]; then
    [[ $got == "esuyo-server $expected" ]] \
        || fail "esuyo-server --version is '$got', expected 'esuyo-server $expected'"
else
    [[ $got =~ ^esuyo-server\ [^[:space:]]+ ]] \
        || fail "esuyo-server --version is '$got' (no version word)"
fi
note "--version: $got"

got=$(docker run --rm -v "$check_volume:/data" \
    --entrypoint /usr/local/bin/esuyo-gateway \
    "$image" --version 2>&1) \
    || fail "esuyo-gateway --version failed: $got"
if [[ -n $expected ]]; then
    [[ $got == "esuyo-gateway $expected" ]] \
        || fail "esuyo-gateway --version is '$got', expected 'esuyo-gateway $expected'"
else
    [[ $got =~ ^esuyo-gateway\ [^[:space:]]+ ]] \
        || fail "esuyo-gateway --version is '$got' (no version word)"
fi
note "--version: $got"

# --- 2. no password -> refuses ---------------------------------------
if out=$(docker run --rm -v "$check_volume:/data" "$image" 2>&1); then
    fail "container started without ESUYO_PASSWORD (output: $out)"
fi
grep -qi 'password' <<<"$out" \
    || fail "no-password start refused, but not over a password: $out"
note "starting without ESUYO_PASSWORD refuses (password required)"

# --- 3. start with password, create/insert/select over psql ----------
if [[ -n ${ESUYO_SMOKE_PASSWORD:-} ]]; then
    pw=$ESUYO_SMOKE_PASSWORD
elif command -v openssl >/dev/null 2>&1; then
    pw=$(openssl rand -hex 16)
elif [[ -x /dev/urandom ]]; then
    pw=$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')
else
    fail "no way to generate a throwaway password (need openssl or /dev/urandom); set ESUYO_SMOKE_PASSWORD"
fi
[[ -n $pw ]] || fail "generated password is empty"

psql_q() {
    PGPASSWORD="$pw" psql -h 127.0.0.1 -p "$port" -U esuyo -d esuyo \
        -v ON_ERROR_STOP=1 -qAtc "$1"
}

wait_ready() {
    local i
    for i in $(seq 1 60); do
        if [[ $(docker inspect -f '{{.State.Running}}' "$name" 2>/dev/null) != "true" ]]; then
            docker logs "$name" >&2 2>/dev/null || true
            fail "container '$name' is not running"
        fi
        if psql_q "SELECT 1" >/dev/null 2>&1; then
            return 0
        fi
        sleep 1
    done
    docker logs "$name" >&2 2>/dev/null || true
    fail "server did not answer psql on 127.0.0.1:$port within 60 s"
}

docker volume create "$volume" >/dev/null \
    || fail "could not create volume '$volume'"
docker run -d --name "$name" -v "$volume:/data" \
    -e ESUYO_PASSWORD="$pw" -p "127.0.0.1:$port:5432" "$image" >/dev/null \
    || fail "could not start container '$name'"
wait_ready
note "started with ESUYO_PASSWORD and answers psql on 127.0.0.1:$port"

psql_q "CREATE TABLE smoke (id INTEGER, note TEXT)" >/dev/null \
    || fail "CREATE TABLE over psql failed"
psql_q "INSERT INTO smoke VALUES (691, 'container-smoke')" >/dev/null \
    || fail "INSERT over psql failed"
got=$(psql_q "SELECT note FROM smoke WHERE id = 691") \
    || fail "SELECT over psql failed"
[[ $got == "container-smoke" ]] \
    || fail "SELECT returned '$got', expected 'container-smoke'"
note "create + insert + select over psql (row: $got)"

# --- 4. restart keeps the data (named volume) -------------------------
docker restart "$name" >/dev/null || fail "docker restart failed"
wait_ready
got=$(psql_q "SELECT note FROM smoke WHERE id = 691") \
    || fail "SELECT after restart failed"
[[ $got == "container-smoke" ]] \
    || fail "SELECT after restart returned '$got', expected 'container-smoke'"
note "data still there after container restart (row: $got)"

echo "container-smoke: PASS all $steps steps for image '$image'"
