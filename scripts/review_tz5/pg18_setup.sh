#!/usr/bin/env bash
# Provision a user-space PostgreSQL 18 oracle on the laptop (no sudo).
# Usage: bash pg18_setup.sh [port]
set -u
PORT=${1:-19750}
BASE=$HOME/bench/pg18
BIN=$BASE/usr/lib/postgresql/18/bin
DEB=$BASE/postgresql-18.deb
mkdir -p "$BASE/debs" "$BASE/usr"
URL='https://apt.postgresql.org/pub/repos/apt/pool/main/p/postgresql-18/postgresql-18_18.7-1~20261215.1443.g5a25d8c20bc.pgdg24.04%2B1_amd64.deb'
if [ ! -x "$BIN/postgres" ]; then
  echo "downloading $URL"
  timeout 300 curl -fsSL "$URL" -o "$DEB" || exit 1
  dpkg -x "$DEB" "$BASE/usr" || exit 1
fi
echo "--- binaries ---"
ls "$BIN" | head
echo "--- ldd postgres (missing libs) ---"
LD_LIBRARY_PATH=$BASE/usr/lib/x86_64-linux-gnu ldd "$BIN/postgres" 2>&1 | grep -i "not found" || echo "all libs present"
echo "PG18_BIN=$BIN"
