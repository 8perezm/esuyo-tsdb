#!/usr/bin/env bash
# Publish the multi-arch container image tags from per-arch digests.
#
# Usage: container-merge.sh <image-repo> <version> <digest1> [digest2]
#   image-repo   repository without tag/digest, e.g.
#                ghcr.io/8perezm/esuyo-tsdb (release) or
#                localhost:5000/esuyo-tsdb-smoke (CI smoke registry)
#   version      plain X.Y.Z release version
#   digest1/2    per-arch image digests (sha256:…), already pushed
#                (by digest) and smoke-tested by the caller
#
# The caller must already be logged in to the registry. This script:
#   1. reads org.opencontainers.image.version from EACH digest and
#      refuses unless it equals <version> (label reads use the
#      config-labels template path on a single-arch digest — proven
#      against a real registry; the wrong field path, or reading an
#      index tag, fails);
#   2. reads the version currently on :latest, if :latest exists:
#      - a "not found"-style error means no :latest yet (first
#        publish) — that is the ONLY unreadable case that proceeds;
#      - any other error (auth, network, template/shape problems,
#        empty version label) FAILS the script without touching
#        :latest — overwriting an unreadable :latest could move it
#        backwards, so it never proceeds on a guess;
#      - :latest may be a multi-arch index or a single-arch manifest;
#        '{{ json .Manifest }}' is parsed for the first digest (or
#        the descriptor digest for a single-arch manifest);
#   3. creates <version> (and :latest, unless the current :latest
#      version is strictly newer — sort -V) as one manifest list
#      over the given digest(s), then verifies <version> resolves.
#
# Re-running with the same version is harmless: the same manifest is
# re-created and :latest is rewritten with the same value.
set -euo pipefail

image=${1:?usage: container-merge.sh <image-repo> <version> <digest1> [digest2]}
version=${2:?usage: container-merge.sh <image-repo> <version> <digest1> [digest2]}
digest1=${3:?usage: container-merge.sh <image-repo> <version> <digest1> [digest2]}
digest2=${4:-}

fail() { echo "container-merge: FAIL: $*" >&2; exit 1; }

[[ $version =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] \
    || fail "version '$version' is not plain X.Y.Z"

py=
for cand in python3 python; do
    if command -v "$cand" >/dev/null 2>&1 && "$cand" --version >/dev/null 2>&1; then
        py=$cand; break
    fi
done
[[ -n $py ]] || fail "a working python3/python is needed to parse imagetools JSON output"

label_of() {
    docker buildx imagetools inspect \
        --format '{{ index .Image.Config.Labels "org.opencontainers.image.version" }}' \
        "$1"
}

# --- 1. both digests must carry this exact version label --------------
digests=("$digest1")
[[ -n $digest2 ]] && digests+=("$digest2")
for d in "${digests[@]}"; do
    [[ $d == sha256:* ]] || fail "digest '$d' does not look like sha256:…"
    built=$(label_of "$image@$d") \
        || fail "cannot read version label of $image@$d"
    [[ $built == "$version" ]] \
        || fail "$image@$d is labelled '$built', expected '$version'"
    echo "container-merge: $d labelled $built"
done

# --- 2. what version is :latest at now? --------------------------------
tmpdir=$(mktemp -d)
trap 'rm -rf "$tmpdir"' EXIT
err_file="$tmpdir/latest.err"
current=
if manifest_json=$(docker buildx imagetools inspect \
        --format '{{ json .Manifest }}' "$image:latest" 2>"$err_file"); then
    first=$(printf '%s' "$manifest_json" | "$py" -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    sys.exit(1)
if isinstance(d.get("manifests"), list):
    if not d["manifests"]:
        sys.exit(1)
    print(d["manifests"][0].get("digest", ""))
elif d.get("digest"):
    print(d["digest"])
else:
    sys.exit(1)
') || fail ":latest exists but its manifest is unreadable; refusing to overwrite it"
    [[ $first == sha256:* ]] \
        || fail ":latest exists but no first digest could be read ('$first'); refusing to overwrite it"
    current=$(label_of "$image@$first") \
        || fail "cannot read version label of :latest ($image@$first); refusing to overwrite :latest"
    [[ -n $current ]] \
        || fail ":latest ($image@$first) carries no version label; refusing to guess and overwrite it"
    echo "container-merge: :latest currently labelled $current"
elif grep -qiE 'not found|manifest unknown|does not exist|no such (image|manifest)|MANIFEST_UNKNOWN|NAME_UNKNOWN' "$err_file"; then
    echo "container-merge: no :latest yet ($(cat "$err_file"))"
else
    fail "cannot read :latest for a reason other than 'does not exist' — refusing to overwrite it: $(cat "$err_file")"
fi

# --- 3. create the multi-arch tags -------------------------------------
tags=(-t "$image:$version")
if [[ -n $current && $current != "$version" \
      && $(printf '%s\n%s\n' "$version" "$current" | sort -V | tail -n 1) == "$current" ]]; then
    echo "container-merge: :latest stays at $current (newer than $version)"
else
    tags+=(-t "$image:latest")
    echo "container-merge: publishing :latest at $version (currently: ${current:-none})"
fi
sources=()
for d in "${digests[@]}"; do sources+=("$image@$d"); done
docker buildx imagetools create "${tags[@]}" "${sources[@]}"
docker buildx imagetools inspect "$image:$version" >/dev/null \
    || fail "created tag $image:$version does not resolve afterwards"
echo "container-merge: PASS published $image:$version${current:+ (latest was $current)} from ${#digests[@]} digest(s)"
