#!/usr/bin/env bash
# Package the built server binary into the release download (issue #637).
#
# Usage: package-release.sh <version> [repo-dir] [bin-dir] [out-dir]
#   version   plain X.Y.Z release version/tag (no "v")
#   repo-dir  checkout root (default .)
#   bin-dir   directory holding esuyo-server (default <repo>/target/release)
#   out-dir   asset output directory (default <repo>/release-assets)
#
# Writes <out-dir>/esuyo-<version>-linux-x86_64.tar.gz holding a
# top-level esuyo-<version>-linux-x86_64/ directory with esuyo-server,
# esuyo-gateway, LICENSE, README.md and NOTICE when the repo has one, plus the
# matching <tarball>.sha256 file (sha256sum format). Prints both
# asset paths, one per line.
set -euo pipefail

version=${1:?usage: package-release.sh <version> [repo-dir] [bin-dir] [out-dir]}
repo=${2:-.}
bin_dir=${3:-$repo/target/release}
out_dir=${4:-$repo/release-assets}

[[ $version =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]] \
    || { echo "package-release.sh: version '$version' is not plain X.Y.Z" >&2; exit 1; }
for bin in esuyo-server esuyo-gateway; do
    [[ -x $bin_dir/$bin ]] \
        || { echo "package-release.sh: $bin_dir/$bin not found or not executable" >&2; exit 1; }
done
[[ -f $repo/LICENSE ]] || { echo "package-release.sh: $repo/LICENSE missing" >&2; exit 1; }
[[ -f $repo/README.md ]] || { echo "package-release.sh: $repo/README.md missing" >&2; exit 1; }

pkg=esuyo-$version-linux-x86_64
mkdir -p "$out_dir"
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
mkdir -p "$stage/$pkg"
cp "$bin_dir/esuyo-server" "$bin_dir/esuyo-gateway" "$stage/$pkg/"
cp "$repo/LICENSE" "$repo/README.md" "$stage/$pkg/"
[[ -f $repo/NOTICE ]] && cp "$repo/NOTICE" "$stage/$pkg/"

tar --sort=name --owner=0 --group=0 --numeric-owner \
    -czf "$out_dir/$pkg.tar.gz" -C "$stage" "$pkg"
( cd "$out_dir" && sha256sum "$pkg.tar.gz" > "$pkg.tar.gz.sha256" )

printf '%s\n%s\n' "$out_dir/$pkg.tar.gz" "$out_dir/$pkg.tar.gz.sha256"
