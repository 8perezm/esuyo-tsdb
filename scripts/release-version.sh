#!/usr/bin/env bash
# Compute the next release version/tag and its release notes (issue #637).
#
# Version scheme: plain X.Y.Z tags, no "v" prefix, no leading zeroes.
#   * HEAD already tagged X.Y.Z  -> that tag (highest if several):
#     release it as-is, create no new tag. Re-runs are harmless (the
#     workflow skips a release that already exists).
#   * Otherwise, no tag >= 1.0.0 anywhere -> the first release, 1.0.0.
#   * Otherwise -> bump the highest X.Y.Z tag: patch by default,
#     minor if any commit since that tag has a line "+semver: minor"
#     (the whole line, surrounding whitespace ignored), major if any
#     has a line "+semver: major". Major wins over minor.
# Tags that are not plain X.Y.Z (v1.2.3, 1.2, 01.2.3, release-x, ...)
# are ignored everywhere.
#
# Release notes: non-merge commit subjects since the previous tag
# (all commits when there is none), "(#N)" references removed (they
# belong to another tracker), at most 200 subjects, each truncated
# to 200 characters.
#
# Usage: release-version.sh [repo-dir]
#   RELEASE_NOTES_FILE  notes output path (default: ./release-notes.md)
# Output: key=value lines on stdout (version, tag, previous_tag,
# create_tag, notes_file); the first four are also appended to
# $GITHUB_OUTPUT when that variable is set.
set -euo pipefail

repo=${1:-.}
notes_file=${RELEASE_NOTES_FILE:-./release-notes.md}
max_notes=200

is_version_tag() {
    [[ $1 =~ ^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$ ]]
}

# Highest plain X.Y.Z tag from stdin (one per line), or empty.
highest_tag() {
    local t best=""
    while IFS= read -r t; do
        [[ -n $t ]] && is_version_tag "$t" || continue
        if [[ -z $best ]] || [[ $(printf '%s\n%s\n' "$best" "$t" | sort -t. -k1,1n -k2,2n -k3,3n | tail -1) == "$t" ]]; then
            best=$t
        fi
    done
    printf '%s' "$best"
}

# Components to stdout: major minor patch
parts() { IFS=. read -r _a _b _c <<<"$1"; printf '%s %s %s' "$_a" "$_b" "$_c"; }

is_at_least_1() { local m; read -r m _ _ <<<"$(parts "$1")"; (( m >= 1 )); }

# Bump level (major|minor|patch) from commit messages in "$range".
bump_level() {
    git -C "$repo" log --format=%B "$1" 2>/dev/null | awk '
        { sub(/\r$/, ""); t = $0
          sub(/^[[:space:]]+/, "", t); sub(/[[:space:]]+$/, "", t)
          if (t == "+semver: major") major = 1
          else if (t == "+semver: minor") minor = 1 }
        END { print major ? "major" : (minor ? "minor" : "patch") }'
}

# Highest valid tag strictly below $1 whose commit is not HEAD itself
# (used for the notes range of an already-tagged HEAD). Falls back to
# the highest valid tag below $1 overall when none is an ancestor.
previous_below() {
    local want=$1 t best_anc="" best_any=""
    while IFS= read -r t; do
        [[ -n $t ]] && is_version_tag "$t" || continue
        [[ $(printf '%s\n%s\n' "$t" "$want" | sort -t. -k1,1n -k2,2n -k3,3n | tail -1) == "$want" && $t != "$want" ]] || continue
        best_any=$t
        if [[ $(git -C "$repo" rev-parse "$t^{commit}" 2>/dev/null) != $(git -C "$repo" rev-parse HEAD 2>/dev/null) ]] \
           && git -C "$repo" merge-base --is-ancestor "$t" HEAD 2>/dev/null; then
            if [[ -z $best_anc ]] || [[ $(printf '%s\n%s\n' "$best_anc" "$t" | sort -t. -k1,1n -k2,2n -k3,3n | tail -1) == "$t" ]]; then
                best_anc=$t
            fi
        fi
    done < <(git -C "$repo" tag --list)
    if [[ -n $best_anc ]]; then printf '%s' "$best_anc";
    elif [[ -n $best_any ]]; then
        # highest strictly-below overall
        local t2 best=""
        while IFS= read -r t2; do
            [[ -n $t2 ]] && is_version_tag "$t2" || continue
            [[ $(printf '%s\n%s\n' "$t2" "$want" | sort -t. -k1,1n -k2,2n -k3,3n | tail -1) == "$want" && $t2 != "$want" ]] || continue
            if [[ -z $best ]] || [[ $(printf '%s\n%s\n' "$best" "$t2" | sort -t. -k1,1n -k2,2n -k3,3n | tail -1) == "$t2" ]]; then best=$t2; fi
        done < <(git -C "$repo" tag --list)
        printf '%s' "$best"
    fi
}

main() {
    git -C "$repo" rev-parse --git-dir >/dev/null 2>&1 || { echo "release-version.sh: $repo is not a git checkout" >&2; exit 1; }
    git -C "$repo" rev-parse HEAD >/dev/null 2>&1 || { echo "release-version.sh: no HEAD commit in $repo" >&2; exit 1; }

    local all_tags highest exact version previous create_tag range
    all_tags=$(git -C "$repo" tag --list)
    highest=$(printf '%s\n' "$all_tags" | highest_tag)

    exact=$(git -C "$repo" tag --points-at HEAD | highest_tag)

    if [[ -n $exact ]]; then
        version=$exact
        create_tag=false
        previous=$(previous_below "$exact")
    elif [[ -z $highest ]] || ! is_at_least_1 "$highest"; then
        version=1.0.0
        create_tag=true
        previous=$highest
    else
        previous=$highest
        local major minor patch level
        read -r major minor patch <<<"$(parts "$highest")"
        level=$(bump_level "$highest..HEAD")
        case $level in
            major) version="$((major + 1)).0.0" ;;
            minor) version="$major.$((minor + 1)).0" ;;
            *)     version="$major.$minor.$((patch + 1))" ;;
        esac
        create_tag=true
    fi

    if [[ -n $previous ]]; then range="$previous..HEAD"; else range="HEAD"; fi

    mkdir -p "$(dirname "$notes_file")"
    {
        local total=0
        total=$(git -C "$repo" log --no-merges --format=%s "$range" | grep -c . || true)
        git -C "$repo" log --no-merges --format=%s "$range" | awk -v max="$max_notes" '
            NR > max { next }
            { line = $0
              # Drop parenthetical groups holding only (#N) refs: (#42), (#1, #2).
              while (match(line, /[[:space:]]*\([[:space:]]*#[0-9][0-9]*([[:space:]]*,[[:space:]]*#[0-9][0-9]*)*[[:space:]]*\)/)) {
                  line = substr(line, 1, RSTART - 1) substr(line, RSTART + RLENGTH)
              }
              # A trailing parenthetical that also carries words keeps the
              # words, minus #N refs and separators: (#404 F2) -> (F2),
              # (#569-#574) -> dropped entirely.
              if (match(line, /\([^()]*\)[[:space:]]*$/)) {
                  grp = substr(line, RSTART, RLENGTH)
                  inner = grp; sub(/^\(/, "", inner); sub(/\)[[:space:]]*$/, "", inner)
                  if (inner ~ /#[0-9]/) {
                      cleaned = inner; gsub(/#[0-9][0-9]*/, "", cleaned)
                      gsub(/[[:space:]]+/, " ", cleaned)
                      sub(/^[ ,;-]+/, "", cleaned); sub(/[ ,;-]+$/, "", cleaned)
                      prefix = substr(line, 1, RSTART - 1)
                      if (cleaned == "") { sub(/[[:space:]]+$/, "", prefix); line = prefix }
                      else { line = prefix "(" cleaned ")" }
                  }
              }
              sub(/[[:space:]]+$/, "", line)
              if (length(line) > 200) line = substr(line, 1, 200)
              print "- " line }'
        if [[ $total -eq 0 ]]; then
            printf -- '- (no non-merge commits since the previous tag)\n'
        elif [[ $total -gt $max_notes ]]; then
            printf -- '- ... (%s more commits not shown)\n' "$((total - max_notes))"
        fi
    } > "$notes_file"

    printf 'version=%s\n' "$version"
    printf 'tag=%s\n' "$version"
    printf 'previous_tag=%s\n' "$previous"
    printf 'create_tag=%s\n' "$create_tag"
    printf 'notes_file=%s\n' "$notes_file"

    if [[ -n ${GITHUB_OUTPUT:-} ]]; then
        printf 'version=%s\ntag=%s\nprevious_tag=%s\ncreate_tag=%s\n' \
            "$version" "$version" "$previous" "$create_tag" >> "$GITHUB_OUTPUT"
    fi
}

main "$@"
