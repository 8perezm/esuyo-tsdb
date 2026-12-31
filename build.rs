//! Compute `ESUYO_VERSION` (semantic `X.Y.Z`) from git tags.
//!
//! Scheme (issues #196, #637): tags are plain `X.Y.Z` (no `v`
//! prefix, no leading zeroes). A clean build exactly on such a tag
//! reports exactly that version (`1.2.3`). Commits past a tag stay
//! distinguishable from every release version by construction: the
//! core stays the tag and a `-dev.<commits-since-tag>` pre-release
//! plus `+<short sha>` metadata is added (`1.2.3-dev.4+abc1234`), so
//! a past-tag build can never read as a plain `X.Y.Z` release; a
//! dirty tracked tree adds `.dirty` to the pre-release past a tag
//! (`1.2.3-dev.4.dirty+abc1234`) or `-dirty` exactly on a tag
//! (`1.2.3-dirty`). Without usable git metadata (source tarball,
//! `git` missing from `PATH`, a shallow clone, no reachable plain
//! `X.Y.Z` tag, or a tag that does not parse) the build falls back
//! to the `version` field of `Cargo.toml` and says so in a
//! `cargo:warning`; the build itself never fails for version reasons.
//!
//! The pure parsing/formatting helpers below (`parse_version_tag`,
//! `parse_describe`, `format_version`, `compute_version`) have no I/O
//! and are unit-tested directly; `compute_for_dir` is the thin `git`
//! caller over them and is unit-tested against temporary repositories
//! built by the tests themselves. Callers must trim CR/LF everywhere:
//! `git` output and `.git` files may carry CRLF on Windows.
//!
//! One explicit override sits above all of that: when the environment
//! variable `ESUYO_RELEASE_VERSION` holds a plain `X.Y.Z` version it
//! is reported verbatim. Container builds set it that way (the Docker
//! build context carries no `.git`, so git cannot describe the build
//! there, and the `Cargo.toml` fallback would misreport a release);
//! the release workflow passes the same version it tags. An empty or
//! unparsable value is ignored (with a warning) and the computation
//! below runs as before — the build never fails for version reasons.

use std::path::{Path, PathBuf};
use std::process::Command;

/// A parsed `git describe` result against a plain `X.Y.Z` tag.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Described {
    major: u64,
    minor: u64,
    patch: u64,
    /// Commits reachable from HEAD since the tag (0 at the tag).
    ahead: u64,
    /// Short commit id from `git describe` (`-g<sha>`), when past it.
    short: Option<String>,
}

/// Parse a release tag of exactly the form `X.Y.Z`: three
/// dot-separated decimal components, no `v` prefix, no suffix, no
/// leading zeroes. Anything else (`v1.2.3`, `1.2`, `1.2.3.4`,
/// `01.2.3`, `release-1`, `1.2.3-rc1`) is not a release tag.
fn parse_version_tag(s: &str) -> Option<(u64, u64, u64)> {
    let s = s.trim();
    let mut parts = s.split('.');
    let raw = [parts.next()?, parts.next()?, parts.next()?];
    if parts.next().is_some() || raw.iter().any(|p| p.len() > 1 && p.starts_with('0')) {
        return None;
    }
    Some((
        parse_digits(raw[0])?,
        parse_digits(raw[1])?,
        parse_digits(raw[2])?,
    ))
}

fn parse_digits(s: &str) -> Option<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<u64>().ok()
}

/// Parse `git describe --tags --match '[0-9]*.[0-9]*.[0-9]*'` output:
/// either the tag itself (`1.2.3`) or `<tag>-<ahead>-g<short>`
/// (`1.2.3-4-gabc1234`). A trailing `-dirty` (present only if a
/// caller adds `--dirty`; this build script detects dirtiness
/// itself) is tolerated and ignored here.
fn parse_describe(s: &str) -> Option<Described> {
    let s = s.trim().strip_suffix("-dirty").unwrap_or_else(|| s.trim());
    if let Some((major, minor, patch)) = parse_version_tag(s) {
        return Some(Described {
            major,
            minor,
            patch,
            ahead: 0,
            short: None,
        });
    }
    let mut it = s.split('-');
    let tag = it.next()?;
    let (major, minor, patch) = parse_version_tag(tag)?;
    let ahead = parse_digits(it.next()?)?;
    let g = it.next()?;
    if it.next().is_some() {
        return None;
    }
    let short = g.strip_prefix('g')?;
    if short.len() < 4 || short.len() > 40 || !short.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    Some(Described {
        major,
        minor,
        patch,
        ahead,
        short: Some(short.to_string()),
    })
}

/// Format the version string for one described state: exactly on a
/// tag the core is the tag (`1.2.3`, plus `-dirty` when dirty);
/// past a tag the core stays the tag and `-dev.<ahead>` (plus
/// `.dirty` when dirty) and `+<short sha>` metadata make the build
/// distinguishable from any plain `X.Y.Z` release.
fn format_version(d: &Described, dirty: bool) -> String {
    let mut out = format!("{}.{}.{}", d.major, d.minor, d.patch);
    if d.ahead == 0 {
        if dirty {
            out.push_str("-dirty");
        }
        return out;
    }
    out.push_str(&format!("-dev.{}", d.ahead));
    if dirty {
        out.push_str(".dirty");
    }
    if let Some(short) = &d.short {
        out.push('+');
        out.push_str(short);
    }
    out
}

/// Pure top-level computation: use the described version when
/// `describe` parses, else the `Cargo.toml` fallback verbatim
/// (trimmed). `dirty` only affects the described form; a tarball
/// fallback has no tree state to report.
fn compute_version(fallback: &str, describe: Option<&str>, dirty: bool) -> String {
    if let Some(d) = describe.and_then(parse_describe) {
        return format_version(&d, dirty);
    }
    fallback.trim().to_string()
}

/// The explicit `ESUYO_RELEASE_VERSION` override: `Some("X.Y.Z")`
/// only when the value (trimmed) parses as a plain release tag.
/// Empty, unset and unparsable values are `None` (ignored), so a
/// stray or mistyped variable can only lose the override, never
/// invent a version. Returned verbatim (trimmed, no leading zeroes
/// survive `parse_version_tag`, so the string is already canonical).
fn release_version_override(value: Option<&str>) -> Option<String> {
    let v = value?.trim();
    if v.is_empty() {
        return None;
    }
    parse_version_tag(v).map(|(major, minor, patch)| format!("{major}.{minor}.{patch}"))
}

struct Computed {
    version: String,
    /// Human-readable reason when the fallback was used.
    warning: Option<String>,
}

/// Highest plain `X.Y.Z` tag in a newline-separated tag list (the
/// output of `git tag --points-at HEAD`), or None when none parses.
/// Numeric comparison, so `1.10.0` beats `1.9.9`.
fn highest_version_tag(list: &str) -> Option<(u64, u64, u64)> {
    list.lines().filter_map(parse_version_tag).max()
}

fn git_output(dir: &Path, args: &[&str]) -> Option<String> {
    // GIT_OPTIONAL_LOCKS=0: status must not refresh/write the index.
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .env("GIT_OPTIONAL_LOCKS", "0")
        .args(args)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    Some(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

/// Compute the version for the checkout at `dir`. Never fails: any
/// git problem (missing binary, not a repository, shallow clone, no
/// matching tag, unparsable describe output) yields `fallback` plus
/// a warning string for the caller to surface.
fn compute_for_dir(dir: &Path, fallback: &str) -> Computed {
    let fallback = fallback.trim().to_string();
    let warn = |reason: String| Computed {
        version: fallback.clone(),
        warning: Some(reason),
    };

    // A shallow clone cannot count commits since the tag honestly.
    // `git rev-parse` answers this for worktrees and submodules too;
    // a missing binary fails every command below the same way.
    match git_output(dir, &["rev-parse", "--is-shallow-repository"]) {
        Some(v) if v == "true" => {
            return warn(format!(
                "shallow git checkout: cannot count commits since the latest \
                 X.Y.Z tag; falling back to Cargo.toml version {fallback}"
            ));
        }
        Some(_) => {}
        None => {
            return warn(format!(
                "git is unavailable or {dir:?} is not a git checkout; \
                 falling back to Cargo.toml version {fallback}"
            ));
        }
    }

    // Exactly on a tag: report that tag verbatim. `git describe`
    // may pick between several tags on one commit by its own rules,
    // so take the highest plain X.Y.Z tag pointing at HEAD instead;
    // a missing `tag` answer simply falls through to describe.
    let describe = git_output(dir, &["tag", "--points-at", "HEAD"])
        .and_then(|tags| highest_version_tag(&tags))
        .map(|(major, minor, patch)| format!("{major}.{minor}.{patch}"))
        .or_else(|| {
            git_output(
                dir,
                &[
                    "describe",
                    "--tags",
                    "--match",
                    "[0-9]*.[0-9]*.[0-9]*",
                    "--abbrev=7",
                    "HEAD",
                ],
            )
        });
    let describe = match describe {
        Some(d) => d,
        None => {
            return warn(format!(
                "no X.Y.Z tag reachable from HEAD; falling back to \
                 Cargo.toml version {fallback}"
            ));
        }
    };
    if parse_describe(&describe).is_none() {
        return warn(format!(
            "nearest X.Y.Z tag {describe:?} does not parse; falling back \
             to Cargo.toml version {fallback}"
        ));
    }

    // Dirty = tracked changes (staged or not). Untracked files do not
    // invalidate a version. `--porcelain` lines are trimmed of any CR
    // (CRLF checkouts / Windows) before the emptiness test.
    let status = git_output(dir, &["status", "--porcelain", "--untracked-files=no"]);
    let dirty = match &status {
        Some(s) => s.lines().any(|l| !l.trim().is_empty()),
        None => {
            return warn(format!(
                "git status failed; falling back to Cargo.toml version {fallback}"
            ));
        }
    };

    Computed {
        version: compute_version(&fallback, Some(&describe), dirty),
        warning: None,
    }
}

/// Resolve the real git directory for a checkout whose `.git` may be
/// a directory (normal clone) or a file holding `gitdir: <path>`
/// (linked worktree / submodule). Relative targets resolve against
/// the checkout root; CR/LF around the line is stripped.
fn resolve_git_dir(manifest: &Path) -> Option<PathBuf> {
    let dot = manifest.join(".git");
    let meta = std::fs::metadata(&dot).ok()?;
    if meta.is_dir() {
        return Some(dot);
    }
    let text = std::fs::read_to_string(&dot).ok()?;
    let line = text.lines().next()?.trim();
    let target = line.strip_prefix("gitdir:")?.trim();
    if target.is_empty() {
        return None;
    }
    let p = PathBuf::from(target);
    Some(if p.is_absolute() { p } else { manifest.join(p) })
}

fn read_trimmed(path: &Path) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    Some(text.trim().to_string())
}

/// Files (and the tags directory) cargo should rerun this script
/// for: `HEAD`, the ref it points at when that ref file exists, and
/// `packed-refs` when it exists, in both the worktree gitdir and the
/// common dir (linked worktrees keep `HEAD` per-worktree but refs and
/// `packed-refs` in the common dir). Only existing paths are emitted
/// — watching a path that does not exist would rerun the script on
/// every build. A created/deleted loose tag still lands via the
/// `refs/tags` directory entry.
fn rerun_paths(manifest: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = Vec::new();
    let mut push = |p: PathBuf| {
        if p.exists() && !out.contains(&p) {
            out.push(p);
        }
    };
    let Some(gitdir) = resolve_git_dir(manifest) else {
        return out;
    };
    // A `.git` FILE (worktree/submodule pointer) is worth watching;
    // a `.git` directory is not (its index and logs change far more
    // often than HEAD, and only HEAD/refs matter here).
    let dot_git = manifest.join(".git");
    if dot_git.is_file() {
        push(dot_git);
    }
    let head = gitdir.join("HEAD");
    push(head.clone());

    let common = read_trimmed(&gitdir.join("commondir"))
        .map(|rel| {
            let p = PathBuf::from(rel);
            if p.is_absolute() {
                p
            } else {
                gitdir.join(p)
            }
        })
        .unwrap_or_else(|| gitdir.clone());

    if let Some(head_text) = read_trimmed(&head) {
        if let Some(refname) = head_text.strip_prefix("ref:") {
            let refname = refname.trim();
            if !refname.is_empty() {
                push(gitdir.join(refname));
                push(common.join(refname));
            }
        }
    }
    push(gitdir.join("packed-refs"));
    push(common.join("packed-refs"));
    push(common.join("refs").join("tags"));
    push(gitdir.join("refs").join("tags"));
    out
}

fn main() {
    let manifest =
        PathBuf::from(std::env::var("CARGO_MANIFEST_DIR").unwrap_or_else(|_| ".".to_string()));
    let fallback = std::env::var("CARGO_PKG_VERSION").unwrap_or_else(|_| "0.1.0".to_string());

    for path in rerun_paths(&manifest) {
        println!("cargo:rerun-if-changed={}", path.display());
    }
    // The git paths above catch version changes (new commit/tag). The
    // source-tree paths below make `-dirty` honest at rebuild time: a
    // source edit already forces recompilation, so rerunning this
    // script then costs one `git status` and no extra rebuild, while
    // a no-op build (nothing edited) reruns nothing. Without them a
    // clean->dirty edit would keep reporting the cached clean version
    // (verified on a bench host, semver-196 harness phase 1 follow-up).
    for rel in ["src", "Cargo.toml", "build.rs"] {
        let p = manifest.join(rel);
        if p.exists() {
            println!("cargo:rerun-if-changed={}", p.display());
        }
    }

    // The explicit release override (container/release builds without
    // usable git metadata) wins over git and over the fallback; a
    // set-but-unparsable value only adds a warning and falls through.
    println!("cargo:rerun-if-env-changed=ESUYO_RELEASE_VERSION");
    let raw_override = std::env::var("ESUYO_RELEASE_VERSION").ok();
    let computed = if let Some(version) = release_version_override(raw_override.as_deref()) {
        Computed {
            version,
            warning: None,
        }
    } else {
        let mut c = compute_for_dir(&manifest, &fallback);
        if let Some(raw) = raw_override.as_deref().filter(|s| !s.trim().is_empty()) {
            let w = format!(
                "ESUYO_RELEASE_VERSION {:?} is not a plain X.Y.Z version; ignoring it",
                raw.trim()
            );
            c.warning = Some(match c.warning {
                Some(prev) => format!("{w}; {prev}"),
                None => w,
            });
        }
        c
    };
    if let Some(w) = &computed.warning {
        println!("cargo:warning={w}");
    }
    println!("cargo:rustc-env=ESUYO_VERSION={}", computed.version);
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static SEQ: AtomicU64 = AtomicU64::new(0);

    // --- pure parsing/formatting (N cases counted in the harness) ---

    #[test]
    fn parse_version_tag_cases() {
        let good: [(&str, (u64, u64, u64)); 5] = [
            ("0.1.0", (0, 1, 0)),
            ("1.0.0", (1, 0, 0)),
            ("0.12.0", (0, 12, 0)),
            ("1.2.3", (1, 2, 3)),
            (" 2.3.4\r\n", (2, 3, 4)),
        ];
        for (s, want) in good {
            assert_eq!(parse_version_tag(s), Some(want), "tag {s:?}");
        }
        let bad = [
            "v1.0.0",
            "1.0",
            "1.0.0.0",
            "01.0.0",
            "1.02.0",
            "a.b.0",
            "1..0",
            "-1.0.0",
            "1.0.0-rc1",
            "",
            "release-foo",
            "99999999999999999999999.0.0",
        ];
        for s in bad {
            assert_eq!(parse_version_tag(s), None, "tag {s:?} must not parse");
        }
        // Highest exact tag is numeric, not lexical.
        assert_eq!(
            highest_version_tag("1.9.9\n1.10.0\nv9.9.9\n1.2\n"),
            Some((1, 10, 0))
        );
        assert_eq!(highest_version_tag("v1.2.3\nrelease-x\n"), None);
    }

    #[test]
    fn parse_describe_and_format_cases() {
        let d = parse_describe("1.2.3").expect("exact");
        assert_eq!(format_version(&d, false), "1.2.3");
        assert_eq!(format_version(&d, true), "1.2.3-dirty");

        let d = parse_describe("0.1.0").expect("exact zero patch");
        assert_eq!(format_version(&d, false), "0.1.0");

        // Past a tag the core stays the tag: `-dev.<ahead>+<sha>`
        // can never be mistaken for a plain X.Y.Z release.
        let d = parse_describe("0.1.0-37-gabc1234").expect("ahead");
        assert_eq!(format_version(&d, false), "0.1.0-dev.37+abc1234");
        assert_eq!(format_version(&d, true), "0.1.0-dev.37.dirty+abc1234");

        let d = parse_describe("1.2.3-1-gdeadbee-dirty\r\n").expect("dirty suffix tolerated");
        assert_eq!(format_version(&d, true), "1.2.3-dev.1.dirty+deadbee");
        assert_eq!(format_version(&d, false), "1.2.3-dev.1+deadbee");

        for s in [
            "v0.1.0-3-gabc1234",
            "0.1-3-gabc1234",
            "01.2.3-3-gabc1234",
            "0.1.0-x-gabc1234",
            "0.1.0-3-abc1234",
            "0.1.0-3-gxyz",
            "0.1.0-3-gabc",
            "0.1.0-3-gabc1234-extra",
            "foo",
            "",
        ] {
            assert_eq!(parse_describe(s), None, "describe {s:?} must not parse");
        }
    }

    #[test]
    fn release_version_override_cases() {
        assert_eq!(
            release_version_override(Some("1.2.3")).as_deref(),
            Some("1.2.3")
        );
        assert_eq!(
            release_version_override(Some(" 10.20.30\r\n")).as_deref(),
            Some("10.20.30")
        );
        assert_eq!(release_version_override(Some("")), None);
        assert_eq!(release_version_override(Some("   ")), None);
        assert_eq!(release_version_override(None), None);
        for bad in ["v1.2.3", "1.2", "1.2.3.4", "01.2.3", "1.2.3-rc1", "latest"] {
            assert_eq!(
                release_version_override(Some(bad)),
                None,
                "override {bad:?} must be ignored"
            );
        }
    }

    #[test]
    fn compute_version_fallback_cases() {
        assert_eq!(compute_version("0.1.0", None, false), "0.1.0");
        assert_eq!(compute_version("0.1.0", Some("nonsense"), true), "0.1.0");
        assert_eq!(
            compute_version("0.1.0", Some("0.1.0-2-g00aa11b"), false),
            "0.1.0-dev.2+00aa11b"
        );
        assert_eq!(compute_version("9.9.9", Some("1.2.3"), false), "1.2.3");
        assert_eq!(compute_version("9.9.9", Some("1.2.3"), true), "1.2.3-dirty");
        assert_eq!(compute_version(" 9.9.0 ", None, false), "9.9.0");
    }

    // --- temporary git repositories (real git, no mocks) ---

    fn tempdir(tag: &str) -> PathBuf {
        let n = SEQ.fetch_add(1, Ordering::SeqCst);
        let dir =
            std::env::temp_dir().join(format!("esuyo-semver-{tag}-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("tempdir");
        dir
    }

    fn git(dir: &Path, args: &[&str]) {
        let out = Command::new("git")
            .arg("-C")
            .arg(dir)
            .env("GIT_AUTHOR_NAME", "semver-test")
            .env("GIT_AUTHOR_EMAIL", "semver-test@example.invalid")
            .env("GIT_COMMITTER_NAME", "semver-test")
            .env("GIT_COMMITTER_EMAIL", "semver-test@example.invalid")
            .args(args)
            .output()
            .expect("spawn git");
        assert!(
            out.status.success(),
            "git {args:?} failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn commit(dir: &Path, file: &str, content: &str, msg: &str) {
        std::fs::write(dir.join(file), content).expect("write tracked file");
        git(dir, &["add", file]);
        git(dir, &["commit", "-q", "-m", msg]);
    }

    fn init_repo(tag: &str) -> PathBuf {
        let dir = tempdir(tag);
        git(&dir, &["init", "-q", "-b", "main"]);
        dir
    }

    #[test]
    fn repo_no_tag_falls_back() {
        let dir = init_repo("notag");
        commit(&dir, "f.txt", "one\n", "one");
        let c = compute_for_dir(&dir, "0.1.0");
        assert_eq!(c.version, "0.1.0");
        assert!(
            c.warning.is_some(),
            "no-tag fallback must warn: {c:?}",
            c = c.version
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn repo_exact_tag_and_commits_after() {
        let dir = init_repo("exact");
        commit(&dir, "f.txt", "one\n", "one");
        git(&dir, &["tag", "0.1.0"]);
        let c = compute_for_dir(&dir, "0.1.0");
        assert_eq!(c.version, "0.1.0");
        assert_eq!(c.warning, None);

        // A non-zero-patch tag on HEAD is reported exactly, and
        // commits after it carry -dev.<ahead> (never a plain release).
        commit(&dir, "f.txt", "two\n", "two");
        git(&dir, &["tag", "1.2.3"]);
        let c = compute_for_dir(&dir, "0.1.0");
        assert_eq!(c.version, "1.2.3");
        assert_eq!(c.warning, None);

        for i in 0..3 {
            commit(&dir, "f.txt", &format!("c{i}\n"), &format!("c{i}"));
        }
        let c = compute_for_dir(&dir, "0.1.0");
        assert!(
            c.version.starts_with("1.2.3-dev.3+"),
            "3 commits past 1.2.3 must give 1.2.3-dev.3+<sha>, got {}",
            c.version
        );
        assert_eq!(
            c.version.len(),
            "1.2.3-dev.3+".len() + 7,
            "short sha: {}",
            c.version
        );
        assert_eq!(c.warning, None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn repo_multiple_exact_tags_pick_highest() {
        let dir = init_repo("multi-exact");
        commit(&dir, "f.txt", "one\n", "one");
        git(&dir, &["tag", "1.9.9"]);
        git(&dir, &["tag", "1.10.0"]);
        git(&dir, &["tag", "v9.9.9"]);
        let c = compute_for_dir(&dir, "0.1.0");
        assert_eq!(c.version, "1.10.0", "highest plain tag on HEAD wins");
        assert_eq!(c.warning, None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn repo_dirty_tree() {
        let dir = init_repo("dirty");
        commit(&dir, "f.txt", "one\n", "one");
        git(&dir, &["tag", "1.2.3"]);
        // Dirty exactly on a tag: tag plus -dirty, no metadata.
        std::fs::write(dir.join("f.txt"), "dirty\n").expect("dirty write");
        let c = compute_for_dir(&dir, "0.2.0");
        assert_eq!(c.version, "1.2.3-dirty");
        git(&dir, &["checkout", "-q", "--", "f.txt"]);

        commit(&dir, "f.txt", "two\n", "two");
        std::fs::write(dir.join("f.txt"), "three\n").expect("dirty write");
        let c = compute_for_dir(&dir, "1.2.3");
        assert!(
            c.version.starts_with("1.2.3-dev.1.dirty+"),
            "dirty past-tag build must be 1.2.3-dev.1.dirty+<sha>, got {}",
            c.version
        );
        // An untracked file alone is NOT dirtiness.
        git(&dir, &["checkout", "-q", "--", "f.txt"]);
        std::fs::write(dir.join("untracked.txt"), "u\n").expect("untracked");
        let c = compute_for_dir(&dir, "1.2.3");
        assert!(
            c.version.starts_with("1.2.3-dev.1+") && !c.version.contains("dirty"),
            "untracked-only tree must stay clean, got {}",
            c.version
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn repo_unparsable_tag_is_skipped() {
        let dir = init_repo("badtag");
        commit(&dir, "f.txt", "one\n", "one");
        git(&dir, &["tag", "1.2.3"]);
        commit(&dir, "f.txt", "two\n", "two");
        git(&dir, &["tag", "release-foo"]);
        git(&dir, &["tag", "v9.9.9"]);
        let c = compute_for_dir(&dir, "0.1.0");
        assert!(
            c.version.starts_with("1.2.3-dev.1+"),
            "unparsable nearer tags must be skipped for the 1.2.3 baseline, got {}",
            c.version
        );
        assert_eq!(c.warning, None);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn repo_detached_head() {
        let dir = init_repo("detached");
        commit(&dir, "f.txt", "one\n", "one");
        git(&dir, &["tag", "1.0.0"]);
        commit(&dir, "f.txt", "two\n", "two");
        let sha = git_output(&dir, &["rev-parse", "HEAD"]).expect("head sha");
        git(&dir, &["checkout", "-q", "--detach", &sha]);
        let c = compute_for_dir(&dir, "0.1.0");
        assert!(
            c.version.starts_with("1.0.0-dev.1+"),
            "detached HEAD must still describe, got {}",
            c.version
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn repo_shallow_clone_falls_back() {
        let dir = init_repo("shallow-src");
        commit(&dir, "f.txt", "one\n", "one");
        git(&dir, &["tag", "1.0.0"]);
        commit(&dir, "f.txt", "two\n", "two");
        commit(&dir, "f.txt", "three\n", "three");
        let dest = tempdir("shallow-dest");
        let _ = std::fs::remove_dir_all(&dest);
        let out = Command::new("git")
            .args([
                "clone",
                "-q",
                "--depth",
                "1",
                "--no-tags",
                &format!("file://{}", dir.display()),
                &dest.display().to_string(),
            ])
            .output()
            .expect("spawn git clone");
        assert!(
            out.status.success(),
            "shallow clone failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let c = compute_for_dir(&dest, "0.1.0");
        assert_eq!(c.version, "0.1.0", "shallow clone must fall back");
        let w = c.warning.expect("shallow fallback must warn");
        assert!(w.contains("shallow"), "warning must say shallow: {w}");
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&dest);
    }

    #[test]
    fn repo_worktree_dot_git_file() {
        let dir = init_repo("wt-main");
        commit(&dir, "f.txt", "one\n", "one");
        git(&dir, &["tag", "2.0.0"]);
        commit(&dir, "f.txt", "two\n", "two");
        let wt = tempdir("wt-linked");
        let _ = std::fs::remove_dir_all(&wt);
        git(
            &dir,
            &[
                "worktree",
                "add",
                "-q",
                "--detach",
                wt.to_str().expect("utf8"),
                "HEAD",
            ],
        );
        assert!(
            wt.join(".git").is_file(),
            "linked worktree .git must be a file"
        );
        let c = compute_for_dir(&wt, "0.1.0");
        assert!(
            c.version.starts_with("2.0.0-dev.1+"),
            "worktree (.git file) must describe like the main checkout, got {}",
            c.version
        );
        let paths = rerun_paths(&wt);
        assert!(
            paths.iter().any(|p| p.ends_with("HEAD")),
            "rerun paths must include a HEAD file: {paths:?}"
        );
        assert!(
            paths.iter().all(|p| p.exists()),
            "rerun paths must exist (no perpetual reruns): {paths:?}"
        );
        git(
            &dir,
            &["worktree", "remove", "--force", wt.to_str().expect("utf8")],
        );
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&wt);
    }

    #[test]
    fn not_a_repo_falls_back() {
        let dir = tempdir("no-repo");
        let c = compute_for_dir(&dir, "0.1.0");
        assert_eq!(c.version, "0.1.0");
        assert!(c.warning.is_some());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
