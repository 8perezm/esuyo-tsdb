//! Semantic version (`X.Y.Z`, issue #196) surface tests.
//!
//! `build.rs` computes `ESUYO_VERSION` from git tags; its pure
//! parsing/formatting logic and its behaviour on temporary git
//! repositories (no tag, tag + commits, dirty tree, shallow clone,
//! detached HEAD, unparsable tag, linked worktree) are unit-tested
//! in `build.rs` itself (`rustc --test build.rs`, run by the
//! semver-196 harness). This file pins the user-visible surface:
//! the library constant shape, both binaries' `--version` output,
//! and the admin `status` version field. The PostgreSQL-compatible
//! `server_version` / `server_version_num` parameters are untouched
//! (covered by the pg protocol tests).

#![cfg(feature = "server")]

use std::process::Command;

/// Split a version string into (core, pre-release, build metadata)
/// and validate the characters semver allows in each part. Returns
/// None for anything that is not a well-formed `X.Y.Z[-pre][+meta]`.
fn parse_version(v: &str) -> Option<([u64; 3], Option<&str>, Option<&str>)> {
    let (core_pre, meta) = match v.split_once('+') {
        Some((a, b)) => (a, Some(b)),
        None => (v, None),
    };
    let (core, pre) = match core_pre.split_once('-') {
        Some((a, b)) => (a, Some(b)),
        None => (core_pre, None),
    };
    let mut nums = [0u64; 3];
    let mut it = core.split('.');
    for slot in &mut nums {
        let part = it.next()?;
        if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        *slot = part.parse().ok()?;
    }
    if it.next().is_some() {
        return None;
    }
    let valid_idents = |s: &str| {
        !s.is_empty()
            && s.split('.').all(|id| {
                !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
            })
    };
    if let Some(p) = pre {
        if !valid_idents(p) {
            return None;
        }
    }
    if let Some(m) = meta {
        if !valid_idents(m) {
            return None;
        }
    }
    Some((nums, pre, meta))
}

#[test]
fn version_constant_shape() {
    let v = esuyo_tsdb::VERSION;
    let (core, pre, meta) =
        parse_version(v).unwrap_or_else(|| panic!("VERSION {v:?} must be X.Y.Z[-pre][+meta]"));
    // Positive controls: a known-good string parses with the same helper.
    assert_eq!(
        parse_version("1.2.3-dev.4+abc1234"),
        Some(([1, 2, 3], Some("dev.4"), Some("abc1234")))
    );
    assert_eq!(
        parse_version("1.2.3-dev.4.dirty+abc1234"),
        Some(([1, 2, 3], Some("dev.4.dirty"), Some("abc1234")))
    );
    // Negative controls: malformed strings must NOT parse.
    for bad in ["v0.1.0", "0.1", "0.1.0.1", "0.1.x", "0.1.0+", "0.1.0-", ""] {
        assert_eq!(parse_version(bad), None, "{bad:?} must not parse");
    }
    // The only pre-release markers are `-dirty` (exactly on a tag)
    // and `-dev.<ahead>[.dirty]` past a tag; build metadata is a bare
    // short sha and appears only past a tag, alongside `-dev.…`.
    if let Some(p) = pre {
        assert!(
            p == "dirty" || p.starts_with("dev."),
            "unexpected pre-release marker in {v:?}"
        );
    }
    if let Some(m) = meta {
        assert!(
            (4..=40).contains(&m.len()) && m.bytes().all(|b| b.is_ascii_hexdigit()),
            "build metadata must be a git short sha, got {m:?} in {v:?}"
        );
        assert!(
            pre.is_some_and(|p| p.starts_with("dev.")),
            "past-tag metadata implies a -dev pre-release: {v:?}"
        );
    }
    let _ = core;
}

#[test]
fn server_and_gateway_version_flags() {
    for (bin, name) in [
        (env!("CARGO_BIN_EXE_esuyo-server"), "esuyo-server"),
        (env!("CARGO_BIN_EXE_esuyo-gateway"), "esuyo-gateway"),
    ] {
        let out = Command::new(bin)
            .arg("--version")
            .output()
            .expect("run --version");
        assert!(out.status.success(), "{name} --version must exit 0");
        let stdout = String::from_utf8_lossy(&out.stdout);
        assert_eq!(
            stdout.trim(),
            format!("{name} {}", esuyo_tsdb::VERSION),
            "{name} --version output"
        );
        assert!(
            out.stderr.is_empty(),
            "{name} --version must not log: {stdout:?}"
        );
    }
}

#[test]
fn admin_status_carries_version() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state =
        esuyo_tsdb::ReplState::new(dir.path().to_path_buf(), esuyo_tsdb::ReplConfig::default())
            .expect("repl state");
    let rows = state.status_rows();
    assert_eq!(rows.first().map(|(k, _)| k.as_str()), Some("version"));
    assert!(
        rows.iter()
            .any(|(k, v)| k == "version" && v == esuyo_tsdb::VERSION),
        "admin status must carry version={}: {rows:?}",
        esuyo_tsdb::VERSION
    );
    let text = state.status_text();
    assert!(
        text.contains(&format!("version={}", esuyo_tsdb::VERSION)),
        "status_text must contain the version line: {text}"
    );
}
