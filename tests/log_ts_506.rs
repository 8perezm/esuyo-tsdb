//! #506: server/gateway log lines carry an RFC 3339 UTC timestamp
//! with milliseconds, and stdout stays untouched.

use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

/// Split a log line into (timestamp, rest); panics unless the
/// first 24 bytes are exactly `YYYY-MM-DDTHH:MM:SS.mmmZ` plus a
/// space, and the timestamp is within a minute of now.
fn split_timestamp(line: &str) -> &str {
    let b = line.as_bytes();
    assert!(b.len() > 25, "log line too short: {line:?}");
    for (i, &c) in b[..24].iter().enumerate() {
        let ok = match i {
            4 | 7 => c == b'-',
            10 => c == b'T',
            13 | 16 => c == b':',
            19 => c == b'.',
            23 => c == b'Z',
            _ => c.is_ascii_digit(),
        };
        assert!(ok, "byte {i} of timestamp in {line:?} is wrong");
    }
    assert_eq!(b[24], b' ', "space after timestamp in {line:?}");
    let ts = &line[..24];
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis() as i128;
    let lo = esuyo_tsdb::logging::format_rfc3339_utc_ms(now_ms - 60_000);
    let hi = esuyo_tsdb::logging::format_rfc3339_utc_ms(now_ms + 60_000);
    assert!(
        ts >= lo.as_str() && ts <= hi.as_str(),
        "timestamp {ts} not within a minute of now ({}..={})",
        lo,
        hi
    );
    &line[25..]
}

#[test]
fn server_log_line_has_timestamp_and_unchanged_rest() {
    let out = Command::new(env!("CARGO_BIN_EXE_esuyo-server"))
        .output()
        .expect("run esuyo-server");
    assert_eq!(
        out.status.code(),
        Some(2),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    let mut lines = stderr.lines();
    let first = lines.next().expect("first stderr line");
    assert_eq!(
        split_timestamp(first),
        "esuyo-server: --data-dir is required"
    );
    // The usage block after the first line is unchanged.
    assert!(
        lines
            .next()
            .unwrap_or("")
            .starts_with("Usage: esuyo-server"),
        "usage must follow unchanged:\n{stderr}"
    );
    assert!(String::from_utf8_lossy(&out.stdout).is_empty());
}

#[test]
fn gateway_log_line_has_timestamp_and_unchanged_rest() {
    let out = Command::new(env!("CARGO_BIN_EXE_esuyo-gateway"))
        .output()
        .expect("run esuyo-gateway");
    assert_eq!(
        out.status.code(),
        Some(2),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
    let mut lines = stderr.lines();
    let first = lines.next().expect("first stderr line");
    assert_eq!(
        split_timestamp(first),
        "esuyo-gateway: at least one --node <pg@repl> is required"
    );
    assert!(
        lines
            .next()
            .unwrap_or("")
            .starts_with("Usage: esuyo-gateway"),
        "usage must follow unchanged:\n{stderr}"
    );
    assert!(String::from_utf8_lossy(&out.stdout).is_empty());
}

#[test]
fn version_output_is_plain_stdout_without_timestamp() {
    for (bin, name) in [
        (env!("CARGO_BIN_EXE_esuyo-server"), "esuyo-server"),
        (env!("CARGO_BIN_EXE_esuyo-gateway"), "esuyo-gateway"),
    ] {
        let out = Command::new(bin)
            .arg("--version")
            .output()
            .expect("run --version");
        assert!(
            out.status.success(),
            "{name} --version stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&out.stdout),
            format!("{name} {}\n", esuyo_tsdb::VERSION),
            "{name} --version stdout must be the plain version line"
        );
        assert!(
            out.stderr.is_empty(),
            "{name} --version must not log to stderr"
        );
    }
}
