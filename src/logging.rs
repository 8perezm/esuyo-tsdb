//! The one server log path (#506).
//!
//! Every production `eprintln!` in the server and gateway binaries
//! and in the library code they run goes through [`emit`] (via the
//! crate-root `log_line!` macro), which prefixes the line with an
//! RFC 3339 UTC timestamp with milliseconds:
//! `2026-12-27T22:19:46.123Z <original line>`.
//!
//! Only the prefix is added: the rest of the line is byte-identical
//! to what the old `eprintln!` produced, so existing substring
//! matchers in tests and harnesses keep working. Stdout is never
//! touched: `--version`, admin replies and verify-data reports are
//! tool output, not log lines, and stay plain.
//!
//! Cost: the timestamp is formatted only when a line is actually
//! emitted, inside [`emit`]. Nothing here runs on a statement hot
//! path; the formatting call sites were already paying for an
//! `eprintln!` (a locked, formatting write to stderr). No new
//! dependency: the civil-date conversion is the standard
//! days-from-civil inverse (Howard Hinnant's algorithm) over
//! `std::time::SystemTime`.

use std::fmt;
use std::io::Write;
use std::time::{SystemTime, UNIX_EPOCH};

/// Format `epoch_ms` (milliseconds since the Unix epoch, UTC) as
/// RFC 3339 with milliseconds: `1970-01-01T00:00:00.000Z` for 0.
/// Years outside 0000..=9999 expand as needed rather than wrapping.
pub fn format_rfc3339_utc_ms(epoch_ms: i128) -> String {
    let days = epoch_ms.div_euclid(86_400_000);
    let tod_ms = epoch_ms.rem_euclid(86_400_000);
    let (hour, tod_ms) = (tod_ms / 3_600_000, tod_ms % 3_600_000);
    let (min, tod_ms) = (tod_ms / 60_000, tod_ms % 60_000);
    let (sec, ms) = (tod_ms / 1_000, tod_ms % 1_000);
    let (year, month, day) = civil_from_days(days as i64);
    if (0..=9999).contains(&year) {
        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}.{ms:03}Z")
    } else {
        format!("{year}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}.{ms:03}Z")
    }
}

/// Days since 1970-01-01 -> (year, month, day). Hinnant's
/// `civil_from_days`; `div_euclid` keeps negative days correct.
fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32; // [1, 31]
    let month = (if mp < 10 { mp + 3 } else { mp - 9 }) as u32; // [1, 12]
    (if month <= 2 { y + 1 } else { y }, month, day)
}

/// Current UTC time as RFC 3339 with milliseconds.
pub fn now_rfc3339_utc_ms() -> String {
    let epoch_ms = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_millis() as i128,
        // Pre-epoch clock: ceil the magnitude so the result is the
        // floor of the true (negative) millisecond value.
        Err(e) => -(e.duration().as_nanos().div_ceil(1_000_000) as i128),
    };
    format_rfc3339_utc_ms(epoch_ms)
}

/// One complete log line: timestamp, one space, then the message
/// exactly as formatted by the caller.
pub fn format_log_line(timestamp: &str, args: fmt::Arguments<'_>) -> String {
    format!("{timestamp} {args}")
}

/// Write one timestamped line to stderr. The single logging path
/// for server/gateway log lines; see the module docs. Write
/// errors are ignored (logging must never panic or change exit
/// behaviour, matching `eprintln!`'s best-effort contract here).
pub fn emit(args: fmt::Arguments<'_>) {
    let line = format_log_line(&now_rfc3339_utc_ms(), args);
    let mut stderr = std::io::stderr().lock();
    let _ = writeln!(stderr, "{line}");
}

/// Emit one timestamped log line to stderr:
///
/// ```text
/// 2026-12-27T22:19:46.123Z <message>
/// ```
///
/// Drop-in replacement for production `eprintln!`: same formatting
/// arguments, same destination, one timestamp prefix added.
#[macro_export]
macro_rules! log_line {
    ($($arg:tt)*) => {
        $crate::logging::emit(format_args!($($arg)*))
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc3339_utc_ms_known_epochs() {
        // N=7 (>=1 epoch, leap day, pre-epoch, far future).
        let cases: [(i128, &str); 7] = [
            (0, "1970-01-01T00:00:00.000Z"),
            (1, "1970-01-01T00:00:00.001Z"),
            (-1, "1969-12-31T23:59:59.999Z"),
            (951_782_400_000, "2000-02-29T00:00:00.000Z"), // leap day
            (1_704_067_200_123, "2024-01-01T00:00:00.123Z"),
            (1_767_225_600_000, "2026-01-01T00:00:00.000Z"),
            (253_402_300_799_999, "9999-12-31T23:59:59.999Z"),
        ];
        for (epoch_ms, expected) in cases {
            assert_eq!(
                format_rfc3339_utc_ms(epoch_ms),
                expected,
                "epoch_ms={epoch_ms}"
            );
        }
    }

    #[test]
    fn rfc3339_utc_ms_day_rollovers() {
        // N=4 boundary cases: end/start of day and a non-leap Feb end.
        assert_eq!(
            format_rfc3339_utc_ms(86_399_999),
            "1970-01-01T23:59:59.999Z"
        );
        assert_eq!(
            format_rfc3339_utc_ms(86_400_000),
            "1970-01-02T00:00:00.000Z"
        );
        assert_eq!(
            format_rfc3339_utc_ms(-86_400_001),
            "1969-12-30T23:59:59.999Z"
        );
        // 2023-03-01T00:00:00Z (2023 is not a leap year).
        assert_eq!(
            format_rfc3339_utc_ms(1_677_628_800_000),
            "2023-03-01T00:00:00.000Z"
        );
    }

    #[test]
    fn now_is_24_char_rfc3339_utc() {
        let ts = now_rfc3339_utc_ms();
        assert_eq!(ts.len(), 24, "timestamp {ts:?} must be 24 chars");
        let b = ts.as_bytes();
        // Shape: YYYY-MM-DDTHH:MM:SS.mmmZ with digits elsewhere.
        for (i, &c) in b.iter().enumerate() {
            let ok = match i {
                4 | 7 => c == b'-',
                10 => c == b'T',
                13 | 16 => c == b':',
                19 => c == b'.',
                23 => c == b'Z',
                _ => c.is_ascii_digit(),
            };
            assert!(ok, "byte {i} of {ts:?} is wrong");
        }
    }

    #[test]
    fn log_line_preserves_message_after_prefix() {
        // The contract existing matchers rely on: the original
        // message survives verbatim after `<timestamp> `.
        let line = format_log_line(
            "2026-12-27T22:19:46.123Z",
            format_args!("runtime stalled: no apply progress for {secs}s", secs = 30),
        );
        assert_eq!(
            line,
            "2026-12-27T22:19:46.123Z runtime stalled: no apply progress for 30s"
        );
        assert!(line.contains("runtime stalled: no apply progress for 30s"));
    }
}
