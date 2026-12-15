//! Re-runnable hostile-input fuzz driver.
//!
//! Run on the Linux benchmark box with:
//!   HOSTILE_ITERS=20000 HOSTILE_SEED=1 cargo test --test hostile_fuzz -- --nocapture
//!
//! Every input goes through `catch_unwind` and a wall-clock bound; a panic,
//! abort or hang is a bug. This driver deliberately targets *pure* parsing
//! entry points (so it can run very fast with no sockets) plus the SQL
//! engine. Wire/gateway/replication fuzzing lives in `scripts/fuzz_wire.py`.
//!
//! A deterministic xorshift PRNG makes every failure reproducible: the
//! seed, iteration index and offending bytes are printed on failure so the
//! case can be reduced into a permanent regression test.

#![cfg(feature = "server")]

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::time::{Duration, Instant};

use esuyo_tsdb::gateway::proto;
use esuyo_tsdb::repl::log::decode_frame_bytes;
use esuyo_tsdb::repl::record::decode_payload;
use esuyo_tsdb::{parse_schema_file_text, parse_schema_text, Decimal, Engine, Uuid};

// ---------------------------------------------------------------------------
// Deterministic PRNG (xorshift64*). No external dependency.
// ---------------------------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % (n.max(1) as u64)) as usize
    }
    fn range(&mut self, lo: usize, hi: usize) -> usize {
        lo + self.below(hi - lo + 1)
    }
    fn slice<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.below(xs.len())]
    }
    /// Random bytes of a chosen length from a small, hostile alphabet.
    fn bytes(&mut self, len: usize) -> Vec<u8> {
        const ALPHA: &[u8] = b"\x00\x01\xff\xfe0123456789-+.,\"'\\=,;\n\r\t ()[]{}NAanxZ:_|/";
        (0..len).map(|_| ALPHA[self.below(ALPHA.len())]).collect()
    }
    fn text(&mut self, len: usize) -> String {
        const ALPHA: &[u8] = b"abcXYZ0123456789 ,;()[]'\"\\nrt-+*/=._:\n\t";
        String::from_utf8_lossy(
            &(0..len)
                .map(|_| ALPHA[self.below(ALPHA.len())])
                .collect::<Vec<_>>(),
        )
        .into_owned()
    }
}

fn iters() -> usize {
    std::env::var("HOSTILE_ITERS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(4000)
}

fn seed() -> u64 {
    std::env::var("HOSTILE_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0x9E37_79B9_7F4A_7C15)
}

/// Run a parser call under a panic + time guard.
fn guard<F: FnOnce()>(label: &str, idx: usize, data: &[u8], f: F) {
    if std::env::var("HOSTILE_TRACE").is_ok() {
        eprintln!("[trace] {label} #{idx} len={}", data.len());
    }
    let start = Instant::now();
    let res = catch_unwind(AssertUnwindSafe(f));
    let elapsed = start.elapsed();
    assert!(
        res.is_ok(),
        "PANIC in {label} at iteration {idx} for bytes {:?}",
        &data[..data.len().min(128)]
    );
    assert!(
        elapsed < Duration::from_secs(5),
        "HANG in {label} at iteration {idx} ({elapsed:?}) for bytes {:?}",
        &data[..data.len().min(128)]
    );
}

// ---------------------------------------------------------------------------
// Pure parser fuzzing
// ---------------------------------------------------------------------------

#[test]
fn pure_parsers_never_panic_on_random_bytes() {
    let mut rng = Rng::new(seed());
    let n = iters();
    // Length distribution: mostly tiny/truncated, occasionally oversized.
    for i in 0..n {
        let len = match rng.below(5) {
            0 => rng.range(0, 4),
            1 => rng.range(5, 16),
            2 => rng.range(17, 64),
            3 => rng.range(65, 512),
            _ => rng.range(513, 4096),
        };
        let data = rng.bytes(len);

        guard("proto::parse_query", i, &data, || {
            let _ = proto::parse_query(&data);
        });
        guard("proto::parse_parse", i, &data, || {
            let _ = proto::parse_parse(&data);
        });
        guard("proto::parse_bind", i, &data, || {
            let _ = proto::parse_bind(&data);
        });
        guard("proto::parse_describe", i, &data, || {
            let _ = proto::parse_describe(&data);
        });
        guard("proto::parse_execute", i, &data, || {
            let _ = proto::parse_execute(&data);
        });
        guard("proto::parse_close", i, &data, || {
            let _ = proto::parse_close(&data);
        });
        guard("proto::parse_parameter_status", i, &data, || {
            let _ = proto::parse_parameter_status(&data);
        });
        guard("proto::parse_error_sqlstate", i, &data, || {
            let _ = proto::parse_error_sqlstate(&data);
        });
        guard("proto::parse_client_first", i, &data, || {
            let _ = proto::parse_client_first(&data);
        });
        guard("proto::base64_decode", i, &data, || {
            let _ = proto::base64_decode(std::str::from_utf8(&data).unwrap_or(""));
        });
        guard("Decimal::from_pg_binary", i, &data, || {
            let _ = Decimal::from_pg_binary(&data);
        });
        guard("Decimal::from_var_blob", i, &data, || {
            let _ = Decimal::from_var_blob(&data);
        });
        guard("Uuid::from_binary", i, &data, || {
            let _ = Uuid::from_binary(&data);
        });
    }
}

#[test]
fn binary_parser_mutations_never_panic() {
    let mut rng = Rng::new(seed() ^ 0xABCD);
    let n = iters() / 2;
    // Start from *valid* binary encodings and mutate, so the parser reaches
    // deeper code paths than fully random bytes allow.
    let valid_numeric = Decimal::from_i64(123456789).to_pg_binary();
    let valid_var = Decimal::from_i128(i128::MAX).to_var_blob();
    let valid_uuid = [0x42u8; 16];
    for i in 0..n {
        let base = match rng.below(3) {
            0 => &valid_numeric,
            1 => &valid_var,
            _ => &valid_uuid[..],
        };
        let mut data = base.to_vec();
        // Random truncate, extend or byte-flip.
        match rng.below(3) {
            0 => {
                let cut = rng.below(data.len() + 1);
                data.truncate(cut);
            }
            1 => {
                let extra = rng.range(1, 16);
                data.extend(rng.bytes(extra));
            }
            _ => {
                let at = rng.below(data.len());
                data[at] = rng.below(256) as u8;
            }
        }
        guard("Decimal::from_pg_binary(mut)", i, &data, || {
            let _ = Decimal::from_pg_binary(&data);
        });
        guard("Decimal::from_var_blob(mut)", i, &data, || {
            let _ = Decimal::from_var_blob(&data);
        });
        guard("Uuid::from_binary(mut)", i, &data, || {
            let _ = Uuid::from_binary(&data);
        });
    }
}

#[test]
fn decimal_extreme_exponent_does_not_panic() {
    // The exponent accumulator is a checked i64; combining it with a
    // fractional-digit count must not overflow even for i64::MAX exponents.
    let cases = [
        "1.0e-9223372036854775807",
        "1.0e9223372036854775807",
        "0.1e-9223372036854775807",
        "1.00e-9223372036854775807",
        "1.0e-9999999999999999999",
        "1.0e9999999999999999999",
    ];
    for (i, s) in cases.iter().enumerate() {
        guard("Decimal::parse(extreme)", i, s.as_bytes(), || {
            let _ = Decimal::parse(s);
        });
    }
}

#[test]
fn decimal_text_fuzz_never_panics() {
    let mut rng = Rng::new(seed() ^ 0xC0FFEE);
    let n = iters();
    let exps = [
        "0",
        "1",
        "37",
        "308",
        "309",
        "10000",
        "2147483647",
        "2147483648",
        "9223372036854775806",
        "9223372036854775807",
        "9223372036854775808",
        "99999999999999999999",
    ];
    let signs = ["", "+", "-"];
    for i in 0..n {
        let mut s = String::new();
        s.push_str(rng.slice(&signs));
        let int_len = rng.range(0, 8);
        for _ in 0..int_len {
            s.push((b'0' + rng.below(10) as u8) as char);
        }
        if rng.below(2) == 0 {
            s.push('.');
            let frac_len = rng.range(0, 8);
            for _ in 0..frac_len {
                s.push((b'0' + rng.below(10) as u8) as char);
            }
        }
        if rng.below(3) == 0 {
            s.push_str(rng.slice(&["e", "E"]));
            s.push_str(rng.slice(&signs));
            s.push_str(rng.slice(&exps));
        }
        if int_len == 0 && !s.contains('.') {
            s.push('1');
        }
        guard("Decimal::parse(fuzz)", i, s.as_bytes(), || {
            let _ = Decimal::parse(&s);
        });
        guard("Uuid::parse(fuzz)", i, s.as_bytes(), || {
            let _ = Uuid::parse(&s);
        });
    }
}

#[test]
fn repl_decode_never_panics_on_random_bytes() {
    let mut rng = Rng::new(seed() ^ 0xDEAD);
    let n = iters();
    for i in 0..n {
        let len = match rng.below(4) {
            0 => rng.range(0, 16),
            1 => rng.range(17, 128),
            2 => rng.range(129, 1024),
            _ => rng.range(1025, 8192),
        };
        let data = rng.bytes(len);
        let kind = rng.below(256) as u8;
        guard("decode_payload", i, &data, || {
            let _ = decode_payload(kind, &data);
        });
        guard("decode_frame_bytes", i, &data, || {
            let _ = decode_frame_bytes(&data);
        });
    }
}

#[test]
fn schema_parser_never_panic_on_random_text() {
    let mut rng = Rng::new(seed() ^ 0x1234);
    let n = iters() / 2;
    for i in 0..n {
        let len = rng.range(0, 512);
        let text = rng.text(len);
        guard("parse_schema_text", i, text.as_bytes(), || {
            let _ = parse_schema_text(&text);
        });
        guard("parse_schema_file_text", i, text.as_bytes(), || {
            let _ = parse_schema_file_text(&text);
        });
    }
}

// ---------------------------------------------------------------------------
// SQL engine fuzzing
// ---------------------------------------------------------------------------

fn engine() -> Engine {
    let e = Engine::in_memory();
    e.execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, s SMALLINT, i INTEGER, r REAL, d NUMERIC(12,3), u UUID, note TEXT) CLUSTER BY (sym)")
        .expect("create t");
    e.execute("INSERT INTO t VALUES ('2026-12-10 10:00:00', 'AAPL', 1.5, 10, 1, 2, 3.5, 4.25, '11111111-1111-1111-1111-111111111111', 'hi')")
        .expect("insert t");
    e
}

#[test]
fn sql_never_panics_on_random_text() {
    let mut rng = Rng::new(seed() ^ 0x5678);
    let e = engine();
    let n = iters() / 2;
    for i in 0..n {
        let len = rng.range(0, 400);
        let body = rng.text(len);
        // Wrap in a plausible statement prefix so the parser walks deeper.
        let sql = match rng.below(4) {
            0 => format!("SELECT {}", body),
            1 => format!("SELECT * FROM t WHERE {}", body),
            2 => format!("INSERT INTO t VALUES ({})", body),
            _ => body,
        };
        guard("Engine::execute(random)", i, sql.as_bytes(), || {
            let _ = e.execute(&sql);
        });
    }
}

#[test]
fn extreme_numeric_sql_never_panics() {
    let e = engine();
    let nums = [
        "0",
        "1",
        "-1",
        "2147483647",
        "2147483648",
        "4294967295",
        "9223372036854775807",
        "9223372036854775808",
        "-9223372036854775808",
        "170141183460469231731687303715884105727",
        "1.0e-9223372036854775807",
        "1.0e9223372036854775807",
        "0.000000000000000000000000000001",
        "999999999999999999999999999999999999",
    ];
    let templates: &[&dyn Fn(&str) -> String] = &[
        &|n| format!("SELECT {n}"),
        &|n| format!("SELECT {n} + {n}"),
        &|n| format!("SELECT {n} * {n}"),
        &|n| format!("SELECT CAST({n} AS NUMERIC(38, 10))"),
        &|n| format!("SELECT ROUND({n}, {n})"),
        &|n| format!("SELECT * FROM t LIMIT {n} OFFSET {n}"),
        &|n| format!("SELECT ts FROM t WHERE qty > {n}"),
        &|n| format!("SELECT * FROM generate_series(1, {n})"),
        &|n| format!("SELECT INTERVAL '{n}m'"),
        &|n| format!("SELECT * FROM t SAMPLE BY 1h FILL(0) LIMIT {n}"),
        &|n| format!("SELECT COUNT(*) FROM t WHERE d > {n}"),
        &|n| format!("SELECT ABS({n}), -{n}"),
        // INSERT goes through FastCursor::numeric_literal_is_valid, a
        // separate numeric lexer with its own exponent arithmetic.
        &|n| format!("INSERT INTO t (d) VALUES ({n})"),
    ];
    for (i, n) in nums.iter().enumerate() {
        for (j, tpl) in templates.iter().enumerate() {
            let sql = tpl(n);
            guard(
                "Engine::execute(extreme)",
                i * 100 + j,
                sql.as_bytes(),
                || {
                    let _ = e.execute(&sql);
                },
            );
        }
    }
}

#[test]
fn deeply_nested_sql_is_bounded() {
    let e = engine();
    // Each of these was once a stack-overflow / unbounded-allocation risk.
    let cases: Vec<String> = vec![
        format!(
            "SELECT {}",
            "(".repeat(200_000) + "1" + &")".repeat(200_000)
        ),
        format!("SELECT {}", "1+".repeat(100_000) + "1"),
        format!("SELECT COALESCE({}", "1,".repeat(100_000) + "1)"),
        format!("SELECT * FROM t WHERE {}", "NOT ".repeat(100_000) + "true"),
        format!("SELECT {}", "'x'||".repeat(50_000) + "'x'"),
    ];
    for (i, sql) in cases.iter().enumerate() {
        guard("Engine::execute(deep)", i, sql.as_bytes(), || {
            let _ = e.execute(sql);
        });
    }
}
