//! Durable tests for the 1B-bench generator core (examples/bench_1b.rs).
//! The example's generator functions are included directly (its `main` is
//! cfg(not(test)) so including it here is safe).

// The included example defines subcommand fns (`read`, `stream`, ...)
// that this test binary never calls; they stay live in the example.
#![allow(dead_code)]

include!("../examples/bench_1b.rs");

#[test]
fn hash_chain_deterministic_and_in_range() {
    let a = hash_chain(12345, &[0, 1, 2, 3]);
    let b = hash_chain(12345, &[0, 1, 2, 3]);
    assert_eq!(a, b);
    assert!(a.iter().all(|&x| (0..P).contains(&x)));
    // Different row / different step must (overwhelmingly) differ.
    assert_ne!(a, hash_chain(12346, &[0, 1, 2, 3]));
    assert_ne!(a[0], hash_chain(12345, &[10, 1, 2, 3])[0]);
}

#[test]
fn sym_rank_monotone_and_skewed() {
    // Threshold table sanity: rank 0 at k=0, last rank at top, non-decreasing.
    let mut prev = 0usize;
    for k in (0..1_000_000i64).step_by(997) {
        let r = sym_rank(k);
        assert!(r >= prev, "rank must be non-decreasing in k");
        assert!(r < NSYM);
        prev = r;
    }
    assert_eq!(sym_rank(0), 0);
    assert_eq!(sym_rank(999_999), NSYM - 1);
    // Skew: count of the first 1e6 hash space mapping to rank 0 ~ 4.3%.
    let top = ZIPF_THR[1];
    assert!(
        (40_000..48_000).contains(&top),
        "top-symbol share ~4.3%, thr={top}"
    );
}

#[test]
fn wrap_state_bounds_and_fmt_ts_roundtrip() {
    for s in -5000..5000 {
        let w = wrap_state(s);
        assert!((-1000..=1000).contains(&w));
    }
    // 2026-01-01T00:00:00Z exactly.
    assert_eq!(
        fmt_ts(1_767_225_600_000_000_000),
        "2026-01-01 00:00:00.000000000"
    );
    assert_eq!(
        fmt_ts(1_767_225_600_000_000_001),
        "2026-01-01 00:00:00.000000001"
    );
    // Day-21 (stream partition start in bench_1b::stream uses day_start_ns(21)).
    assert!(
        fmt_ts(day_start_ns(21)).starts_with("2026-01-22"),
        "{}",
        fmt_ts(day_start_ns(21))
    );
}

#[test]
fn bench_args_validation_rejects_help_and_unknown() {
    let v = |a: &[&str]| validate_bench_args(&a.iter().map(|s| s.to_string()).collect::<Vec<_>>());
    // The harness bug: `gen --help` used `--help` as the root path.
    assert!(v(&["gen", "--help"]).is_err());
    assert!(v(&["gen", "-h"]).is_err());
    assert!(v(&["--help"]).is_err());
    assert!(v(&["read", "--clustered"]).is_err());
    assert!(v(&["bogus", "root"]).is_err());
    assert!(v(&["gen", "root", "--bogus"]).is_err());
    assert!(v(&["gen"]).is_err());
    assert!(v(&["gen", "root", "--days"]).is_err());
    assert!(v(&[]).is_err());
    // Valid shapes still pass, including legacy bare read query and
    // a --sql value consumed verbatim.
    assert!(v(&["gen", "root", "--clustered", "--days", "3"]).is_ok());
    assert!(v(&["read", "root", "--threads", "4", "--query", "Q1"]).is_ok());
    assert!(v(&["read", "root", "Q3cold"]).is_ok());
    assert!(v(&[
        "read",
        "root",
        "--sql",
        "SELECT px FROM trades WHERE px > 0"
    ])
    .is_ok());
    assert!(v(&["probe", "--days", "2"]).is_ok());
    assert!(v(&["stream", "root", "--batch", "10", "--fsync"]).is_ok());
}

#[test]
fn small_gen_then_query_checksums() {
    let dir = std::env::temp_dir().join(format!("bench1b_test_{}", std::process::id()));
    let args: Vec<String> = vec![
        "gen".into(),
        dir.to_string_lossy().into_owned(),
        "--days".into(),
        "1".into(),
        "--rows-per-day".into(),
        "50000".into(),
        "--quotes-per-day".into(),
        "5000".into(),
        "--chunk".into(),
        "25000".into(),
    ];
    gen(&args);
    let engine = Engine::open(&dir).unwrap();
    let rows = |sql: &str| match engine.execute(sql).unwrap() {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    };
    let q1 = rows("SELECT count(*) FROM trades");
    assert_eq!(q1, vec![vec![Some("50000".to_string())]]);
    let q2 = rows("SELECT count(*) FROM quotes");
    assert_eq!(q2, vec![vec![Some("5000".to_string())]]);
    // Every symbol with expected mass appears; hot symbol far more frequent than cold.
    let hot = rows("SELECT count(*) FROM trades WHERE sym = 'S0000'")[0][0]
        .as_ref()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let cold = rows("SELECT count(*) FROM trades WHERE sym = 'S4999'")[0][0]
        .as_ref()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(hot > 1000, "hot={hot}");
    assert!(cold < hot / 20, "cold={cold} hot={hot}");
    // Exact-ts point lookup round-trip via fmt_ts on a real row.
    let one = rows("SELECT ts FROM trades ORDER BY ts LIMIT 1");
    let ts_text = one[0][0].clone().unwrap();
    // to_text_rows renders microseconds; the stored ns value via read path is
    // checked with the Q12 probe mechanism in bench_1b (mismatches==0 there).
    assert!(ts_text.starts_with("2026-01-01"), "{ts_text}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn small_clustered_gen_seals_partitions() {
    let dir = std::env::temp_dir().join(format!("bench1b_clustered_test_{}", std::process::id()));
    let args: Vec<String> = vec![
        "gen".into(),
        dir.to_string_lossy().into_owned(),
        "--days".into(),
        "2".into(),
        "--rows-per-day".into(),
        "20000".into(),
        "--quotes-per-day".into(),
        "2000".into(),
        "--chunk".into(),
        "10000".into(),
        "--clustered".into(),
    ];
    gen(&args);
    // Partitions sealed clustered: CURRENT marker + gen dir with
    // .parted index for trades and quotes.
    let part_root = dir.join("2026.01.01").join("trades");
    let current = std::fs::read_to_string(part_root.join("CURRENT")).expect("CURRENT");
    let gen_dir = part_root.join(current.trim());
    assert!(
        gen_dir.join("sym.parted").exists(),
        "trades .parted missing"
    );
    // Phase 7c: clustered gen must not persist the redundant grouped
    // index into the sealed generation (`.parted` is the index).
    assert!(
        !gen_dir.join("sym.gidx").exists(),
        "clustered gen persisted a redundant sym.gidx"
    );
    let qpart_root = dir.join("2026.01.02").join("quotes");
    let qcurrent = std::fs::read_to_string(qpart_root.join("CURRENT")).expect("quotes CURRENT");
    assert!(qpart_root.join(qcurrent.trim()).join("sym.parted").exists());
    assert!(
        !qpart_root.join(qcurrent.trim()).join("sym.gidx").exists(),
        "clustered gen persisted a redundant quotes sym.gidx"
    );
    // Cluster config persisted.
    assert_eq!(
        std::fs::read_to_string(dir.join("trades.cluster"))
            .unwrap()
            .trim(),
        "sym"
    );

    let engine = Engine::open(&dir).unwrap();
    let rows = |sql: &str| match engine.execute(sql).unwrap() {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    };
    assert_eq!(
        rows("SELECT count(*) FROM trades"),
        vec![vec![Some("40000".to_string())]]
    );
    assert_eq!(
        rows("SELECT count(*) FROM quotes"),
        vec![vec![Some("4000".to_string())]]
    );
    // Clustered probe matches a direct scan count.
    let probe = rows("SELECT count(*) FROM trades WHERE sym = 'S0042'")[0][0]
        .as_ref()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let grouped = rows("SELECT sym, count(*) FROM trades GROUP BY sym ORDER BY sym")
        .into_iter()
        .find(|r| r[0].as_deref() == Some("S0042"))
        .expect("S0042 group");
    assert_eq!(probe, grouped[1].as_ref().unwrap().parse::<u64>().unwrap());
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}
