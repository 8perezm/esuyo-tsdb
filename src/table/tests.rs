use super::*;

/// Generation-switch regression: a publish that flips `CURRENT`
/// to a successor generation and deletes the superseded
/// generation between writer-open resolution and the column-file
/// opens must reopen on the live generation — never ENOENT, and
/// never rows written into the deleted generation. Deterministic
/// via the open-writer pause hook (the table-level counterpart
/// of a compression/ALTER publish racing a replicated append).
#[test]
fn open_writer_reopens_when_generation_switches_mid_open() {
    // #120+#264: a generation switch attempted while a writer
    // open is parked (append holds the per-partition writer
    // guard) must BLOCK until the append completes; the
    // publisher then copies the post-append body, flips and
    // deletes the superseded generation, and the next append
    // reopens on the live generation via the guard epoch.
    // Pre-fix the flip+delete landed mid-open and the append
    // either ENOENTed or wrote into the deleted generation.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("px", ColumnType::Float).expect("px"),
    ];
    let db = crate::Database::open(&root).expect("db");
    let mut table = db.create_table("eno120t", schema).expect("table");
    let date = Date::new(2026, 1, 5).expect("date");
    let batch = |vals: &[i64]| {
        crate::types::Batch::new(vec![
            ColumnData::Timestamp(vals.to_vec()),
            ColumnData::Float(vals.iter().map(|v| *v as f64).collect()),
        ])
    };
    table.append(date, batch(&[1, 2])).expect("append1");
    table.flush_buffers().expect("flush1");
    let part_root = root.join("2026.01.05").join("eno120t");
    let gen1 = part_root.join("gen-000001");
    fs::create_dir_all(&gen1).expect("gen1");
    for col in ["ts", "px"] {
        fs::rename(part_root.join(col), gen1.join(col)).expect("move col");
    }
    crate::partition::flip_current(&part_root, "gen-000001").expect("flip1");
    struct ReleaseOpenOnDrop;
    impl Drop for ReleaseOpenOnDrop {
        fn drop(&mut self) {
            release_open_writer_pause();
        }
    }
    let mut expected_rows: usize = 2;
    for (from_gen, to_gen) in [("gen-000001", "gen-000002"), ("gen-000002", "gen-000003")] {
        table.drop_writer_for_date(date).expect("drop writer");
        arm_open_writer_pause_for("eno120t");
        let _release = ReleaseOpenOnDrop;
        let mut t2 = table.clone();
        let (tx_append, rx_append) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx_append.send(t2.append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![3]),
                    ColumnData::Float(vec![3.0]),
                ]),
            ));
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !open_writer_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "open-writer pause never reached"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        // Publisher: takes the writer guard (blocks while the
        // append is parked), only then copies the live body,
        // flips and deletes the superseded generation.
        let (tx_pub, rx_pub) = std::sync::mpsc::channel();
        let pub_root = part_root.clone();
        let (from_s, to_s) = (from_gen.to_string(), to_gen.to_string());
        std::thread::spawn(move || {
            let entry = crate::partition::writer_guard_entry(&pub_root);
            let _guard = entry.mutex.lock();
            let src = pub_root.join(&from_s);
            let dst = pub_root.join(&to_s);
            let r = (|| {
                fs::create_dir_all(&dst)?;
                for col in ["ts", "px"] {
                    fs::copy(src.join(col), dst.join(col))?;
                }
                crate::partition::flip_current(&pub_root, &to_s)?;
                fs::remove_dir_all(&src)?;
                Ok::<(), crate::error::Error>(())
            })();
            let _ = tx_pub.send(r);
        });
        // The publisher must not complete while the append is
        // parked inside the open (guard held): bounded poll.
        let poll_deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
        while std::time::Instant::now() < poll_deadline {
            match rx_pub.try_recv() {
                    Ok(_) => panic!(
                        "generation switch completed while a writer open was parked mid-append (#264 guard missing)"
                    ),
                    Err(std::sync::mpsc::TryRecvError::Empty) => {
                        std::thread::sleep(std::time::Duration::from_millis(5))
                    }
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        panic!("publisher thread died")
                    }
                }
        }
        release_open_writer_pause();
        let appended = rx_append
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("append thread wedged (deadlock watchdog)")
            .expect("append must succeed on the generation it opened");
        assert_eq!(appended, 1);
        rx_pub
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("publisher thread wedged (deadlock watchdog)")
            .expect("publish");
        expected_rows += 1;
        assert_eq!(
            table.row_count(date).expect("row_count"),
            expected_rows,
            "rows must land in the live generation"
        );
        assert!(
            !part_root.join(from_gen).exists(),
            "superseded generation removed"
        );
    }
}

// ---- #264 writer-guard fault-point tests ---------------------
// APPEND_PAUSE / MID_APPEND pauses are process-global and
// table-scoped; every test below uses a unique table name and
// releases its pause on drop so a panic cannot wedge the suite.

struct MidAppendReleaseOnDrop;
impl Drop for MidAppendReleaseOnDrop {
    fn drop(&mut self) {
        release_mid_append_pause();
    }
}

struct TruncateReleaseOnDrop;
impl Drop for TruncateReleaseOnDrop {
    fn drop(&mut self) {
        release_truncate_pause();
    }
}

fn live_ts_values(part_root: &Path) -> Vec<i64> {
    let storage = resolve_storage_dir(part_root);
    let bytes = fs::read(storage.join("ts")).expect("live ts file");
    bytes
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| i64::from_le_bytes(*c))
        .collect()
}

fn assert_channel_open<T>(rx: &std::sync::mpsc::Receiver<T>, what: &str) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
    while std::time::Instant::now() < deadline {
        match rx.try_recv() {
            Ok(_) => panic!(
                "{what} completed while the append was parked mid-append (#264 guard missing)"
            ),
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                std::thread::sleep(std::time::Duration::from_millis(5))
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => panic!("{what} thread died"),
        }
    }
}

fn make_gen_table(name: &str) -> (tempfile::TempDir, Table, Date, PathBuf) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("px", ColumnType::Float).expect("px"),
    ];
    let db = crate::Database::open(&root).expect("db");
    let mut table = db.create_table(name, schema).expect("table");
    let date = Date::new(2026, 1, 5).expect("date");
    table
        .append(
            date,
            crate::types::Batch::new(vec![
                ColumnData::Timestamp(vec![1, 2]),
                ColumnData::Float(vec![1.0, 2.0]),
            ]),
        )
        .expect("seed append");
    table.flush_buffers().expect("flush seed");
    let part_root = root.join("2026.01.05").join(name);
    let gen1 = part_root.join("gen-000001");
    fs::create_dir_all(&gen1).expect("gen1");
    for col in ["ts", "px"] {
        fs::rename(part_root.join(col), gen1.join(col)).expect("move col");
    }
    crate::partition::flip_current(&part_root, "gen-000001").expect("flip1");
    (dir, table, date, part_root)
}

/// Reviewer's deterministic residual test (#264): the append is
/// parked AFTER `open_writer` returned (writer cached on
/// gen-000001), before `write_batch`. A publisher that copies
/// the live body, flips `CURRENT` and deletes gen-000001 must
/// block on the writer guard until the append completes; then
/// a further append lands in gen-000002. Final live ts values
/// must be exactly [1, 2, 3, 4] (pre-fix: [1, 2, 4], row 3
/// silently written into the deleted generation).
#[test]
fn review_flip_mid_append_loses_rows() {
    let _serial = writer_guard_test_serial();
    let (_dir, mut table, date, part_root) = make_gen_table("wgflip");
    arm_mid_append_pause_for("wgflip");
    let _release = MidAppendReleaseOnDrop;
    let mut t2 = table.clone();
    let (tx_append, rx_append) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx_append.send(t2.append(
            date,
            crate::types::Batch::new(vec![
                ColumnData::Timestamp(vec![3]),
                ColumnData::Float(vec![3.0]),
            ]),
        ));
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while !mid_append_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "mid-append pause never reached"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let (tx_pub, rx_pub) = std::sync::mpsc::channel();
    let pub_root = part_root.clone();
    std::thread::spawn(move || {
        let entry = crate::partition::writer_guard_entry(&pub_root);
        let _guard = entry.mutex.lock();
        let r = (|| {
            let src = pub_root.join("gen-000001");
            let dst = pub_root.join("gen-000002");
            fs::create_dir_all(&dst)?;
            for col in ["ts", "px"] {
                fs::copy(src.join(col), dst.join(col))?;
            }
            crate::partition::flip_current(&pub_root, "gen-000002")?;
            fs::remove_dir_all(&src)?;
            Ok::<(), crate::error::Error>(())
        })();
        let _ = tx_pub.send(r);
    });
    assert_channel_open(&rx_pub, "flip+delete publisher");
    release_mid_append_pause();
    let appended = rx_append
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("append wedged (deadlock watchdog)")
        .expect("parked append must succeed");
    assert_eq!(appended, 1);
    rx_pub
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("publisher wedged (deadlock watchdog)")
        .expect("publish");
    table
        .append(
            date,
            crate::types::Batch::new(vec![
                ColumnData::Timestamp(vec![4]),
                ColumnData::Float(vec![4.0]),
            ]),
        )
        .expect("append after flip");
    table.flush_buffers().expect("flush");
    assert_eq!(live_ts_values(&part_root), vec![1, 2, 3, 4]);
    assert!(!part_root.join("gen-000001").exists());
}

/// Deadlock schedule 2 (#264): the publisher holds the writer
/// guard FIRST (copy+flip+delete), while an append arrives and
/// blocks acquiring the guard (holding only `writers`). The
/// publisher must complete without ever taking `writers`
/// (no lock-order inversion), then the append reopens on the
/// new generation via the epoch bump. Watchdog: both sides
/// must finish within 15 s or the test fails instead of
/// hanging the suite.
#[test]
fn writer_guard_schedule_publish_first_then_append() {
    let (_dir, table, date, part_root) = make_gen_table("wgsched2");
    let entry = crate::partition::writer_guard_entry(&part_root);
    let guard = entry.mutex.lock();
    let mut t2 = table.clone();
    let (tx_append, rx_append) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx_append.send(t2.append(
            date,
            crate::types::Batch::new(vec![
                ColumnData::Timestamp(vec![3]),
                ColumnData::Float(vec![3.0]),
            ]),
        ));
    });
    // Append must be blocked on the guard while we hold it.
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(400);
    while std::time::Instant::now() < deadline {
        match rx_append.try_recv() {
            Ok(_) => panic!("append completed while the publisher held the writer guard"),
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                std::thread::sleep(std::time::Duration::from_millis(5))
            }
            Err(std::sync::mpsc::TryRecvError::Disconnected) => panic!("append thread died"),
        }
    }
    let src = part_root.join("gen-000001");
    let dst = part_root.join("gen-000002");
    fs::create_dir_all(&dst).expect("dst");
    for col in ["ts", "px"] {
        fs::copy(src.join(col), dst.join(col)).expect("copy");
    }
    crate::partition::flip_current(&part_root, "gen-000002").expect("flip under held guard");
    fs::remove_dir_all(&src).expect("delete superseded");
    drop(guard);
    let appended = rx_append
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("append wedged after guard release (deadlock watchdog)")
        .expect("append must reopen on gen-000002");
    assert_eq!(appended, 1);
    table.flush_buffers().expect("flush");
    assert_eq!(live_ts_values(&part_root), vec![1, 2, 3]);
    assert!(!part_root.join("gen-000001").exists());
}

/// Switch #3 (standalone SEAL, `seal_partition_dir`): the seal
/// takes the writer guard before reading live files, so a
/// mid-append-parked append blocks the seal; after release the
/// seal builds including the parked row. Pre-fix the seal
/// flipped + deleted the old generation while the append was
/// parked and row 3 was lost.
#[test]
fn writer_guard_seal_mid_append_no_row_loss() {
    let _serial = writer_guard_test_serial();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("sym"),
        ColumnDef::new("px", ColumnType::Float).expect("px"),
    ];
    let db = crate::Database::open(&root).expect("db");
    let mut table = db.create_table("wgseal", schema.clone()).expect("table");
    table
        .set_cluster_by(Some("sym".to_string()))
        .expect("cluster by");
    let date = Date::new(2026, 1, 5).expect("date");
    let row = |ts: i64| {
        crate::types::Batch::new(vec![
            ColumnData::Timestamp(vec![ts]),
            ColumnData::SymbolStr(vec![Some("A".to_string())]),
            ColumnData::Float(vec![ts as f64]),
        ])
    };
    table.append(date, row(1)).expect("seed1");
    table.append(date, row(2)).expect("seed2");
    table.flush_buffers().expect("flush");
    let part_root = root.join("2026.01.05").join("wgseal");
    arm_mid_append_pause_for("wgseal");
    let _release = MidAppendReleaseOnDrop;
    let mut t2 = table.clone();
    let (tx_append, rx_append) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx_append.send(t2.append(date, row(3)));
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while !mid_append_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "mid-append pause never reached"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let (tx_pub, rx_pub) = std::sync::mpsc::channel();
    let pub_root = part_root.clone();
    let pub_schema = schema.clone();
    std::thread::spawn(move || {
        let _ = tx_pub.send(crate::cluster::seal_partition_dir(
            &pub_root,
            &pub_schema,
            "sym",
        ));
    });
    assert_channel_open(&rx_pub, "standalone SEAL publisher");
    release_mid_append_pause();
    let appended = rx_append
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("append wedged (deadlock watchdog)")
        .expect("parked append");
    assert_eq!(appended, 1);
    let outcome = rx_pub
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("seal wedged (deadlock watchdog)")
        .expect("seal");
    assert_eq!(outcome.rows, 3, "seal body must include the parked row");
    assert_eq!(live_ts_values(&part_root).len(), 3);
}

/// Switch #4 (compression publish): the guard is taken before
/// publish revalidation, so a parked append blocks the publish;
/// after release revalidation sees the new row and discards
/// the stale build (loud error, no flip). A retry then
/// compresses all 3 rows. Pre-fix the publish flipped +
/// deleted the old generation mid-append and row 3 was lost.
#[test]
fn writer_guard_compress_mid_append_no_row_loss() {
    let _serial = writer_guard_test_serial();
    let (_dir, table, date, part_root) = make_gen_table("wgcomp");
    let schema = table.schema().to_vec();
    arm_mid_append_pause_for("wgcomp");
    let _release = MidAppendReleaseOnDrop;
    let mut t2 = table.clone();
    let (tx_append, rx_append) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let _ = tx_append.send(t2.append(
            date,
            crate::types::Batch::new(vec![
                ColumnData::Timestamp(vec![3]),
                ColumnData::Float(vec![3.0]),
            ]),
        ));
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while !mid_append_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "mid-append pause never reached"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let (tx_pub, rx_pub) = std::sync::mpsc::channel();
    let pub_root = part_root.clone();
    let pub_schema = schema.clone();
    std::thread::spawn(move || {
        let opts = crate::compression::CompressOptions {
            suite: crate::compress::DEFAULT_SUITE,
            require_closed: false,
            publish_lock: None,
            expected_codec_crc: None,
        };
        let _ = tx_pub.send(crate::compression::compress_partition_dir(
            &pub_root,
            &pub_schema,
            &opts,
        ));
    });
    assert_channel_open(&rx_pub, "compression publisher");
    release_mid_append_pause();
    let appended = rx_append
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("append wedged (deadlock watchdog)")
        .expect("parked append");
    assert_eq!(appended, 1);
    table.flush_buffers().expect("flush parked row");
    let first = rx_pub
        .recv_timeout(std::time::Duration::from_secs(15))
        .expect("compress wedged (deadlock watchdog)");
    assert!(
        first.is_err(),
        "stale compression build must be discarded by revalidation, got {first:?}"
    );
    let opts = crate::compression::CompressOptions {
        suite: crate::compress::DEFAULT_SUITE,
        require_closed: false,
        publish_lock: None,
        expected_codec_crc: None,
    };
    let retry = crate::compression::compress_partition_dir(&part_root, &schema, &opts)
        .expect("compression retry");
    assert_eq!(retry.rows, 3);
    let rows = crate::partition::Partition::new(
        part_root.clone(),
        date,
        "wgcomp".to_string(),
        schema.clone(),
    )
    .row_count()
    .expect("compressed row count");
    assert_eq!(rows, 3);
}

/// Suspected-item regression: `.attrs` present but lacking the ts
/// key must not default to `sorted = true` when the stored
/// timestamps are in fact descending — the writer would persist
/// the wrong flag on close and range queries would binary-search
/// an unsorted column.
#[test]
fn init_sorted_state_missing_ts_key_scans_column() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("px", ColumnType::Float).expect("px"),
    ];
    let db = crate::Database::open(&root).expect("db");
    let table = db.create_table("t", schema).expect("table");
    // Unsorted ts bytes on disk, plus an `.attrs` that names only
    // some other column.
    let part = root.join("2026.01.01").join("t");
    fs::create_dir_all(&part).expect("mkdir");
    let mut bytes = Vec::new();
    for v in [300i64, 100, 200] {
        bytes.extend_from_slice(&v.to_le_bytes());
    }
    fs::write(part.join("ts"), &bytes).expect("ts file");
    fs::write(part.join(".attrs"), "sorted px 1\n").expect("attrs");
    let (_col, sorted, _last) = table.init_sorted_state(&part, &part);
    assert!(!sorted, "descending ts must not default to sorted=true");
}

use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

/// Serializes tests that set the process-global writer-budget
/// override, so parallel test threads cannot flip each other's
/// budget mid-test.
static BUDGET_TEST_LOCK: Mutex<()> = Mutex::new(());

fn test_table() -> (Table, PathBuf) {
    let n = TEST_SEQ.fetch_add(1, AtomicOrdering::SeqCst);
    let root = std::env::temp_dir().join(format!("esuyo-table-test-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).expect("root");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("sym"),
        ColumnDef::new("px", ColumnType::Float).expect("px"),
        ColumnDef::new("qty", ColumnType::Long).expect("qty"),
    ];
    let symbols = Arc::new(Mutex::new(SymbolDictionary::open(&root).expect("dict")));
    // Share the dictionary file the way `Database::open` does:
    // distinct tables in one test get distinct roots anyway.
    let read_only = Arc::new(AtomicBool::new(false));
    let auto_seal_allowed = Arc::new(AtomicBool::new(true));
    let table = Table::new(
        root.clone(),
        "t".to_string(),
        schema,
        symbols,
        read_only,
        auto_seal_allowed,
    );
    (table, root)
}

fn batch(ts: i64, px: f64) -> Vec<ColumnData> {
    vec![
        ColumnData::Timestamp(vec![ts]),
        ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
        ColumnData::Float(vec![px]),
        ColumnData::Long(vec![7]),
    ]
}

fn date_at(day_offset: i64) -> Date {
    // 2026-01-01 + offset days, via day-number arithmetic.
    let mut year = 2026i64;
    let mut month = 1i64;
    let mut day = 1i64 + day_offset;
    let leap = |yy: i64| yy % 4 == 0 && (yy % 100 != 0 || yy % 400 == 0);
    let dim = |yy: i64, mm: i64| match mm {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if leap(yy) {
                29
            } else {
                28
            }
        }
        _ => 30,
    };
    while day > dim(year, month) {
        day -= dim(year, month);
        month += 1;
        if month > 12 {
            month = 1;
            year += 1;
        }
    }
    while day < 1 {
        month -= 1;
        if month < 1 {
            month = 12;
            year -= 1;
        }
        day += dim(year, month);
    }
    Date::new(year as u16, month as u8, day as u8).expect("date")
}

#[test]
fn open_writers_stay_bounded_across_many_partitions() {
    // Force the historical 256-file budget; the production
    // budget is fd-derived (see `writer_file_budget`), but the
    // bound itself must hold at any budget.
    let _budget_guard = crate::lock(&BUDGET_TEST_LOCK);
    set_writer_file_budget_override(256);
    let (mut table, root) = test_table();
    let max_partitions = 256 / table.schema.len();
    let base_ts = 1_767_225_600_000_000_000i64; // 2026-01-01-ish
    let n_partitions = max_partitions + 40;
    for i in 0..n_partitions {
        let date = date_at(i as i64);
        let ts = base_ts + (i as i64) * 86_400_000_000_000;
        table
            .append_columns(date, batch(ts, i as f64))
            .expect("append");
        assert!(
            table.open_writer_partition_count() <= max_partitions,
            "open writers {} exceed bound {max_partitions} after {i} partitions",
            table.open_writer_partition_count()
        );
    }
    table.flush().expect("flush");
    // Every partition still reads back exactly one row (evicted
    // writers reopen transparently and lose nothing).
    for i in 0..n_partitions {
        let date = date_at(i as i64);
        assert_eq!(table.row_count(date).expect("row count"), 1, "date {date}");
    }
    set_writer_file_budget_override(0);
    let _ = fs::remove_dir_all(&root);
}

/// Regression (disk-corruption): opening a writer ran full
/// generation cleanup (`recover_partition_dir`), which deletes
/// every `.seal-tmp-*` dir under the partition root. On the live
/// append path that races a concurrent background seal build
/// staging its temp generation in the same root: the build's
/// already-written column files were wiped mid-build and the
/// partial generation got published as live. Writer-open
/// recovery must only truncate torn tails (deferred cleanup);
/// generation GC/adoption is startup-only.
#[test]
fn writer_open_does_not_delete_inflight_seal_tmp() {
    let (mut table, root) = test_table();
    let date = date_at(0);
    let base_ts = 1_767_225_600_000_000_000i64;
    table
        .append_columns(date, batch(base_ts, 1.0))
        .expect("append");
    table.flush().expect("flush");
    let part_root = table.partition_path(date).expect("partition_path");
    // Simulate an in-flight background seal build staging its
    // temp generation under the same partition root.
    let tmp_dir = part_root.join(".seal-tmp-gen-000002");
    fs::create_dir_all(&tmp_dir).expect("tmp mkdir");
    fs::write(tmp_dir.join("ts"), [0u8; 8]).expect("tmp column");
    // Reopen the writer the way a first-append after eviction does.
    let writer = table.open_writer(&part_root).expect("reopen writer");
    drop(writer);
    assert!(
        tmp_dir.join("ts").exists(),
        "writer-open recovery must not delete in-flight seal temps"
    );
    assert_eq!(table.row_count(date).expect("row count"), 1);
    let _ = fs::remove_dir_all(&root);
}

/// Durability: a partition evicted after appends is flushed to
/// the OS but not fsynced at eviction; the next `Table::flush`
/// must fsync its column files anyway (sync-recording hook), and
/// must not redo the work once synced.
#[test]
fn evicted_dirty_partitions_are_synced_on_flush() {
    let _budget_guard = crate::lock(&BUDGET_TEST_LOCK);
    set_writer_file_budget_override(8); // two 4-column partitions
    let (mut table, root) = test_table();
    let base_ts = 1_767_225_600_000_000_000i64;
    let dates: Vec<Date> = (0..3).map(date_at).collect();
    for (i, date) in dates.iter().enumerate() {
        let ts = base_ts + (i as i64) * 86_400_000_000_000;
        table
            .append_columns(*date, batch(ts, i as f64))
            .expect("append");
    }
    // Third insert evicted the first partition (LRU).
    assert!(
        !crate::lock(&table.writers).contains(dates[0]),
        "first partition should be evicted"
    );
    let evicted_ts = table
        .partition_path(dates[0])
        .expect("partition_path")
        .join("ts");
    set_sync_recording(true);
    let _ = take_synced_files();
    table.flush().expect("flush");
    let synced = take_synced_files();
    set_sync_recording(false);
    for col in ["ts", "sym", "px", "qty"] {
        let p = table
            .partition_path(dates[0])
            .expect("partition_path")
            .join(col);
        assert!(
            synced.contains(&p),
            "flush must sync evicted partition file {p:?}; synced={synced:?}"
        );
    }
    assert!(synced.contains(&evicted_ts));
    // Dirty set drained: a second flush syncs only cached writers.
    set_sync_recording(true);
    let _ = take_synced_files();
    table.flush().expect("flush again");
    let synced2 = take_synced_files();
    set_sync_recording(false);
    assert!(
        !synced2.contains(&evicted_ts),
        "second flush must not re-sync the already-synced evicted partition"
    );
    set_writer_file_budget_override(0);
    let _ = fs::remove_dir_all(&root);
}

/// F6 durability contract (library mode, no WAL attached):
/// `append` alone must NOT fsync the column files (documented
/// non-durability — silent loss of acked rows on power loss),
/// and `sync()` must fsync every column file of the partition.
#[test]
fn append_is_not_synced_until_sync() {
    let _budget_guard = crate::lock(&BUDGET_TEST_LOCK);
    let (mut table, root) = test_table();
    let base_ts = 1_767_225_600_000_000_000i64;
    let date = date_at(0);
    set_sync_recording(true);
    let _ = take_synced_files();
    table
        .append_columns(date, batch(base_ts, 1.5))
        .expect("append");
    let after_append = take_synced_files();
    set_sync_recording(false);
    for col in ["ts", "sym", "px", "qty"] {
        let p = table
            .partition_path(date)
            .expect("partition_path")
            .join(col);
        assert!(
            !after_append.contains(&p),
            "append must not fsync column file {p:?} (F6: call sync()); synced={after_append:?}"
        );
    }
    set_sync_recording(true);
    let _ = take_synced_files();
    table.sync().expect("sync");
    let after_sync = take_synced_files();
    set_sync_recording(false);
    for col in ["ts", "sym", "px", "qty"] {
        let p = table
            .partition_path(date)
            .expect("partition_path")
            .join(col);
        assert!(
            after_sync.contains(&p),
            "sync() must fsync column file {p:?}; synced={after_sync:?}"
        );
    }
    let _ = fs::remove_dir_all(&root);
}

/// Reopen cost: eviction persists the ts `.attrs` flag, so
/// reopening an evicted partition reads only the ts tail (O(1))
/// instead of scanning the whole ts column.
#[test]
fn eviction_persists_attrs_so_reopen_skips_full_ts_scan() {
    let _budget_guard = crate::lock(&BUDGET_TEST_LOCK);
    set_writer_file_budget_override(8);
    let (mut table, root) = test_table();
    let base_ts = 1_767_225_600_000_000_000i64;
    // Several ascending rows in the first partition (sorted stays
    // true, so append never writes `.attrs` itself).
    for i in 0..5i64 {
        table
            .append_columns(date_at(0), batch(base_ts + i, i as f64))
            .expect("append ts rows");
    }
    table
        .append_columns(date_at(1), batch(base_ts + 86_400_000_000_000, 9.0))
        .expect("append d1");
    table
        .append_columns(date_at(2), batch(base_ts + 2 * 86_400_000_000_000, 9.0))
        .expect("append d2 evicts d0");
    let flags =
        crate::attributes::read_attrs(&table.partition_path(date_at(0)).expect("partition_path"))
            .expect("eviction must leave .attrs");
    assert_eq!(
        flags.get("ts"),
        Some(&true),
        "eviction must persist the ts sorted flag"
    );
    reset_ts_scan_counters();
    table
        .append_columns(date_at(0), batch(base_ts + 5, 5.0))
        .expect("reopen append");
    assert_eq!(
        ts_full_scans(),
        0,
        "reopen after eviction must not scan the whole ts column"
    );
    assert!(
        ts_tail_reads() >= 1,
        "reopen should take the O(1) tail-read path"
    );
    assert_eq!(table.row_count(date_at(0)).expect("rc"), 6);
    set_writer_file_budget_override(0);
    let _ = fs::remove_dir_all(&root);
}

/// #382 round 13 (review blocker): `Table::flush` used to drain
/// `dirty_evicted` BEFORE the cached-writer fan-out, so a sync
/// error in the fan-out dropped the drained dates and a retrying
/// flush returned `Ok` without ever fsyncing the evicted
/// partitions (review probe: `EVICTED_REACHED_ON_RETRY=0` of 52).
/// With the writer-sync fault armed, the first flush must fail at
/// the cached syncs; the retry (fault cleared) must still reach
/// every dirty-evicted date (sync-recorder oracle).
#[test]
fn flush_retry_after_cached_sync_failure_still_syncs_evicted_382() {
    let _budget_guard = crate::lock(&BUDGET_TEST_LOCK);
    set_writer_file_budget_override(8); // two 4-column writers
    let (mut table, root) = test_table();
    let base_ts = 1_767_225_600_000_000_000i64;
    for i in 0..6 {
        table
            .append_columns(
                date_at(i),
                batch(base_ts + i * 86_400_000_000_000, i as f64),
            )
            .expect("append");
    }
    let (dirty_before, cached_before): (Vec<Date>, Vec<Date>) = {
        let writers = crate::lock(&table.writers);
        (
            writers.dirty_evicted.iter().copied().collect(),
            writers.map.keys().copied().collect(),
        )
    };
    assert!(
        !dirty_before.is_empty(),
        "seed must leave dirty-evicted dates, cached={cached_before:?}"
    );
    assert!(
        !cached_before.is_empty(),
        "seed must leave a cached writer for the fault to fail on"
    );
    let part_roots: Vec<std::path::PathBuf> = dirty_before
        .iter()
        .map(|d| table.partition_path(*d).expect("partition path"))
        .collect();
    crate::partition::set_writer_sync_fault(true);
    let first = table.flush();
    crate::partition::set_writer_sync_fault(false);
    set_writer_file_budget_override(0);
    let first_err = first.expect_err("flush must fail on the injected writer sync fault");
    assert!(
        first_err
            .to_string()
            .contains("injected writer sync failure"),
        "first flush error must be the injected cached-sync failure: {first_err}"
    );
    crate::set_sync_recording(true);
    let _ = crate::take_synced_files();
    let retry = table.flush();
    let synced = crate::take_synced_files();
    crate::set_sync_recording(false);
    retry.expect("retrying flush must succeed once the fault clears");
    for part_root in &part_roots {
        assert!(
            synced.iter().any(|p| p.starts_with(part_root)),
            "retry must sync evicted partition {part_root:?}; synced={synced:?}"
        );
    }
    let _ = fs::remove_dir_all(&root);
}

/// Serializes the tests that arm the process-global sync pause
/// (one table slot): parallel tests would overwrite each other's
/// armed table name and un-park the wrong flush.
static SYNC_PAUSE_TEST_LOCK: Mutex<()> = Mutex::new(());

/// #382 round 13 (review lock-order risk): standalone COPY commit
/// holds `TierWriteGuard`s on the calling thread across
/// `flush_disk()`. `Table::flush`'s by-path fan-out used to run
/// `sync_partition_files` on worker threads whose thread-local
/// `HELD_WRITE_GUARDS` is empty, so `begin_write` lost the nested
/// bypass and queued behind a MOVE finalization (`move_wanted`)
/// while the mover waits for the caller's active count — a
/// circular wait until the mover's finalize timeout. The flush
/// runs on the guard-holding thread here (the COPY shape): it
/// must pass the fence via the nested bypass, promptly, even
/// with `move_wanted` set on a dirty-evicted date.
#[test]
fn flush_by_path_sync_keeps_nested_tier_bypass_when_caller_holds_guards_382() {
    use std::sync::mpsc;
    let (mut table, root) = test_table();
    let warm = root.with_extension("warm382");
    fs::create_dir_all(&warm).expect("warm tier dir");
    let registry = Arc::new(
        crate::tiering::TierRegistry::load(&root, &[("warm".to_string(), warm)], true)
            .expect("registry"),
    );
    table.set_tiers(Arc::clone(&registry));
    let base_ts = 1_767_225_600_000_000_000i64;
    let dates: Vec<Date> = (0..16).map(date_at).collect();
    for (i, d) in dates.iter().enumerate() {
        table
            .append_columns(
                *d,
                batch(base_ts + (i as i64) * 86_400_000_000_000, i as f64),
            )
            .expect("append");
        table.drop_writer_for_date(*d).expect("drop writer");
    }
    {
        let writers = crate::lock(&table.writers);
        assert_eq!(
            writers.dirty_evicted.len(),
            dates.len(),
            "every dropped writer must leave its date dirty-evicted"
        );
        assert!(
            writers.map.is_empty(),
            "no writer may stay cached in this scenario"
        );
    }
    let (acq_tx, acq_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel::<(std::time::Duration, bool)>();
    let t2 = table.clone();
    let reg2 = Arc::clone(&registry);
    let thread_dates = dates.clone();
    let flush_thread = std::thread::spawn(move || {
        let _guards: Vec<_> = thread_dates
            .iter()
            .map(|d| reg2.begin_write(*d).expect("hold tier guard"))
            .collect();
        acq_tx.send(()).expect("acquired signal");
        go_rx.recv().expect("go signal");
        let t0 = std::time::Instant::now();
        let r = t2.flush();
        done_tx
            .send((t0.elapsed(), r.is_ok()))
            .expect("done signal");
    });
    acq_rx
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("flush thread must hold the tier guards");
    // #564: EVENT evidence instead of a wall-clock bound: the
    // flush must COMPLETE while `move_wanted` is still set on
    // every date (cleared only after completion arrives). That
    // ordering is the nested bypass; no duration is asserted.
    // Why-line: before = done within 5 s and elapsed < 2 s;
    // after = completion-before-clear event with a 120 s
    // anti-hang safety bound only. A loaded host stretches the
    // 16 real fsyncs past 5 s (the recorded Timeout); it cannot
    // make a bypassing flush wait for the clear, and a
    // lost-bypass flush (workers queued on the fence) never
    // completes before the clear at all. (A sync-pause event
    // cannot discriminate here: fan_out's inline probe runs the
    // first date on this guard-holding thread either way.)
    for d in &dates {
        registry.force_move_wanted_for_test(*d);
    }
    go_tx.send(()).expect("go signal");
    let received = done_rx.recv_timeout(std::time::Duration::from_secs(120));
    for d in &dates {
        registry.clear_move_wanted_for_test(*d);
    }
    let (elapsed, ok) = received.expect(
        "flush must complete while move_wanted is set, via the \
         caller's nested tier bypass (#382 round 13)",
    );
    assert!(ok, "flush must succeed");
    eprintln!("flush_by_path_sync_keeps_nested_tier_bypass_382 elapsed={elapsed:?}");
    flush_thread.join().expect("flush thread");
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn truncate_partition_to_rolls_back_appended_rows() {
    let (mut table, root) = test_table();
    let date = date_at(0);
    let base_ts = 1_767_225_600_000_000_000i64;
    table
        .append_columns(date, batch(base_ts, 1.0))
        .expect("append 1");
    table
        .append_columns(date, batch(base_ts + 1, 2.0))
        .expect("append 2");
    table
        .append_columns(date, batch(base_ts + 2, 3.0))
        .expect("append 3");
    assert_eq!(table.row_count(date).expect("rc"), 3);
    table.truncate_partition_to(date, 1).expect("truncate");
    assert_eq!(table.row_count(date).expect("rc after truncate"), 1);
    // Appends after rollback reopen the writer and keep working.
    table
        .append_columns(date, batch(base_ts + 3, 4.0))
        .expect("append after truncate");
    assert_eq!(table.row_count(date).expect("rc after re-append"), 2);
    table.flush().expect("flush");
    let _ = fs::remove_dir_all(&root);
}

/// #274 deterministic regression: `truncate_partition_to` parked
/// between `resolve_storage_dir` and the `set_len` loop must hold
/// the partition writer guard, so a generation switch (copy +
/// flip + delete-superseded, under the guard) cannot land in that
/// window. Fixed tree: the publisher blocks, the cut lands on
/// gen-000001, and the switch then publishes the cut body —
/// live ts = [1, 2]. Pre-fix tree: the publisher completes while
/// parked, every column lookup misses the deleted gen-000001,
/// the truncate returns `Ok(())`, and the live gen-000002 keeps
/// [1, 2, 3, 4] (the review's PROBE_TRUNCATE shape). Negative
/// control: no switch attempted — the cut lands directly.
#[test]
fn truncate_guard_blocks_generation_switch_mid_truncate() {
    fn scenario(flip: bool, name: &str) -> (Vec<i64>, bool) {
        let _serial = writer_guard_test_serial();
        let (_dir, mut table, date, part_root) = make_gen_table(name);
        // Seed gen-000001 to [1, 2, 3, 4] (make_gen_table left
        // [1, 2] there; this append reopens on the live gen).
        table
            .append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![3, 4]),
                    ColumnData::Float(vec![3.0, 4.0]),
                ]),
            )
            .expect("seed rows 3-4");
        table.flush_buffers().expect("flush seed");
        assert_eq!(live_ts_values(&part_root), vec![1, 2, 3, 4], "seed");

        arm_truncate_pause_for(name);
        let _release = TruncateReleaseOnDrop;
        let t2 = table.clone();
        let (tx_trunc, rx_trunc) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx_trunc.send(t2.truncate_partition_to(date, 2));
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !truncate_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "truncate pause never reached"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        if flip {
            let (tx_pub, rx_pub) = std::sync::mpsc::channel();
            let pub_root = part_root.clone();
            std::thread::spawn(move || {
                let entry = crate::partition::writer_guard_entry(&pub_root);
                let _guard = entry.mutex.lock();
                let r = (|| {
                    let src = pub_root.join("gen-000001");
                    let dst = pub_root.join("gen-000002");
                    fs::create_dir_all(&dst)?;
                    for col in ["ts", "px"] {
                        fs::copy(src.join(col), dst.join(col))?;
                    }
                    crate::partition::flip_current(&pub_root, "gen-000002")?;
                    fs::remove_dir_all(&src)?;
                    Ok::<(), crate::error::Error>(())
                })();
                let _ = tx_pub.send(r);
            });
            // Fixed tree: the publisher is still blocked on the
            // writer guard the parked truncate holds. Pre-fix it
            // completes here and `assert_channel_open` panics.
            assert_channel_open(&rx_pub, "generation-switch publisher");
            release_truncate_pause();
            let trunc_res = rx_trunc
                .recv_timeout(std::time::Duration::from_secs(15))
                .expect("truncate wedged (deadlock watchdog)");
            rx_pub
                .recv_timeout(std::time::Duration::from_secs(15))
                .expect("publisher wedged (deadlock watchdog)")
                .expect("publish after truncate");
            return (live_ts_values(&part_root), trunc_res.is_ok());
        }
        release_truncate_pause();
        let trunc_res = rx_trunc
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("truncate wedged (deadlock watchdog)");
        (live_ts_values(&part_root), trunc_res.is_ok())
    }
    let (nc_vals, nc_ok) = scenario(false, "truncnc");
    assert!(nc_ok, "negative control: truncate must succeed");
    assert_eq!(nc_vals, vec![1, 2], "negative control: cut to 2 rows");
    let (vals, ok) = scenario(true, "truncflip");
    assert!(ok, "truncate under the guard must succeed after release");
    assert_eq!(
        vals,
        vec![1, 2],
        "switch published the cut body (pre-fix: [1, 2, 3, 4] kept)"
    );
}

/// #274/#287: a column file missing beside present ones is a
/// loud error, never a silent skip + `Ok(())` — and the
/// pre-flight check leaves every present file untouched (no
/// half-cut partition). Pre-fix this returned `Ok(())`; round 1
/// also let `keep_rows == 0` silently cut a torn generation
/// that `recover_partition_dir` refuses (#287). The only
/// `keep_rows == 0` partial-missing shape that stays `Ok` is
/// the real COPY-commit rollback shape, called with that
/// rolling-back txid: each missing live column has its complete
/// segment file for that txid and `.seg-<txid>--start` exists.
/// `truncate_partition_tail` mirrors both halves.
#[test]
fn truncate_missing_column_file_is_loud_error() {
    let _serial = writer_guard_test_serial();
    let (_dir, table, date, part_root) = make_gen_table("truncmissing");
    let gen1 = part_root.join("gen-000001");
    fs::remove_file(gen1.join("px")).expect("remove px");
    table.drop_writer_for_date(date).expect("drop writer");
    let res = table.truncate_partition_to(date, 1);
    assert!(
        matches!(res, Err(Error::CorruptColumnFile(_))),
        "missing column file must fail loudly, got {res:?}"
    );
    // Pre-flight, not half-cut: ts still holds both seeded rows.
    assert_eq!(live_ts_values(&part_root), vec![1, 2]);

    // Torn generation at keep_rows=0 (#287): nonempty `ts`
    // beside missing `px`, no segment file — recovery refuses
    // this directory, and so must the truncate (no silent cut).
    let (_dir2, table2, date2, part_root2) = make_gen_table("truncmissing0");
    let gen1 = part_root2.join("gen-000001");
    fs::remove_file(gen1.join("px")).expect("remove px");
    table2.drop_writer_for_date(date2).expect("drop writer");
    let rec = crate::partition::recover_partition_dir(&part_root2, &table2.schema);
    assert!(
        matches!(rec, Err(Error::CorruptColumnFile(_))),
        "recovery must refuse the torn partition: {rec:?}"
    );
    let res = table2.truncate_partition_to(date2, 0);
    assert!(
        matches!(res, Err(Error::CorruptColumnFile(_))),
        "keep_rows=0 on a torn partition must fail loudly, got {res:?}"
    );
    assert_eq!(live_ts_values(&part_root2), vec![1, 2]);

    // An incomplete segment file (partial row bytes) is not the
    // COPY rollback shape either — still loud, still uncut.
    let seg = part_root2.join(".seg-424242--px");
    fs::write(&seg, [0u8; 4]).expect("write partial segment");
    let res = table2.truncate_partition_to(date2, 0);
    assert!(
        matches!(res, Err(Error::CorruptColumnFile(_))),
        "partial segment file must not legitimize the cut, got {res:?}"
    );
    assert_eq!(live_ts_values(&part_root2), vec![1, 2]);

    // A complete segment alone no longer legitimizes the cut
    // (#287 round 3): without the rolling-back txid — or with
    // it but without its `.seg-<txid>--start` meta — the torn
    // shape stays loud and `ts` is untouched. Only the txid
    // variant WITH the start meta may cut (the real COPY
    // rollback shape, via `tx_rollback_touched`).
    fs::write(&seg, [0u8; 16]).expect("write complete segment");
    let res = table2.truncate_partition_to(date2, 0);
    assert!(
        matches!(res, Err(Error::CorruptColumnFile(_))),
        "complete segment without a rolling-back txid must not legitimize, got {res:?}"
    );
    assert_eq!(live_ts_values(&part_root2), vec![1, 2]);
    let res = table2.truncate_partition_to_for_txid(date2, 0, Some(424242));
    assert!(
        matches!(res, Err(Error::CorruptColumnFile(_))),
        "segments without the --start meta must not legitimize, got {res:?}"
    );
    assert_eq!(live_ts_values(&part_root2), vec![1, 2]);
    fs::write(part_root2.join(".seg-424242--start"), b"0").expect("write seg start meta");
    table2
        .truncate_partition_to_for_txid(date2, 0, Some(424242))
        .expect("keep_rows=0 COPY segment-rollback shape (txid + start meta) must succeed");
    assert_eq!(live_ts_values(&part_root2), Vec::<i64>::new());

    // `truncate_partition_tail` mirrors the rule (#287).
    let (_dir3, table3, date3, part_root3) = make_gen_table("truncmissingtail");
    let gen1 = part_root3.join("gen-000001");
    fs::remove_file(gen1.join("px")).expect("remove px");
    table3.drop_writer_for_date(date3).expect("drop writer");
    let res = crate::partition::truncate_partition_tail(&part_root3, &table3.schema, 0);
    assert!(
        matches!(res, Err(Error::CorruptColumnFile(_))),
        "tail keep_rows=0 on a torn partition must fail loudly, got {res:?}"
    );
    assert_eq!(live_ts_values(&part_root3), vec![1, 2]);
    fs::write(part_root3.join(".seg-424243--px"), [0u8; 16]).expect("write complete segment");
    let res = crate::partition::truncate_partition_tail(&part_root3, &table3.schema, 0);
    assert!(
        matches!(res, Err(Error::CorruptColumnFile(_))),
        "tail: complete segment without a txid must not legitimize, got {res:?}"
    );
    assert_eq!(live_ts_values(&part_root3), vec![1, 2]);
    let cut = crate::partition::truncate_partition_tail_for_txid(
        &part_root3,
        &table3.schema,
        0,
        Some(424243),
    );
    assert!(
        matches!(cut, Err(Error::CorruptColumnFile(_))),
        "tail: segments without the --start meta must not legitimize, got {cut:?}"
    );
    assert_eq!(live_ts_values(&part_root3), vec![1, 2]);
    fs::write(part_root3.join(".seg-424243--start"), b"0").expect("write seg start meta");
    let cut = crate::partition::truncate_partition_tail_for_txid(
        &part_root3,
        &table3.schema,
        0,
        Some(424243),
    )
    .expect("tail keep_rows=0 COPY segment-rollback shape (txid + start meta) must succeed");
    assert_eq!(cut, 0);
    assert_eq!(live_ts_values(&part_root3), Vec::<i64>::new());
}

/// #434 reviewer case 3 through the real rollback path:
/// presync a watermark, cut the partition with the rollback
/// truncate (`truncate_partition_to_inner` — the inner behind
/// `truncate_partition_date_for_commit_record`, which the
/// replicated TxCommit rollback in `src/sql/tx.rs` calls),
/// then regrow with a product INSERT append to the recorded
/// length. The pre-fix length-only watermark covered again;
/// the cut's writer-epoch bump must invalidate it, so a
/// marker apply after this sequence syncs before publishing
/// its pointer (F7).
#[test]
fn presync_watermark_invalidated_by_rollback_truncate_and_append() {
    let _serial = writer_guard_test_serial();
    let (_dir, mut table, date, part_root) = make_gen_table("wmregrow");
    let layout = crate::partition::LayoutDesc::default();
    crate::partition::presync_live_partition(&part_root, &table.schema, "gen-000001", &layout, 2)
        .expect("presync");
    assert!(
        crate::partition::live_partition_covered(
            &part_root,
            &table.schema,
            "gen-000001",
            &layout,
            2,
        ),
        "recorded sync covers its apply"
    );
    table.truncate_partition_to(date, 1).expect("rollback cut");
    table
        .append(
            date,
            crate::types::Batch::new(vec![
                ColumnData::Timestamp(vec![99]),
                ColumnData::Float(vec![9.0]),
            ]),
        )
        .expect("regrow append");
    table.flush_buffers().expect("flush regrow");
    assert!(
        !crate::partition::live_partition_covered(
            &part_root,
            &table.schema,
            "gen-000001",
            &layout,
            2,
        ),
        "#434 case 3 (product path): truncate-then-regrow must not \
             resurrect coverage"
    );
}

// ---- #420/#428/#429 cut-SIGBUS reproductions (2026-12-25) ----
//
// A pinned snapshot mmaps a column at its pre-cut length (520
// rows = 4160 bytes = 2 pages for the 8-byte columns). Any cut
// that shortens the *same inode* to 512 rows (4096 bytes = 1
// page) strands the second mapped page: the next read of row
// 519 faults SIGBUS and kills the test process. The fix must
// cut copy-on-write (pinned keeps the old inode), propagate to
// every hardlinked name, and fail loudly — never in-place —
// when no copy/clone can be materialised (#429).

fn cut420_setup520() -> (Table, PathBuf, PathBuf, PathBuf, i64) {
    let (mut table, root) = test_table();
    let date = date_at(0);
    let base_ts = 1_767_225_600_000_000_000i64;
    for i in 0..520 {
        table
            .append_columns(date, batch(base_ts + i as i64, i as f64))
            .expect("append");
    }
    table.flush().expect("flush");
    let part_root = root.join(date.to_string()).join("t");
    let storage = crate::partition::resolve_storage_dir(&part_root);
    (table, root, part_root, storage, base_ts)
}

fn cut420_pin520(table: &Table, date: Date) -> crate::partition::Partition {
    let live = table.partition(date).expect("partition");
    live.pin_snapshot_state();
    let snap = live.snapshot_clone(520);
    assert_eq!(snap.timestamp_column("ts").expect("ts").len(), 520);
    snap
}

fn cut420_assert_pinned(snap: &crate::partition::Partition, base_ts: i64) {
    let got = snap.timestamp_column("ts").expect("ts after cut");
    assert_eq!(got.len(), 520, "pinned snapshot must survive the cut");
    assert_eq!(got[519], base_ts + 519, "pinned row 519 intact");
}

/// #420 (a): boot recovery torn-tail trim over a pinned
/// previous-incarnation snapshot. #397 Step 1c already routes
/// this loop through the COW helper for nlink==1 files, so this
/// case is expected to pass on the pre-fix tree too (evidence
/// for what 1c closed); the remaining #420 paths are below.
#[test]
fn cut420_recovery_pinned_survives() {
    let _serial = writer_guard_test_serial();
    let (table, root, part_root, storage, base_ts) = cut420_setup520();
    let date = date_at(0);
    let snap = cut420_pin520(&table, date);
    // Simulate the torn tail: px holds only 512 complete rows.
    let px = storage.join("px");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&px)
        .expect("open px")
        .set_len(4096)
        .expect("shorten px");
    let report =
        crate::partition::recover_partition_dir(&part_root, &table.schema).expect("recover");
    assert_eq!(report.row_count, 512, "recovery cuts to the common rows");
    assert_eq!(
        fs::metadata(storage.join("ts")).expect("ts meta").len(),
        4096,
        "live ts cut to 512 rows"
    );
    cut420_assert_pinned(&snap, base_ts);
    println!("cut420_recovery_pinned_survives N=1 pinned intact");
    let _ = fs::remove_dir_all(&root);
}

/// #420 (b): `Table::truncate_partition_to` (rollback cuts) must
/// not shorten a pinned column inode in place.
#[test]
fn cut420_table_truncate_pinned_survives() {
    let _serial = writer_guard_test_serial();
    let (table, root, _part_root, storage, base_ts) = cut420_setup520();
    let date = date_at(0);
    let snap = cut420_pin520(&table, date);
    table.truncate_partition_to(date, 512).expect("cut");
    assert_eq!(
        fs::metadata(storage.join("ts")).expect("ts meta").len(),
        4096,
        "live ts cut to 512 rows"
    );
    cut420_assert_pinned(&snap, base_ts);
    println!("cut420_table_truncate_pinned_survives N=1 pinned intact");
    let _ = fs::remove_dir_all(&root);
}

/// #420 (b): the by-path tail cut (`truncate_partition_tail`,
/// COPY journal roll-forward) must not shorten in place either.
#[test]
fn cut420_tail_truncate_pinned_survives() {
    let _serial = writer_guard_test_serial();
    let (table, root, part_root, storage, base_ts) = cut420_setup520();
    let date = date_at(0);
    let snap = cut420_pin520(&table, date);
    let kept = crate::partition::truncate_partition_tail(&part_root, &table.schema, 512)
        .expect("tail cut");
    assert_eq!(kept, 512);
    assert_eq!(
        fs::metadata(storage.join("ts")).expect("ts meta").len(),
        4096,
        "live ts cut to 512 rows"
    );
    cut420_assert_pinned(&snap, base_ts);
    println!("cut420_tail_truncate_pinned_survives N=1 pinned intact");
    let _ = fs::remove_dir_all(&root);
}

/// #428 + #420 (c): with every live column hardlinked into a
/// staged `gen-1`, the cut must (i) leave the pinned snapshot
/// intact, (ii) make the sibling see the cut (sibling length ==
/// live length), and (iii) not resurrect cut rows when recovery
/// later runs generation cleanup/adoption.
#[test]
fn cut420_hardlink_pinned_and_no_resurrection() {
    let _serial = writer_guard_test_serial();
    let (table, root, part_root, storage, base_ts) = cut420_setup520();
    let date = date_at(0);
    let snap = cut420_pin520(&table, date);
    let staged = part_root.join("gen-1");
    fs::create_dir_all(&staged).expect("staged dir");
    for def in &table.schema {
        fs::hard_link(storage.join(&def.name), staged.join(&def.name)).expect("hardlink");
    }
    table.truncate_partition_to(date, 512).expect("cut");
    let after = fs::metadata(storage.join("ts")).expect("ts meta").len();
    let sibling = fs::metadata(staged.join("ts")).expect("sibling meta").len();
    assert_eq!(after, 4096, "live ts cut to 512 rows");
    assert_eq!(sibling, after, "hardlinked sibling must see the cut");
    cut420_assert_pinned(&snap, base_ts);
    let report =
        crate::partition::recover_partition_dir(&part_root, &table.schema).expect("recover");
    assert_eq!(
        report.row_count, 512,
        "recovery must not resurrect the cut rows from gen-1"
    );
    println!("cut420_hardlink_pinned_and_no_resurrection N=1 sibling=after=4096 recovered=512");
    let _ = fs::remove_dir_all(&root);
}

/// #420 (c) small shape: hardlinked staged generation must not
/// resurrect rows cut by COW rename (the naive-COW regression:
/// live name detaches from the shared inode, adoption of the
/// still-full sibling brings the rows back).
#[test]
fn cut420_hardlink_cow_no_resurrection_small() {
    let _serial = writer_guard_test_serial();
    let (mut table, root) = test_table();
    let date = date_at(0);
    let base_ts = 1_767_225_600_000_000_000i64;
    for i in 0..4 {
        table
            .append_columns(date, batch(base_ts + i, (i + 1) as f64))
            .expect("append");
    }
    table.flush().expect("flush");
    let part_root = root.join(date.to_string()).join("t");
    let storage = crate::partition::resolve_storage_dir(&part_root);
    let staged = part_root.join("gen-1");
    fs::create_dir_all(&staged).expect("staged dir");
    for def in &table.schema {
        fs::hard_link(storage.join(&def.name), staged.join(&def.name)).expect("hardlink");
    }
    table.truncate_partition_to(date, 1).expect("cut");
    let report =
        crate::partition::recover_partition_dir(&part_root, &table.schema).expect("recover");
    assert_eq!(report.row_count, 1, "cut rows must stay cut after recovery");
    println!("cut420_hardlink_cow_no_resurrection_small N=1 recovered=1");
    let _ = fs::remove_dir_all(&root);
}

/// #429: when the COW copy/clone cannot be materialised (here:
/// the storage dir is unwritable, the same Err branch ENOSPC
/// takes), the cut must fail loudly with every live file
/// unchanged — never fall back to in-place `set_len`, which
/// strands the pinned snapshot (SIGBUS on the next read). On a
/// reflink-capable filesystem the clone needs no temp data
/// blocks but still needs a temp name; the assertions accept
/// either the loud error or a completed cut, and require the
/// pinned row intact either way.
#[test]
fn cut420_enospc_pinned_no_sigbus_loud() {
    let _serial = writer_guard_test_serial();
    let (table, root, _part_root, storage, base_ts) = cut420_setup520();
    let date = date_at(0);
    let snap = cut420_pin520(&table, date);
    use std::os::unix::fs::PermissionsExt as _;
    let perm = fs::metadata(&storage).expect("storage meta").permissions();
    fs::set_permissions(&storage, fs::Permissions::from_mode(0o555))
        .expect("make storage dir read-only");
    let cut = table.truncate_partition_to(date, 512);
    let ts_len = fs::metadata(storage.join("ts")).expect("ts meta").len();
    fs::set_permissions(&storage, perm).expect("restore storage dir perms");
    match &cut {
        Ok(()) => assert_eq!(ts_len, 4096, "completed cut must land at 512 rows"),
        Err(e) => assert_eq!(
            ts_len, 4160,
            "failed cut must leave ts unchanged (no in-place SIGBUS fallback): {e:?}"
        ),
    }
    cut420_assert_pinned(&snap, base_ts);
    println!(
        "cut420_enospc_pinned_no_sigbus_loud N=1 cut_ok={} ts_len={ts_len} pinned intact",
        cut.is_ok()
    );
    let _ = fs::remove_dir_all(&root);
}

/// #458 speed shape: with no pinned snapshot and `nlink == 1`,
/// the cut is in-place (same inode, main's O(1) metadata cost)
/// — the registry fast path, not a prefix copy. Fails on any
/// always-COW implementation (inode changes); passes on main
/// (where every cut is in-place) by design: this guards the
/// fast path, the pinned tests above guard the slow path.
#[test]
fn cut420_unpinned_cut_in_place_keeps_inode() {
    let _serial = writer_guard_test_serial();
    let (table, root, _part_root, storage, base_ts) = cut420_setup520();
    let date = date_at(0);
    use std::os::unix::fs::MetadataExt as _;
    let ts_path = storage.join("ts");
    let ino_before = fs::metadata(&ts_path).expect("ts meta").ino();
    table.truncate_partition_to(date, 512).expect("cut");
    let ino_after = fs::metadata(&ts_path).expect("ts meta").ino();
    assert_eq!(
        ino_after, ino_before,
        "unpinned singly-linked cut must stay in-place (#458 fast path)"
    );
    assert_eq!(
        fs::metadata(&ts_path).expect("ts meta").len(),
        4096,
        "live ts cut to 512 rows"
    );
    let live = table.partition(date).expect("partition");
    let got = live.timestamp_column("ts").expect("ts values");
    assert_eq!(got.len(), 512);
    assert_eq!(got[511], base_ts + 511);
    println!("cut420_unpinned_cut_in_place_keeps_inode N=1 ino={ino_before} len=4096");
    let _ = fs::remove_dir_all(&root);
}

/// #458 counterpart: with a snapshot pinned past the new end,
/// the registry must force the COW path (inode changes) and
/// the pinned row stays intact. On the pre-fix tree the inode
/// is unchanged (in-place) — the assertion fails cleanly
/// before any pinned read can SIGBUS.
#[test]
fn cut420_pinned_cut_cow_replaces_inode() {
    let _serial = writer_guard_test_serial();
    let (table, root, _part_root, storage, base_ts) = cut420_setup520();
    let date = date_at(0);
    let snap = cut420_pin520(&table, date);
    use std::os::unix::fs::MetadataExt as _;
    let ts_path = storage.join("ts");
    let ino_before = fs::metadata(&ts_path).expect("ts meta").ino();
    table.truncate_partition_to(date, 512).expect("cut");
    let ino_after = fs::metadata(&ts_path).expect("ts meta").ino();
    assert_ne!(
        ino_after, ino_before,
        "pinned cut must take the COW path (registry saw the pin)"
    );
    cut420_assert_pinned(&snap, base_ts);
    println!("cut420_pinned_cut_cow_replaces_inode N=1 ino {ino_before}->{ino_after}");
    let _ = fs::remove_dir_all(&root);
}

/// #287 round 3 (reviewer matrix N=4/N=5): complete segment
/// files of a STALE other txid, or of MIXED txids, beside a torn
/// live generation must be loud at BOTH truncate sites with the
/// live `ts` rows intact — round 2 accepted any txid per column
/// and silently cut `ts` to zero. Only the txid variant naming
/// the single owning txid, with its `--start` meta present and
/// a complete segment for every missing column, may cut.
#[test]
fn truncate_missing_column_other_and_mixed_txid_segments_is_loud() {
    let _serial = writer_guard_test_serial();
    // Three-column table (ts/px/qty), live gen holds only `ts`.
    let setup3 = |name: &str| {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("px", ColumnType::Float).expect("px"),
            ColumnDef::new("qty", ColumnType::Long).expect("qty"),
        ];
        let db = crate::Database::open(&root).expect("db");
        let mut table = db.create_table(name, schema).expect("table");
        let date = Date::new(2026, 1, 5).expect("date");
        table
            .append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![1, 2]),
                    ColumnData::Float(vec![1.0, 2.0]),
                    ColumnData::Long(vec![7, 8]),
                ]),
            )
            .expect("seed append");
        table.flush_buffers().expect("flush seed");
        let part_root = root.join("2026.01.05").join(name);
        let gen1 = part_root.join("gen-000001");
        fs::create_dir_all(&gen1).expect("gen1");
        for col in ["ts", "px", "qty"] {
            fs::rename(part_root.join(col), gen1.join(col)).expect("move col");
        }
        crate::partition::flip_current(&part_root, "gen-000001").expect("flip1");
        fs::remove_file(gen1.join("px")).expect("remove px");
        fs::remove_file(gen1.join("qty")).expect("remove qty");
        table.drop_writer_for_date(date).expect("drop writer");
        (dir, table, date, part_root)
    };
    let assert_loud_both = |table: &Table,
                            date: Date,
                            part_root: &Path,
                            schema: &[ColumnDef],
                            txid: Option<u64>,
                            what: &str| {
        let res = table.truncate_partition_to_for_txid(date, 0, txid);
        assert!(
            matches!(res, Err(Error::CorruptColumnFile(_))),
            "{what}: truncate_partition_to must be loud, got {res:?}"
        );
        let res = crate::partition::truncate_partition_tail_for_txid(part_root, schema, 0, txid);
        assert!(
            matches!(res, Err(Error::CorruptColumnFile(_))),
            "{what}: truncate_partition_tail must be loud, got {res:?}"
        );
        assert_eq!(
            live_ts_values(part_root),
            vec![1, 2],
            "{what}: live ts must be intact after a loud refusal"
        );
    };

    // N=4 stale_segment_other_txid: complete `.seg-700--px/qty`
    // from an unrelated earlier COPY beside torn live `ts`.
    {
        let (_dir, table, date, part_root) = setup3("truncstale700");
        fs::write(part_root.join(".seg-700--px"), [0u8; 16]).expect("seg px 700");
        fs::write(part_root.join(".seg-700--qty"), [0u8; 16]).expect("seg qty 700");
        // No txid, and txid 700 without its --start meta: loud.
        assert_loud_both(
            &table,
            date,
            &part_root,
            &table.schema,
            None,
            "stale700 no-txid",
        );
        assert_loud_both(
            &table,
            date,
            &part_root,
            &table.schema,
            Some(700),
            "stale700 no-start",
        );
        // Positive control: txid 700 WITH its start meta is the
        // real rollback shape and may cut.
        fs::write(part_root.join(".seg-700--start"), b"0").expect("seg start 700");
        table
            .truncate_partition_to_for_txid(date, 0, Some(700))
            .expect("stale700 with start meta + owning txid must succeed");
        assert_eq!(live_ts_values(&part_root), Vec::<i64>::new());
    }

    // N=5 mixed_txid_segments: px from 700, qty from 701. Neither
    // txid owns both columns, so even with both start metas
    // present every variant stays loud and `ts` survives.
    {
        let (_dir, table, date, part_root) = setup3("truncmixed700");
        fs::write(part_root.join(".seg-700--px"), [0u8; 16]).expect("seg px 700");
        fs::write(part_root.join(".seg-701--qty"), [0u8; 16]).expect("seg qty 701");
        fs::write(part_root.join(".seg-700--start"), b"0").expect("seg start 700");
        fs::write(part_root.join(".seg-701--start"), b"0").expect("seg start 701");
        assert_loud_both(
            &table,
            date,
            &part_root,
            &table.schema,
            None,
            "mixed no-txid",
        );
        assert_loud_both(
            &table,
            date,
            &part_root,
            &table.schema,
            Some(700),
            "mixed txid700 (no qty seg)",
        );
        assert_loud_both(
            &table,
            date,
            &part_root,
            &table.schema,
            Some(701),
            "mixed txid701 (no px seg)",
        );
    }
}

/// #287 round 4: on the replicated path the allocation evidence
/// is the commit record's recorded start, never a `--start` meta
/// file (none is written there). With NO meta file present: the
/// record variant naming the owning txid and its recorded start
/// (== keep_rows) may cut at both sites; a wrong recorded start,
/// a wrong txid, and the meta variant (no meta on disk) all stay
/// loud with live `ts` intact.
#[test]
fn truncate_missing_column_commit_record_proof() {
    let _serial = writer_guard_test_serial();
    let setup = |name: &str, txid: u64| {
        let (dir, table, date, part_root) = make_gen_table(name);
        fs::remove_file(part_root.join("gen-000001/px")).expect("remove px");
        fs::write(part_root.join(format!(".seg-{txid}--px")), [0u8; 16])
            .expect("write complete segment");
        table.drop_writer_for_date(date).expect("drop writer");
        (dir, table, date, part_root)
    };

    // Wrong recorded start (5 != keep_rows 0): loud, uncut.
    {
        let (_dir, table, date, part_root) = setup("truncrecordwrongstart", 424250);
        let res = table.truncate_partition_to_for_commit_record(date, 0, 424250, 5);
        assert!(
            matches!(res, Err(Error::CorruptColumnFile(_))),
            "record start != keep_rows must be loud, got {res:?}"
        );
        assert_eq!(live_ts_values(&part_root), vec![1, 2]);
        let cut = crate::partition::truncate_partition_tail_for_commit_record(
            &part_root,
            &table.schema,
            0,
            424250,
            5,
        );
        assert!(
            matches!(cut, Err(Error::CorruptColumnFile(_))),
            "tail: record start != keep_rows must be loud, got {cut:?}"
        );
        assert_eq!(live_ts_values(&part_root), vec![1, 2]);
    }

    // Wrong txid in the record proof (segments belong to 424251):
    // loud at both sites, uncut.
    {
        let (_dir, table, date, part_root) = setup("truncrecordwrongtxid", 424251);
        let res = table.truncate_partition_to_for_commit_record(date, 0, 424252, 0);
        assert!(
            matches!(res, Err(Error::CorruptColumnFile(_))),
            "record proof of another txid must be loud, got {res:?}"
        );
        assert_eq!(live_ts_values(&part_root), vec![1, 2]);
        let cut = crate::partition::truncate_partition_tail_for_commit_record(
            &part_root,
            &table.schema,
            0,
            424252,
            0,
        );
        assert!(
            matches!(cut, Err(Error::CorruptColumnFile(_))),
            "tail: record proof of another txid must be loud, got {cut:?}"
        );
        assert_eq!(live_ts_values(&part_root), vec![1, 2]);
    }

    // Owning txid + recorded start == keep_rows, and NO `--start`
    // meta anywhere: the replicated rollback shape may cut.
    {
        let (_dir, table, date, part_root) = setup("truncrecordok", 424253);
        assert!(
            !part_root.join(".seg-424253--start").exists(),
            "replicated shape must carry no start meta"
        );
        // The meta variant stays loud without a meta file (the
        // standalone evidence source is a different proof).
        let res = table.truncate_partition_to_for_txid(date, 0, Some(424253));
        assert!(
            matches!(res, Err(Error::CorruptColumnFile(_))),
            "meta variant without a meta file must be loud, got {res:?}"
        );
        assert_eq!(live_ts_values(&part_root), vec![1, 2]);
        table
            .truncate_partition_to_for_commit_record(date, 0, 424253, 0)
            .expect("record proof (owning txid, start == keep_rows) must succeed");
        assert_eq!(live_ts_values(&part_root), Vec::<i64>::new());
    }

    // Tail mirror of the positive record proof, again meta-free.
    {
        let (_dir, table, _date, part_root) = setup("truncrecordoktail", 424254);
        let cut = crate::partition::truncate_partition_tail_for_commit_record(
            &part_root,
            &table.schema,
            0,
            424254,
            0,
        )
        .expect("tail record proof must succeed");
        assert_eq!(cut, 0);
        assert_eq!(live_ts_values(&part_root), Vec::<i64>::new());
    }
}

/// The cached-writer physical count tracks every successful
/// batch (seeded at open, bumped per append) and agrees with
/// the on-disk metadata count; physical-count callers
/// (positional replication reserve/apply validation) rely on
/// it instead of statting the column files per statement.
#[test]
fn writer_row_count_tracks_appends() {
    let (mut table, root) = test_table();
    let date = date_at(0);
    let base_ts = 1_767_225_600_000_000_000i64;
    assert_eq!(table.writer_row_count(date), None, "no writer yet");
    table
        .append_columns(
            date,
            vec![
                ColumnData::Timestamp(vec![base_ts, base_ts + 1, base_ts + 2]),
                ColumnData::SymbolStr(vec![
                    Some("AAPL".to_string()),
                    Some("AAPL".to_string()),
                    Some("MSFT".to_string()),
                ]),
                ColumnData::Float(vec![1.0, 2.0, 3.0]),
                ColumnData::Long(vec![7, 8, 9]),
            ],
        )
        .expect("append 3");
    assert_eq!(table.writer_row_count(date), Some(3));
    table
        .append_columns(date, batch(base_ts + 3, 4.0))
        .expect("append 1 more");
    assert_eq!(table.writer_row_count(date), Some(4));
    assert_eq!(
        table.row_count(date).expect("metadata rc"),
        4,
        "writer count must agree with the column files"
    );
    let _ = fs::remove_dir_all(&root);
}

/// Rollback truncation drops the writer, so the cached count
/// cannot go stale across it: the count falls back to the
/// (truncated) files, and the next append reseeds from them.
#[test]
fn writer_row_count_dropped_by_truncate_and_close() {
    let (mut table, root) = test_table();
    let date = date_at(0);
    let base_ts = 1_767_225_600_000_000_000i64;
    for i in 0..3i64 {
        table
            .append_columns(date, batch(base_ts + i, 1.0))
            .expect("append");
    }
    assert_eq!(table.writer_row_count(date), Some(3));
    table.truncate_partition_to(date, 1).expect("truncate");
    assert_eq!(
        table.writer_row_count(date),
        None,
        "truncate drops the writer (and its count)"
    );
    assert_eq!(table.row_count(date).expect("rc after truncate"), 1);
    table
        .append_columns(date, batch(base_ts + 3, 2.0))
        .expect("reopen append");
    assert_eq!(
        table.writer_row_count(date),
        Some(2),
        "reopen reseeds from the truncated files"
    );
    // Close drops the writer too, and the cold-path fence
    // (no cached writer -> `.closed` stat) still refuses.
    table.close_partition(date).expect("close");
    assert_eq!(table.writer_row_count(date), None);
    assert!(table.is_closed(date), "closed partition reports closed");
    assert!(matches!(
        table.append_columns(date, batch(base_ts + 4, 3.0)),
        Err(Error::PartitionClosed(_))
    ));
    let _ = fs::remove_dir_all(&root);
}

/// `append_borrowed` (replication apply's no-clone path) must
/// land identical rows to the owned `append`: symbols interned
/// in first-seen order across borrowed-then-owned batches, the
/// source batch left untouched (still `SymbolStr`), and refused
/// batches (type mismatch, closed partition) writing nothing.
#[test]
fn append_borrowed_matches_owned_append_and_fences() {
    let (mut table, root) = test_table();
    let date = date_at(0);
    let base_ts = 1_767_225_600_000_000_000i64;
    let borrowed: Vec<ColumnData> = vec![
        ColumnData::Timestamp(vec![base_ts, base_ts + 1, base_ts + 2]),
        ColumnData::SymbolStr(vec![
            Some("MSFT".to_string()),
            Some("AAPL".to_string()),
            Some("MSFT".to_string()),
        ]),
        ColumnData::Float(vec![1.0, 2.0, 3.0]),
        ColumnData::Long(vec![7, 8, 9]),
    ];
    assert_eq!(
        table
            .append_borrowed(date, &borrowed)
            .expect("borrowed append"),
        3
    );
    assert!(
        matches!(borrowed[1], ColumnData::SymbolStr(_)),
        "borrowed append must not consume or mutate its source batch"
    );
    assert_eq!(table.writer_row_count(date), Some(3));
    // Owned append after borrowed: AAPL is already interned.
    table
        .append_columns(date, batch(base_ts + 3, 4.0))
        .expect("owned append");
    // Type mismatch (Float where LONG expected) is refused and
    // writes nothing.
    let bad: Vec<ColumnData> = vec![
        ColumnData::Timestamp(vec![base_ts + 4]),
        ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
        ColumnData::Float(vec![5.0]),
        ColumnData::Float(vec![5.0]),
    ];
    assert!(
        table.append_borrowed(date, &bad).is_err(),
        "type mismatch refused"
    );
    assert_eq!(
        table.writer_row_count(date),
        Some(4),
        "refusal wrote nothing"
    );
    table.flush().expect("flush");
    let part = table.partition(date).expect("partition");
    assert_eq!(
        part.symbol_column("sym").expect("sym"),
        &[0, 1, 0, 1],
        "first-seen order: MSFT=0, AAPL=1, then owned AAPL=1"
    );
    assert_eq!(part.long_column("qty").expect("qty"), &[7, 8, 9, 7]);
    assert_eq!(part.timestamp_column("ts").expect("ts")[3], base_ts + 3);
    assert_eq!(part.row_count().expect("rc"), 4);
    drop(part);
    // Regression: sealing through a `Partition` handle does NOT
    // drop this table's cached writer, yet later appends (owned
    // and borrowed) must still refuse via the `.closed` fence.
    let mut sealed = table.partition(date).expect("partition for seal");
    sealed.close().expect("partition-handle close");
    drop(sealed);
    assert!(table.is_closed(date), "partition-handle seal is visible");
    assert!(matches!(
        table.append_borrowed(date, &borrowed),
        Err(Error::PartitionClosed(_))
    ));
    assert!(matches!(
        table.append_columns(date, batch(base_ts + 9, 9.0)),
        Err(Error::PartitionClosed(_))
    ));
    // The closed fence also applies after `Table::close_partition`.
    table.close_partition(date).expect("close");
    assert!(matches!(
        table.append_borrowed(date, &borrowed),
        Err(Error::PartitionClosed(_))
    ));
    let _ = fs::remove_dir_all(&root);
}

/// A compressed live generation refuses writers even when its
/// `.closed` marker is lost (I7): appends and writer creation
/// fail with `PartitionClosed`, truncation fails loudly, and no
/// raw column file is created beside the `.cz` payloads.
#[test]
fn compressed_generation_fences_append_truncate_and_writer_creation() {
    let _serial = crate::compression::compress_test_lock();
    let (mut table, root) = test_table();
    let date = date_at(0);
    let base_ts = 1_767_225_600_000_000_000i64;
    for i in 0..2_000i64 {
        table
            .append_columns(date, batch(base_ts + i, 100.0 + (i % 50) as f64))
            .expect("append fixture row");
    }
    table.flush().expect("flush fixture");
    let part_path = table.partition_path(date).expect("partition_path");
    fs::write(part_path.join(".closed"), b"").expect("closed marker");
    let suite = crate::compress::SuiteConfig {
        min_bytes: 16,
        ..crate::compress::DEFAULT_SUITE
    };
    let outcome = crate::compression::compress_partition_dir(
        &part_path,
        &table.schema,
        &crate::compression::CompressOptions {
            suite,
            require_closed: true,
            publish_lock: None,
            expected_codec_crc: None,
        },
    )
    .expect("compress fixture");
    assert!(!outcome.already_compressed);
    assert_eq!(table.row_count(date).expect("compressed rc"), 2_000);

    // Lose the marker: the fence must not depend on it.
    fs::remove_file(part_path.join(".closed")).expect("remove closed marker");
    // The engine's compress path drops the partition writer before
    // publishing the compressed generation (the append fence in
    // `append` only pays the manifest check when no writer is
    // open); this test compressed the directory directly, so drop
    // the still-cached writer the same way before asserting.
    table.drop_writer_for_date(date).expect("drop writer");
    assert!(
        matches!(
            table.append_columns(date, batch(base_ts + 9_999, 1.0)),
            Err(Error::PartitionClosed(_))
        ),
        "append into a compressed generation must refuse"
    );
    assert!(
        matches!(
            table.ensure_partition_writer(date),
            Err(Error::PartitionClosed(_))
        ),
        "writer creation into a compressed generation must refuse"
    );
    assert!(
        matches!(
            table.truncate_partition_to(date, 1),
            Err(Error::Unsupported(_))
        ),
        "truncating a compressed generation must refuse loudly"
    );
    assert_eq!(table.row_count(date).expect("rc unchanged"), 2_000);
    let storage = resolve_storage_dir(&part_path);
    for def in &table.schema {
        if storage
            .join(crate::compress::cz_file_name(
                &crate::types::column_file_name(&def.name),
            ))
            .is_file()
        {
            assert!(
                !storage.join(&def.name).exists(),
                "no raw file may be created beside {}",
                def.name
            );
        }
    }
    let _ = fs::remove_dir_all(&root);
}

#[test]
fn ensure_partition_writer_creates_and_reuses() {
    let (table, root) = test_table();
    let date = date_at(3);
    table.ensure_partition_writer(date).expect("ensure");
    assert_eq!(table.open_writer_partition_count(), 1);
    table.ensure_partition_writer(date).expect("ensure again");
    assert_eq!(table.open_writer_partition_count(), 1);
    let _ = fs::remove_dir_all(&root);
}

/// #243 regression: syncing a dirty-evicted partition by path
/// (the statement-end `flush` every writer runs) must never
/// surface a raw ENOENT when the source tree is relocated/
/// deleted between path resolution and file open — the window a
/// MOVE finalization + source deletion opens. The sync pause
/// stops the flush exactly in that window; the test removes the
/// source tree (the mover's post-switch deletion) and releases
/// it. Pre-fix: `io error: No such file or directory`. Fixed:
/// a clear retryable tier error.
#[test]
fn dirty_sync_raced_by_source_deletion_never_raw_enoent() {
    let _pause_serial = crate::lock(&SYNC_PAUSE_TEST_LOCK);
    let n = TEST_SEQ.fetch_add(1, AtomicOrdering::SeqCst);
    let root = std::env::temp_dir().join(format!("esuyo-syncrace-test-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).expect("root");
    let warm = std::env::temp_dir().join(format!("esuyo-syncrace-warm-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&warm);
    fs::create_dir_all(&warm).expect("warm root");
    let warm_root = warm.clone();
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("sym"),
        ColumnDef::new("px", ColumnType::Float).expect("px"),
        ColumnDef::new("qty", ColumnType::Long).expect("qty"),
    ];
    let symbols = Arc::new(Mutex::new(SymbolDictionary::open(&root).expect("dict")));
    let mut table = Table::new(
        root.clone(),
        "syncrace".to_string(),
        schema,
        symbols,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(true)),
    );
    let registry =
        crate::tiering::TierRegistry::load(&root, &[("warm".to_string(), warm_root)], true)
            .expect("load registry");
    table.set_tiers(registry);
    let date = date_at(0);
    table
        .append_columns(date, batch(1_767_225_600_000_000_000, 1.0))
        .expect("append");
    // Drop + mark dirty-evicted (what the mover's buffer hook
    // does), so `flush` takes the by-path dirty sync.
    table.drop_writer_for_date(date).expect("drop writer");
    let table = Arc::new(table);

    arm_sync_pause_for("syncrace");
    let flusher = {
        let table = Arc::clone(&table);
        std::thread::spawn(move || table.flush())
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !sync_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "flush never reached the sync pause"
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    // Path resolved + storage dir confirmed, no file opened yet.
    // Remove the source tree: the deletion a real MOVE performs
    // after its placement switch.
    let src_dir = root.join(date.to_string());
    assert!(src_dir.is_dir(), "source tree must exist at the pause");
    fs::remove_dir_all(&src_dir).expect("simulate mover source deletion");
    release_sync_pause();

    let err = flusher
        .join()
        .expect("flusher thread")
        .expect_err("sync against a vanished partition must fail");
    let msg = err.to_string();
    assert!(
        !msg.contains("No such file or directory"),
        "flush must never surface a raw ENOENT from a racing MOVE: {msg}"
    );
    assert!(
        msg.contains("tier"),
        "flush failure must be a clear tier error: {msg}"
    );
    release_sync_pause();
    let _ = fs::remove_dir_all(&root);
    let _ = fs::remove_dir_all(&warm);
}

/// F-07: an ENOSPC-style failure mid-batch (column 3 of 4)
/// must roll every column back to the pre-batch length, so a
/// retry without reopening cannot produce misaligned rows.
#[test]
fn f07_mid_batch_write_failure_rolls_back_and_retry_aligns() {
    let (mut table, root) = test_table();
    let date = date_at(0);
    let base_ts = 1_767_225_600_000_000_000i64;
    table
        .append_columns(date, batch(base_ts, 1.0))
        .expect("append good batch 1");
    // Fail the third column write of the next batch.
    set_column_write_fault(2);
    let failed = table.append_columns(date, batch(base_ts + 100, 2.0));
    assert!(failed.is_err(), "mid-batch failure must propagate");
    // Retry a different good batch without reopening.
    table
        .append_columns(date, batch(base_ts + 200, 3.0))
        .expect("retry append");
    table.flush().expect("flush");
    let part = table.partition(date).expect("partition");
    assert_eq!(part.row_count().expect("rc"), 2, "only good batches remain");
    let ts = part.timestamp_column("ts").expect("ts");
    assert_eq!(ts[1], base_ts + 200, "row 1 ts must be the retry batch's");
    let px = part.float_column("px").expect("px");
    assert_eq!(px[1], 3.0, "row 1 px must align with the retry ts");
    let _ = fs::remove_dir_all(&root);
}

/// #381: ENOSPC at the flush *after* a successful `write_batch`
/// must still roll every column back to its PRE-batch length.
/// `write_batch` advances the tracked lengths before the flush,
/// so rolling back to the writer's current lengths (the pre-fix
/// behaviour) `set_len`-extends files whose bytes never landed
/// with zeros and tears the partition. File lengths after the
/// failed append must be byte-identical to the acked state, and
/// a retry must land aligned.
#[test]
fn flush_failure_after_write_batch_rolls_back_to_pre_batch_lengths() {
    let (mut table, root) = test_table();
    let date = date_at(0);
    let base_ts = 1_767_225_600_000_000_000i64;
    table
        .append_columns(date, batch(base_ts, 1.0))
        .expect("append good batch");
    table.flush().expect("flush");
    let part_dir = root.join(date.to_string()).join("t");
    let lens_before: Vec<u64> = ["ts", "sym", "px", "qty"]
        .iter()
        .map(|c| fs::metadata(part_dir.join(c)).expect("meta").len())
        .collect();
    set_flush_buffers_fault();
    let failed = table.append_columns(date, batch(base_ts + 100, 2.0));
    assert!(failed.is_err(), "flush failure must propagate");
    let lens_after: Vec<u64> = ["ts", "sym", "px", "qty"]
        .iter()
        .map(|c| fs::metadata(part_dir.join(c)).expect("meta").len())
        .collect();
    assert_eq!(
        lens_after, lens_before,
        "flush-failed append changed column lengths"
    );
    table
        .append_columns(date, batch(base_ts + 200, 3.0))
        .expect("retry append");
    table.flush().expect("flush");
    let part = table.partition(date).expect("partition");
    assert_eq!(part.row_count().expect("rc"), 2, "only acked + retry rows");
    let ts = part.timestamp_column("ts").expect("ts");
    assert_eq!(ts[1], base_ts + 200, "row 1 must be the retry batch's");
    let px = part.float_column("px").expect("px");
    assert_eq!(px[1], 3.0, "row 1 px must align with the retry ts");
    let _ = fs::remove_dir_all(&root);
}

/// #381: `truncate_partition_to` must validate the WHOLE cut
/// plan before the first `set_len`. A var blob torn shorter
/// than `offsets[keep_rows]` used to fail only after earlier
/// columns were already shortened — a half-cut partition. The
/// fixed tree refuses with nothing cut; the fixed column
/// lengths stay exactly as they were.
#[test]
fn truncate_refuses_torn_blob_without_half_cutting() {
    let n = TEST_SEQ.fetch_add(1, AtomicOrdering::SeqCst);
    let root = std::env::temp_dir().join(format!("esuyo-trunctorn-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).expect("root");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("v", ColumnType::Numeric).expect("v"),
    ];
    let symbols = Arc::new(Mutex::new(SymbolDictionary::open(&root).expect("dict")));
    let mut table = Table::new(
        root.clone(),
        "t".to_string(),
        schema,
        symbols,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(true)),
    );
    let date = date_at(0);
    let base_ts = 1_767_225_600_000_000_000i64;
    table
        .append_columns(
            date,
            vec![
                ColumnData::Timestamp(vec![base_ts, base_ts + 1]),
                ColumnData::NumericVar(vec![
                    Some(crate::Decimal::from_i64(11)),
                    Some(crate::Decimal::from_i64(22)),
                ]),
            ],
        )
        .expect("append var rows");
    table.flush().expect("flush");
    let part_dir = root.join(date.to_string()).join("t");
    // Simulate the torn blob: every blob byte lost.
    let blob_path = part_dir.join("v~var");
    OpenOptions::new()
        .write(true)
        .open(&blob_path)
        .expect("open blob")
        .set_len(0)
        .expect("tear blob");
    let ts_len_before = fs::metadata(part_dir.join("ts")).expect("meta").len();
    let off_len_before = fs::metadata(part_dir.join("v")).expect("meta").len();
    assert_eq!(ts_len_before, 16);
    assert_eq!(off_len_before, 24, "2 rows + 1 offset entry");
    let res = table.truncate_partition_to(date, 1);
    assert!(
        res.is_err(),
        "truncate below a torn blob must refuse (acked bytes lost)"
    );
    assert_eq!(
        fs::metadata(part_dir.join("ts")).expect("meta").len(),
        ts_len_before,
        "half-cut: ts shortened before the refusal"
    );
    assert_eq!(
        fs::metadata(part_dir.join("v")).expect("meta").len(),
        off_len_before,
        "half-cut: offsets shortened before the refusal"
    );
    let _ = fs::remove_dir_all(&root);
}

/// F-09: creating a new partition must surface a directory
/// sync failure instead of acking the first append as durable.
/// Issue #426: a retry with the fault still armed must fail
/// again — the first failure rolls the created chain back and
/// registers it unproven, so the retry re-attempts the parent
/// syncs instead of acking into leftover directories.
#[test]
fn f09_partition_creation_surfaces_dir_sync_failure() {
    let (mut table, root) = test_table();
    let date = date_at(0);
    let base_ts = 1_767_225_600_000_000_000i64;
    crate::partition::set_sync_dir_fault(true);
    let res = table.append_columns(date, batch(base_ts, 1.0));
    assert!(
        res.is_err(),
        "first append to a new partition must fail when creation dir syncs fail"
    );
    // #426: retry with the fault STILL armed must fail again.
    let res2 = table.append_columns(date, batch(base_ts, 1.0));
    crate::partition::set_sync_dir_fault(false);
    assert!(
        res2.is_err(),
        "retry with dir-sync fault armed must re-sync parents and fail, got {res2:?}"
    );
    table
        .append_columns(date, batch(base_ts, 1.0))
        .expect("append after disarm");
    assert_eq!(table.row_count(date).expect("rc"), 1);
    let _ = fs::remove_dir_all(&root);
}

/// Serializes the #250 layout-race tests: they share the
/// process-global layout-pause statics.
static LAYOUT_RACE_TEST_LOCK: Mutex<()> = Mutex::new(());

/// Two-tier table `t` (hot + warm) with 40 rows on 2026-12-11,
/// flushed and wrapped in an `Arc` (the shape of the #243-review
/// fault probes, now permanent).
fn layout_race_setup(
    cluster: bool,
) -> (
    PathBuf,
    PathBuf,
    Arc<crate::tiering::TierRegistry>,
    Arc<Table>,
    Date,
) {
    let n = TEST_SEQ.fetch_add(1, AtomicOrdering::SeqCst);
    let base = std::env::temp_dir().join(format!("esuyo-layoutrace-{}-{n}", std::process::id()));
    let _ = fs::remove_dir_all(&base);
    let hot = base.join("hot");
    let warm = base.join("warm");
    fs::create_dir_all(&hot).expect("hot root");
    fs::create_dir_all(&warm).expect("warm root");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("sym"),
        ColumnDef::new("px", ColumnType::Float).expect("px"),
        ColumnDef::new("qty", ColumnType::Long).expect("qty"),
    ];
    let symbols = Arc::new(Mutex::new(SymbolDictionary::open(&hot).expect("dict")));
    let mut table = Table::new(
        hot.clone(),
        "t".to_string(),
        schema,
        symbols,
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(true)),
    );
    if cluster {
        table
            .set_cluster_by(Some("sym".to_string()))
            .expect("cluster col");
    }
    let registry =
        crate::tiering::TierRegistry::load(&hot, &[("warm".to_string(), warm.clone())], true)
            .expect("load registry");
    table.set_tiers(Arc::clone(&registry));
    let date = Date::new(2026, 12, 11).expect("date");
    let sym = table.intern_symbol("S").expect("intern");
    let cols = vec![
        ColumnData::Timestamp(
            (0..40i64)
                .map(|i| 1_767_225_600_000_000_000 + i * 1_000_000)
                .collect(),
        ),
        ColumnData::Symbol(vec![sym; 40]),
        ColumnData::Float(vec![1.5; 40]),
        ColumnData::Long((0..40).collect()),
    ];
    table.append_columns(date, cols).expect("append 40");
    table.flush().expect("flush");
    (base, warm, registry, Arc::new(table), date)
}

/// Run `op` on its own thread, pause it immediately after it
/// resolves the partition path, run a real MOVE to warm while it
/// is paused, then release it. Returns (op result rendered by
/// the caller via the thread handle, move result) — implemented
/// as a closure driver used by the four race tests below.
fn run_paused_op_racing_move<R>(
    reg: &Arc<crate::tiering::TierRegistry>,
    date: Date,
    op_name: &str,
    op: impl FnOnce() -> R + Send + 'static,
) -> (R, crate::error::Result<crate::tiering::MoveOutcome>)
where
    R: Send + 'static,
{
    arm_layout_pause_for("t", op_name);
    let epoch_before = reg.epoch(date);
    let op_thread = std::thread::spawn(op);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !layout_pause_reached() {
        assert!(
            std::time::Instant::now() < deadline,
            "{op_name} never reached its layout pause"
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    let reg2 = Arc::clone(reg);
    let mover = std::thread::spawn(move || {
        reg2.move_date(date, "warm", crate::tiering::MoveOptions::default())
    });
    // Deterministic rendezvous: on the fixed tree the mover
    // reaches its finalization fence and queues on the layout
    // op's tier write guard (`move_wanted`); on the unfixed
    // tree it completes the move and flips the placement epoch.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while !reg.move_wanted_for_test(date) && reg.epoch(date) == epoch_before {
        assert!(
            std::time::Instant::now() < deadline,
            "MOVE never reached finalization nor switched placement"
        );
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    release_layout_pause();
    let op_result = op_thread.join().expect("op thread panicked");
    let move_result = mover.join().expect("mover thread panicked");
    (op_result, move_result)
}

/// #250: CLOSE paused after resolving the hot path, raced by a
/// real MOVE to warm. Fixed: the close holds the tier write
/// guard, the MOVE finalizes after it, and the `.closed` marker
/// lands in warm (exactly one tier). Pre-fix (review probe):
/// `Ok(())` with the marker + ghost dir in superseded hot.
#[test]
fn close_raced_by_real_move_lands_marker_in_landing_tier() {
    let _serial = crate::lock(&LAYOUT_RACE_TEST_LOCK);
    let (base, _warm_root, reg, table, date) = layout_race_setup(false);
    let t2 = Arc::clone(&table);
    let (close_res, move_res) =
        run_paused_op_racing_move(&reg, date, "close", move || t2.close_partition(date));
    let move_res = move_res.expect("MOVE must succeed after the guarded close");
    assert!(!move_res.already_there, "MOVE must really relocate");
    close_res.expect("close must succeed on the pre-move placement");
    let hot_dir = base.join("hot").join(date.to_string()).join("t");
    let warm_dir = base.join("warm").join(date.to_string()).join("t");
    assert!(
        warm_dir.join(".closed").exists(),
        "marker must land in warm"
    );
    assert!(
        !hot_dir.exists(),
        "no ghost partition in the superseded tier"
    );
    assert_eq!(table.row_count(date).expect("rows"), 40);
    let _ = fs::remove_dir_all(&base);
}

/// #250: COMPRESS prepare paused after resolving the hot path,
/// raced by a real MOVE. Fixed: prepare holds the guard, so it
/// succeeds against the still-live source and the MOVE then
/// relocates it whole. Pre-fix (review probe): `Unsupported(
/// "partition .../hot/... does not exist")` after the MOVE.
#[test]
fn prepare_compress_raced_by_real_move_succeeds_on_live_source() {
    let _serial = crate::lock(&LAYOUT_RACE_TEST_LOCK);
    let (base, _warm_root, reg, table, date) = layout_race_setup(false);
    table.close_partition(date).expect("close for compress");
    let t2 = Arc::clone(&table);
    let (prep_res, move_res) =
        run_paused_op_racing_move(&reg, date, "compress", move || t2.prepare_compress(date));
    move_res.expect("MOVE must succeed");
    let (root, _schema) = prep_res.expect("prepare_compress must succeed on the guarded source");
    assert_eq!(
        root,
        base.join("hot").join(date.to_string()).join("t"),
        "prepare resolved the pre-move source while fenced"
    );
    let hot_dir = base.join("hot").join(date.to_string()).join("t");
    let warm_dir = base.join("warm").join(date.to_string()).join("t");
    assert!(warm_dir.is_dir(), "partition must land in warm");
    assert!(
        !hot_dir.exists(),
        "no ghost partition in the superseded tier"
    );
    assert_eq!(table.row_count(date).expect("rows"), 40);
    let _ = fs::remove_dir_all(&base);
}

/// #250: SEAL paused after resolving the hot path, raced by a
/// real MOVE. Fixed: the seal publishes under the guard and the
/// MOVE catch-up mirrors the sealed generation into warm.
#[test]
fn seal_raced_by_real_move_lands_sealed_in_landing_tier() {
    let _serial = crate::lock(&LAYOUT_RACE_TEST_LOCK);
    let (base, _warm_root, reg, table, date) = layout_race_setup(true);
    let t2 = Arc::clone(&table);
    let (seal_res, move_res) =
        run_paused_op_racing_move(&reg, date, "seal", move || t2.seal_partition(date));
    move_res.expect("MOVE must succeed after the guarded seal");
    let outcome = seal_res.expect("seal must succeed on the guarded source");
    assert_eq!(outcome.rows, 40, "seal must rewrite the real 40 rows");
    let hot_dir = base.join("hot").join(date.to_string()).join("t");
    let warm_dir = base.join("warm").join(date.to_string()).join("t");
    assert!(warm_dir.is_dir(), "sealed partition must land in warm");
    assert!(
        !hot_dir.exists(),
        "no ghost partition in the superseded tier"
    );
    assert_eq!(table.row_count(date).expect("rows"), 40);
    let _ = fs::remove_dir_all(&base);
}

/// #250: VACUUM (whole synchronous op, whose prepare pauses
/// after resolving the hot path) raced by a real MOVE. Fixed:
/// the op holds the guard across prepare+build+publish and
/// succeeds; pre-fix it fails with the hot path gone.
#[test]
fn vacuum_raced_by_real_move_succeeds_on_live_source() {
    let _serial = crate::lock(&LAYOUT_RACE_TEST_LOCK);
    let (base, _warm_root, reg, table, date) = layout_race_setup(false);
    let t2 = Arc::clone(&table);
    let (vac_res, move_res) =
        run_paused_op_racing_move(&reg, date, "vacuum", move || t2.vacuum_partition(date));
    move_res.expect("MOVE must succeed");
    vac_res.expect("vacuum must succeed on the guarded source");
    let hot_dir = base.join("hot").join(date.to_string()).join("t");
    let warm_dir = base.join("warm").join(date.to_string()).join("t");
    assert!(warm_dir.is_dir(), "partition must land in warm");
    assert!(
        !hot_dir.exists(),
        "no ghost partition in the superseded tier"
    );
    assert_eq!(table.row_count(date).expect("rows"), 40);
    let _ = fs::remove_dir_all(&base);
}
