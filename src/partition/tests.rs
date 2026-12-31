use super::*;
use std::io::Write;

#[test]
fn manifest_staging_names_are_recognised() {
    // #416 A6: manifest-record staging orphans are staging for the
    // backup/snapshot walks; the published names are not.
    for name in [
        ".manifest.tmp-1234-0",
        ".manifest.tmp-42-17",
        "trades.durable.tmp-1234-0",
        "trades.durable.tmp-7-99",
    ] {
        assert!(is_checksums_staging_name(name), "{name} must be staging");
        assert!(is_manifest_staging_name(name), "{name} must be staging");
    }
    for name in [
        ".manifest",
        "trades.durable",
        ".manifest.tmp",
        ".manifest.tmp-abc",
        ".manifest.tmp-1",
        "trades.durable.tmp-x-y",
        "durable.tmp-1-2",
        // N6 (review-manifest-397-1a-r2): an empty table prefix
        // is not a real `<table>.durable` staging name.
        ".durable.tmp-1-2",
    ] {
        assert!(
            !is_manifest_staging_name(name),
            "{name} must not be manifest staging"
        );
    }
    // N5: the sweep's dead-pid fast path parses manifest staging
    // writer pids (and refuses the empty-prefix shape).
    assert_eq!(manifest_staging_pid(".manifest.tmp-4242-3"), Some(4242));
    assert_eq!(manifest_staging_pid("trades.durable.tmp-77-1"), Some(77));
    assert_eq!(manifest_staging_pid(".durable.tmp-77-1"), None);
    assert_eq!(manifest_staging_pid("trades.durable"), None);
    eprintln!("staging predicates: N=4 positive + N=7 negative + N=4 pid checks");
}

fn schema() -> Vec<ColumnDef> {
    vec![
        ColumnDef {
            name: "ts".to_string(),
            ty: ColumnType::Timestamp,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "sym".to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "px".to_string(),
            ty: ColumnType::Float,
            id: 0,
            default: None,
            typmod: -1,
        },
    ]
}

#[test]
fn text_var_dense_cache_degrades_on_inplace_growth() {
    // Round 3 (#226) fault test for the dense-cache key: after
    // the pair validated and dense ids were built, growing the
    // offsets/blob files in place under the same handle must
    // never serve the stale dense ids — the accessor degrades
    // to `dense: None` (span kernels) instead. Engine paths
    // refresh the catalog template on row-count/generation
    // changes first, so this is defence in depth for
    // direct-handle reads.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("t");
    fs::create_dir_all(&root).expect("mkdir");
    let schema = vec![
        ColumnDef {
            name: "ts".to_string(),
            ty: ColumnType::Timestamp,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "txt".to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: crate::types::SYMBOL_TEXT_TYPMOD,
        },
    ];
    assert!(schema[1].is_text_var_column());
    // Rows: lit "aa", ref(0,len 2), NULL, lit "bb".
    let mut blob: Vec<u8> = Vec::new();
    crate::types::text_var_encode(Some("aa"), &mut blob);
    crate::types::text_var_encode_ref(0, 2, &mut blob);
    let offsets: Vec<u64> = vec![0, 3, 12, 12, 15];
    assert_eq!(blob.len(), 12);
    crate::types::text_var_encode(Some("bb"), &mut blob);
    assert_eq!(blob.len(), 15);
    fs::write(root.join("txt~var"), &blob).expect("write blob");
    let off_bytes: Vec<u8> = offsets.iter().flat_map(|o| o.to_le_bytes()).collect();
    fs::write(root.join("txt"), &off_bytes).expect("write offsets");

    let part = Partition::new(
        root.clone(),
        Date::new(2026, 12, 11).expect("date"),
        "t".to_string(),
        schema,
    );
    let snap = part.snapshot_clone(4);
    let expect_dense_none = |p: &Partition, what: &str| match p.column("txt") {
        Ok(ColumnSlice::TextVar { dense: None, .. }) => {}
        other => panic!("{what}: expected dense None after growth, got {other:?}"),
    };
    match part.column("txt").expect("column") {
        ColumnSlice::TextVar {
            dense: Some(dense),
            blob: b,
            ..
        } => {
            assert_eq!(dense.ids, [0, 0, crate::types::TEXT_DENSE_NULL, 1]);
            assert_eq!(dense.dict, &[(0, 2), (12, 2)]);
            assert_eq!(dense.bytes_at(b, 1), Some(&b"bb"[..]));
            assert_eq!(dense.id_of(b, b"aa"), Some(0));
        }
        other => panic!("expected dense ids on first read, got {other:?}"),
    }
    // Grow both files in place (one appended literal row).
    let mut blob_file = fs::OpenOptions::new()
        .append(true)
        .open(root.join("txt~var"))
        .expect("open blob append");
    let mut rec: Vec<u8> = Vec::new();
    crate::types::text_var_encode(Some("cc"), &mut rec);
    blob_file.write_all(&rec).expect("append blob");
    drop(blob_file);
    let mut off_file = fs::OpenOptions::new()
        .append(true)
        .open(root.join("txt"))
        .expect("open offsets append");
    off_file
        .write_all(&18u64.to_le_bytes())
        .expect("append offset");
    drop(off_file);
    expect_dense_none(&part, "template handle");
    expect_dense_none(&snap, "snapshot clone sharing the cell");
}

/// #285: a same-length in-place rewrite of `txt~var` under a primed
/// cached pair must refuse loudly on the next read — not silently
/// decode the patched dictionary reference. N=6 cases: clean read,
/// valid in-place retarget to another exact literal (served), corrupt
/// in-place retarget to an interior `0x01` byte of a literal
/// (refused `CorruptColumnFile`), the same two retargets with mtime
/// restored afterwards (`cp -p` shape, round 2 — ctime separates
/// them), and a benign hard-link ctime move (served, dense degraded,
/// no false refusal). The valid-retarget cases are the controls
/// proving a stamp change alone does not false-refuse.
#[test]
fn text_var_cached_pair_revalidates_after_same_length_inplace_edit_285() {
    use std::io::{Seek, SeekFrom, Write as _};

    // Rows: lit "a\x01b" (interior 0x01 at blob offset 2), ref(0, 3),
    // lit "bb" (at blob offset 13).
    fn build() -> (tempfile::TempDir, Partition) {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        fs::create_dir_all(&root).expect("mkdir");
        let schema = vec![
            ColumnDef {
                name: "ts".to_string(),
                ty: ColumnType::Timestamp,
                id: 0,
                default: None,
                typmod: -1,
            },
            ColumnDef {
                name: "txt".to_string(),
                ty: ColumnType::Symbol,
                id: 0,
                default: None,
                typmod: crate::types::SYMBOL_TEXT_TYPMOD,
            },
        ];
        assert!(schema[1].is_text_var_column());
        let mut blob: Vec<u8> = Vec::new();
        crate::types::text_var_encode(Some("a\u{1}b"), &mut blob);
        crate::types::text_var_encode_ref(0, 3, &mut blob);
        crate::types::text_var_encode(Some("bb"), &mut blob);
        assert_eq!(blob.len(), 16);
        fs::write(root.join("txt~var"), &blob).expect("write blob");
        let offsets: Vec<u64> = vec![0, 4, 13, 16];
        let off_bytes: Vec<u8> = offsets.iter().flat_map(|o| o.to_le_bytes()).collect();
        fs::write(root.join("txt"), &off_bytes).expect("write offsets");
        let part = Partition::new(
            root,
            Date::new(2026, 12, 11).expect("date"),
            "t".to_string(),
            schema,
        );
        (dir, part)
    }

    fn decode_row1(part: &Partition) -> Result<Option<String>> {
        match part.column("txt")? {
            ColumnSlice::TextVar { offsets, blob, .. } => {
                let span = &blob[offsets[1] as usize..offsets[2] as usize];
                crate::types::text_var_decode_at(span, blob)
            }
            other => panic!("expected TextVar slice, got {other:?}"),
        }
    }

    fn patch_ref(part_root: &Path, target: u32, len: u32) {
        // Same-length in-place rewrite of the row-1 reference record
        // (blob offset 4: tag + target + len), seek-write like any
        // external writer; sleep first so mtime separates even on
        // coarse-timestamp filesystems.
        std::thread::sleep(std::time::Duration::from_millis(25));
        let path = part_root.join("txt~var");
        let mut f = fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("open blob for patch");
        f.seek(SeekFrom::Start(4 + 1)).expect("seek ref");
        f.write_all(&target.to_le_bytes()).expect("write target");
        f.write_all(&len.to_le_bytes()).expect("write len");
        f.sync_all().expect("sync patch");
    }

    // Case 0 (clean control): primed read decodes the reference.
    let (_dir, part) = build();
    assert_eq!(
        decode_row1(&part).expect("clean decode"),
        Some("a\u{1}b".to_string()),
        "case 0 clean control"
    );

    // Case 1 (valid edit): retarget the reference at the other exact
    // literal ("bb" at 13, len 2). The stamp moved, revalidation
    // passes, and the new exact value is served.
    let (_dir, part) = build();
    assert_eq!(
        decode_row1(&part).expect("prime read"),
        Some("a\u{1}b".to_string())
    );
    patch_ref(&part.path, 13, 2);
    assert_eq!(
        decode_row1(&part).expect("valid retarget must serve"),
        Some("bb".to_string()),
        "case 1 valid in-place retarget"
    );

    // Case 2 (corrupt edit, #285): retarget at the interior 0x01 byte
    // of the first literal (blob offset 2, len 1) — the live probe's
    // silent-'b' patch. The next read must refuse, not decode 'b'.
    let (_dir, part) = build();
    assert_eq!(
        decode_row1(&part).expect("prime read"),
        Some("a\u{1}b".to_string())
    );
    patch_ref(&part.path, 2, 1);
    match decode_row1(&part) {
        Err(Error::CorruptColumnFile(msg)) => {
            assert!(
                msg.contains("changed in place") || msg.contains("exact literal"),
                "case 2 refusal must name the in-place change: {msg}"
            );
        }
        other => panic!("case 2: expected CorruptColumnFile after in-place patch, got {other:?}"),
    }

    // Round 2 (reviewer blocker): same-length retarget with mtime
    // restored afterwards — the `cp -p` / `rsync --inplace -a` /
    // `utime` shape. mtime is back at the captured value, so only
    // ctime separates the rewrite; the kernel moves ctime on both
    // the write and the utime call, and no user-space call can
    // restore it. On the round-1 stamp this case decoded 'b'.
    fn patch_ref_restore_mtime(part_root: &Path, target: u32, len: u32) {
        use std::io::{Seek, SeekFrom, Write as _};
        std::thread::sleep(std::time::Duration::from_millis(25));
        let path = part_root.join("txt~var");
        let orig_mtime = fs::metadata(&path)
            .expect("stat blob")
            .modified()
            .expect("blob mtime");
        let mut f = fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .expect("open blob for patch");
        f.seek(SeekFrom::Start(4 + 1)).expect("seek ref");
        f.write_all(&target.to_le_bytes()).expect("write target");
        f.write_all(&len.to_le_bytes()).expect("write len");
        f.sync_all().expect("sync patch");
        f.set_times(std::fs::FileTimes::new().set_modified(orig_mtime))
            .expect("restore mtime");
    }

    // Case 3 (corrupt, mtime restored): must refuse via ctime.
    let (_dir, part) = build();
    assert_eq!(
        decode_row1(&part).expect("prime read"),
        Some("a\u{1}b".to_string())
    );
    patch_ref_restore_mtime(&part.path, 2, 1);
    match decode_row1(&part) {
        Err(Error::CorruptColumnFile(msg)) => {
            assert!(
                msg.contains("changed in place") || msg.contains("exact literal"),
                "case 3 refusal must name the in-place change: {msg}"
            );
        }
        other => {
            panic!("case 3: expected CorruptColumnFile after same-mtime patch, got {other:?}")
        }
    }

    // Case 4 (valid, mtime restored): exact-literal retarget served.
    let (_dir, part) = build();
    assert_eq!(
        decode_row1(&part).expect("prime read"),
        Some("a\u{1}b".to_string())
    );
    patch_ref_restore_mtime(&part.path, 13, 2);
    assert_eq!(
        decode_row1(&part).expect("valid same-mtime retarget must serve"),
        Some("bb".to_string()),
        "case 4 valid same-mtime retarget"
    );

    // Case 5 (benign ctime move): creating a hard link to the blob
    // moves ctime (link count) with bytes unchanged — the staging /
    // alter-build shape. Reads must serve (no false refusal), with
    // the dense cache degraded after the one revalidation, and keep
    // serving after the link is removed (another ctime move).
    let (_dir, part) = build();
    match part.column("txt").expect("prime read") {
        ColumnSlice::TextVar { dense: Some(_), .. } => {}
        other => panic!("case 5: expected dense ids on first read, got {other:?}"),
    }
    let link_path = part.path.join("txt~var.link");
    fs::hard_link(part.path.join("txt~var"), &link_path).expect("hard link blob");
    assert_eq!(
        decode_row1(&part).expect("read after hard link"),
        Some("a\u{1}b".to_string()),
        "case 5 hard-link ctime move must serve"
    );
    match part.column("txt").expect("read after hard link") {
        ColumnSlice::TextVar { dense: None, .. } => {}
        other => panic!("case 5: expected dense degraded after stamp move, got {other:?}"),
    }
    fs::remove_file(&link_path).expect("unlink blob link");
    assert_eq!(
        decode_row1(&part).expect("read after unlink"),
        Some("a\u{1}b".to_string()),
        "case 5 unlink ctime move must serve"
    );
    eprintln!("text_var_cached_pair_revalidates_after_same_length_inplace_edit_285: N=6 cases");
}

/// #458/#464/#470 registry protocol: the atomic check-and-mark,
/// the mapper-side conflict for a pin reaching past an in-flight
/// cut, and pin release when the last `Arc<PinnedMmap>` clone
/// drops (the mapping owns its pin). Keys are fake inodes no
/// real file maps (parallel tests cannot collide on them); the
/// mappings are real temp files so lengths/lifetimes are genuine.
#[cfg(unix)]
#[test]
fn mapping_registry_pin_conflict_protocol() {
    use std::io::Write as _;
    let dir = tempfile::tempdir().expect("tempdir");
    let make_map = |name: &str, len: usize| -> Mmap {
        let path = dir.path().join(name);
        let mut f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .expect("create");
        f.write_all(&vec![7u8; len]).expect("write");
        f.sync_all().expect("sync");
        unsafe { Mmap::map(&f) }.expect("map")
    };
    let key: MappingKey = (u64::MAX - 1, 424_242_423);
    assert!(!mapping_pinned_beyond(key, 4096), "no pins yet");
    assert_eq!(mapping_pin_count(key), 0, "no pins yet");
    assert!(
        try_begin_in_place_cut(key, 4096),
        "unpinned inode may begin an in-place cut"
    );
    assert!(
        pin_mapping(make_map("beyond1", 4160), key).is_none(),
        "pin reaching past the in-flight cut must conflict (mapper retries)"
    );
    let within = pin_mapping(make_map("within", 4096), key)
        .expect("pin at exactly the cut length must be allowed");
    end_in_place_cut(key);
    let beyond = pin_mapping(make_map("beyond", 4160), key)
        .expect("pin after the cut cleared must be allowed");
    assert_eq!(mapping_pin_count(key), 2, "both pins registered");
    assert!(
        mapping_pinned_beyond(key, 4096),
        "long pin registered -> next cut must COW"
    );
    assert!(
        !mapping_pinned_beyond(key, 4160),
        "pin at exactly len does not reach past len"
    );
    assert_eq!(within[0], 7, "pinned mapping is readable");
    // A held `Arc` clone beyond any cell keeps the pin live:
    // the count drops only when the last clone (`held`) drops.
    let held = Arc::new(beyond);
    let held_clone = Arc::clone(&held);
    drop(held);
    assert_eq!(mapping_pin_count(key), 2, "held clone keeps both pins");
    assert!(
        mapping_pinned_beyond(key, 4096),
        "held Arc clone keeps the pin live"
    );
    drop(held_clone);
    assert_eq!(
        mapping_pin_count(key),
        1,
        "only the within-length pin remains"
    );
    assert!(
        !mapping_pinned_beyond(key, 4096),
        "dropping the last long mapping releases its length"
    );
    assert!(
        mapping_pinned_beyond(key, 4095),
        "the remaining 4096 pin still reaches past 4095"
    );
    drop(within);
    assert_eq!(mapping_pin_count(key), 0, "key absent after the last drop");
    assert!(
        try_begin_in_place_cut(key, 4096),
        "unpinned inode may begin an in-place cut again"
    );
    end_in_place_cut(key);
    println!("mapping_registry_pin_conflict_protocol N=1 conflict+release ok");
}

/// #470 advice test 1: two pins of one (key, len) — dropping one
/// must leave the other protecting the length (a cut below it
/// still COWs); dropping both removes the key. This is the
/// mutation-sensitive check: an `unpin` that removed the whole
/// key would fail the count/cut assertions after the first drop.
#[cfg(unix)]
#[test]
fn mapping_registry_two_pins_same_len_unpin_one() {
    use std::io::Write as _;
    let dir = tempfile::tempdir().expect("tempdir");
    let make_map = |name: &str| -> Mmap {
        let path = dir.path().join(name);
        let mut f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .expect("create");
        f.write_all(&vec![1u8; 4096]).expect("write");
        f.sync_all().expect("sync");
        unsafe { Mmap::map(&f) }.expect("map")
    };
    let key: MappingKey = (u64::MAX - 2, 424_242_424);
    let a = pin_mapping(make_map("a"), key).expect("pin a");
    let b = pin_mapping(make_map("b"), key).expect("pin b");
    assert_eq!(mapping_pin_count(key), 2, "two pins of one (key, len)");
    drop(a);
    assert_eq!(
        mapping_pin_count(key),
        1,
        "one pin survives the other's drop"
    );
    assert!(
        mapping_pinned_beyond(key, 4095),
        "surviving pin still reaches past a cut to 4095"
    );
    assert!(
        !try_begin_in_place_cut(key, 4095),
        "in-place cut below the surviving pin must be refused (COW)"
    );
    drop(b);
    assert_eq!(mapping_pin_count(key), 0, "key absent after both drops");
    assert!(
        try_begin_in_place_cut(key, 4095),
        "no live pin -> in-place cut may begin"
    );
    end_in_place_cut(key);
    println!("mapping_registry_two_pins_same_len_unpin_one N=2 ok");
}

/// #470 advice test 2: two lengths on one key — the cut check
/// follows the largest live length, and unpinning the largest
/// re-exposes the next length down.
#[cfg(unix)]
#[test]
fn mapping_registry_cut_check_follows_largest_len() {
    use std::io::Write as _;
    let dir = tempfile::tempdir().expect("tempdir");
    let make_map = |name: &str, len: usize| -> Mmap {
        let path = dir.path().join(name);
        let mut f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .expect("create");
        f.write_all(&vec![2u8; len]).expect("write");
        f.sync_all().expect("sync");
        unsafe { Mmap::map(&f) }.expect("map")
    };
    let key: MappingKey = (u64::MAX - 3, 424_242_425);
    let small = pin_mapping(make_map("small", 4096), key).expect("pin small");
    let large = pin_mapping(make_map("large", 8192), key).expect("pin large");
    assert_eq!(mapping_pin_count(key), 2);
    assert!(
        !try_begin_in_place_cut(key, 4096),
        "largest live len (8192) governs: cut to 4096 refused"
    );
    assert!(
        !try_begin_in_place_cut(key, 5000),
        "largest live len (8192) governs: cut to 5000 refused"
    );
    assert!(
        try_begin_in_place_cut(key, 8192),
        "cut to exactly the largest len allowed"
    );
    end_in_place_cut(key);
    drop(large);
    assert_eq!(mapping_pin_count(key), 1);
    assert!(
        try_begin_in_place_cut(key, 4096),
        "after unpinning the largest, cut to the next len allowed"
    );
    end_in_place_cut(key);
    assert!(
        !try_begin_in_place_cut(key, 4095),
        "remaining pin still refuses a shorter cut"
    );
    drop(small);
    assert_eq!(mapping_pin_count(key), 0, "key absent after both drops");
    println!("mapping_registry_cut_check_follows_largest_len N=2 ok");
}

/// #470 advice test 3: threads mapping/dropping one real inode
/// while another thread runs the begin/end in-place-cut protocol
/// on the same key: no panic, no deadlock, every pinned mapping
/// readable (no SIGBUS-class torn view), registry empty at the end.
#[cfg(unix)]
#[test]
fn mapping_registry_concurrent_map_drop_and_cut() {
    use std::io::Write as _;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("col");
    {
        let mut f = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)
            .expect("create");
        f.write_all(&vec![9u8; 8192]).expect("write");
        f.sync_all().expect("sync");
    }
    let meta = fs::metadata(&path).expect("meta");
    let key = mapping_key(&meta);
    let desired = 4096u64;
    let mappers = 4usize;
    let iters = 250usize;
    let cut_cycles = 250usize;
    let bad = Arc::new(AtomicUsize::new(0));
    let ok = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for _ in 0..mappers {
        let path = path.clone();
        let bad = Arc::clone(&bad);
        let ok = Arc::clone(&ok);
        handles.push(std::thread::spawn(move || {
            for _ in 0..iters {
                let mut pinned = None;
                for _attempt in 0..1000 {
                    let file = File::open(&path).expect("open");
                    let meta = file.metadata().expect("fd meta");
                    let raw = unsafe { Mmap::map(&file) }.expect("map");
                    match pin_mapping(raw, mapping_key(&meta)) {
                        Some(p) => {
                            pinned = Some(p);
                            break;
                        }
                        None => continue,
                    }
                }
                match pinned {
                    Some(p) => {
                        let arc = Arc::new(p);
                        if arc.len() == 8192 && arc[0] == 9 && arc[8191] == 9 {
                            ok.fetch_add(1, Ordering::Relaxed);
                        } else {
                            bad.fetch_add(1, Ordering::Relaxed);
                        }
                        drop(arc);
                    }
                    None => {
                        bad.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }));
    }
    let bad_c = Arc::clone(&bad);
    handles.push(std::thread::spawn(move || {
        for _ in 0..cut_cycles {
            if try_begin_in_place_cut(key, desired) {
                end_in_place_cut(key);
            }
            std::thread::yield_now();
        }
        let _ = bad_c;
    }));
    for h in handles {
        h.join().expect("thread join (no deadlock/panic)");
    }
    let ok_n = ok.load(Ordering::Relaxed);
    let bad_n = bad.load(Ordering::Relaxed);
    assert_eq!(
        bad_n, 0,
        "every pinned mapping readable, none lost to a cut"
    );
    assert_eq!(ok_n, mappers * iters, "all mapper iterations completed");
    assert_eq!(
        mapping_pin_count(key),
        0,
        "registry empty for the inode at the end"
    );
    println!(
        "mapping_registry_concurrent_map_drop_and_cut N={} bad={} ok",
        mappers * iters + cut_cycles,
        bad_n
    );
}

/// #470 shape seed: write a table's own files directly through
/// `Table` (the review-probe seeding of rounds 1-3), so the
/// `Engine` opens disk-native partitions.
#[cfg(unix)]
fn pinreg_seed_table(
    root: &std::path::Path,
    name: &str,
    dates_n: usize,
    rows: usize,
    cols_n: usize,
) {
    let base_ts: i64 = 1_767_225_600_000_000_000;
    let schema: Vec<ColumnDef> =
        std::iter::once(ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"))
            .chain(
                (0..cols_n.saturating_sub(2))
                    .map(|i| ColumnDef::new(format!("c{i}"), ColumnType::Long).expect("long")),
            )
            .chain(std::iter::once(
                ColumnDef::new("px", ColumnType::Float).expect("px"),
            ))
            .collect();
    let symbols = Arc::new(Mutex::new(
        crate::symbol::SymbolDictionary::open(root).expect("dict"),
    ));
    let ro = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seal = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let mut table = crate::table::Table::new(
        root.to_path_buf(),
        name.to_string(),
        schema,
        symbols,
        ro,
        seal,
    );
    for d in 0..dates_n {
        let date = Date::new(2026, 12, 1 + d as u8).expect("date");
        let mut cols = Vec::with_capacity(cols_n);
        cols.push(crate::types::ColumnData::Timestamp(
            (0..rows)
                .map(|j| base_ts + (d * rows + j) as i64 * 1_000_000)
                .collect(),
        ));
        for k in 0..cols_n.saturating_sub(2) {
            cols.push(crate::types::ColumnData::Long(
                (0..rows).map(|j| (d * rows + j + k) as i64).collect(),
            ));
        }
        cols.push(crate::types::ColumnData::Float(
            (0..rows).map(|j| (d * rows + j) as f64).collect(),
        ));
        table.append_columns(date, cols).expect("append date");
    }
    table.flush().expect("flush");
}

/// `(dev, ino)` keys of every regular file under
/// `<root>/<date>/<table>/…` for `dates_n` December-2026 dates
/// (missing dirs contribute nothing; tier-warm roots pass too).
#[cfg(unix)]
fn pinreg_file_keys(
    root: &std::path::Path,
    table: &str,
    dates_n: usize,
    only_name: Option<&str>,
) -> Vec<MappingKey> {
    let mut keys = Vec::new();
    let mut stack: Vec<PathBuf> = (0..dates_n)
        .map(|d| root.join(format!("2026.12.{:02}", 1 + d)).join(table))
        .collect();
    while let Some(dir) = stack.pop() {
        let Ok(rd) = fs::read_dir(&dir) else { continue };
        for ent in rd.flatten() {
            let path = ent.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.is_file()
                && only_name.is_none_or(|n| path.file_name().is_some_and(|f| f == n))
            {
                if let Ok(meta) = fs::metadata(&path) {
                    keys.push(mapping_key(&meta));
                }
            }
        }
    }
    keys.sort_unstable();
    keys.dedup();
    keys
}

#[cfg(unix)]
fn pinreg_entries(keys: &[MappingKey]) -> usize {
    keys.iter().map(|k| mapping_pin_count(*k)).sum()
}

/// #470 advice test 4 (shapes): warm the cache through real SQL,
/// record the pinned file keys of `t`, run one maintenance
/// statement, and check by those keys (tests share the process,
/// so never by global counts) that entries never exceed the
/// live-mapping pins counted before the statement — and that
/// they reach zero once the engine (the last possible holder of
/// a cached template mapping) is dropped. A non-zero immediate
/// count would be a *live* mapping of a removed file held by a
/// cache, which the println records per shape. The terminal
/// DROP in the non-terminal shapes also exercises the composed
/// shape the round-3 review found leaking. Negative control:
/// on pristine main the pre-#470 registry has no such invariant
/// (dead weaks accumulate; see the harness evidence).
#[cfg(unix)]
#[test]
fn pinreg_shapes_entries_bounded_by_live_mappings() {
    let shapes = [
        "drop", "truncate", "replace", "tier", "vacuum", "compress", "dropcol",
    ];
    let mut total_tracked = 0usize;
    for shape in shapes {
        let root =
            std::env::temp_dir().join(format!("pinreg470-shape-{shape}-{}", std::process::id()));
        let warm_root =
            std::env::temp_dir().join(format!("pinreg470-warm-{shape}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&warm_root);
        fs::create_dir_all(&root).expect("root");
        fs::create_dir_all(&warm_root).expect("warm root");
        pinreg_seed_table(&root, "t", 3, 40, 6);
        pinreg_seed_table(&root, "keep", 1, 40, 3);
        let options = if shape == "tier" {
            crate::EngineOptions {
                tiers: vec![("warm".to_string(), warm_root.clone())],
                ..Default::default()
            }
        } else {
            crate::EngineOptions::default()
        };
        let engine = crate::Engine::open_with_options(&root, options).expect("engine open");
        let q = "SELECT count(*), sum(px) FROM t";
        let r = engine.execute(q).expect("seed query t");
        assert_eq!(
            r.as_rows().expect("rows").rows()[0][0],
            crate::sql::value::Value::Long(120)
        );
        let rk = engine
            .execute("SELECT count(*), sum(px) FROM keep")
            .expect("seed query keep");
        assert_eq!(
            rk.as_rows().expect("rows").rows()[0][0],
            crate::sql::value::Value::Long(40)
        );
        let t_keys = pinreg_file_keys(&root, "t", 3, None);
        let c0_keys = pinreg_file_keys(&root, "t", 3, Some("c0"));
        assert!(!c0_keys.is_empty(), "{shape}: c0 files must exist before");
        let pinned_keys: Vec<MappingKey> = t_keys
            .iter()
            .copied()
            .filter(|k| mapping_pin_count(*k) > 0)
            .collect();
        let sum_before = pinreg_entries(&pinned_keys);
        let c0_sum_before = pinreg_entries(&c0_keys);
        assert!(
            pinned_keys.len() >= 6,
            "{shape}: warm query must pin t files (got {})",
            pinned_keys.len()
        );
        assert!(
            c0_sum_before >= 3,
            "{shape}: c0 files pinned before (N={c0_sum_before})"
        );

        match shape {
            "drop" => {
                engine.execute("DROP TABLE t").expect("drop table");
            }
            "truncate" => {
                engine.execute("TRUNCATE TABLE t").expect("truncate table");
            }
            "replace" => {
                engine
                    .execute("CREATE OR REPLACE TABLE t (ts TIMESTAMP, px FLOAT)")
                    .expect("create or replace table");
            }
            "tier" => {
                for d in ["2026-12-01", "2026-12-02"] {
                    engine
                        .execute(&format!("MOVE PARTITION '{d}' TO TIER warm"))
                        .expect("move partition to warm");
                }
                engine.execute(q).expect("query after tier move");
                engine
                    .execute("DROP TABLE t")
                    .expect("drop after tier move");
            }
            "vacuum" => {
                engine
                    .execute("DELETE FROM t WHERE c0 = 0")
                    .expect("delete for vacuum");
                engine.execute("VACUUM TABLE t").expect("vacuum table");
                // Background vacuum may replace files asynchronously.
                for _ in 0..12 {
                    std::thread::sleep(std::time::Duration::from_millis(250));
                    engine.execute(q).expect("query while vacuum settles");
                }
                engine.execute("DROP TABLE t").expect("drop after vacuum");
            }
            "compress" => {
                engine
                    .execute("COMPRESS TABLE t FOR DATE '2026-12-01'")
                    .expect("compress date");
                engine.execute(q).expect("query after compress");
                engine.execute("DROP TABLE t").expect("drop after compress");
            }
            "dropcol" => {
                engine
                    .execute("ALTER TABLE t DROP COLUMN c0")
                    .expect("drop column");
                engine
                    .execute("DROP TABLE t")
                    .expect("drop after drop column");
            }
            other => panic!("unknown shape {other}"),
        }

        let tracked: &[MappingKey] = if shape == "dropcol" {
            &c0_keys
        } else {
            &pinned_keys
        };
        let sum_before_tracked = if shape == "dropcol" {
            c0_sum_before
        } else {
            sum_before
        };
        let immediate = pinreg_entries(tracked);
        println!(
                "PINREG470_SHAPE {shape} tracked_keys={} sum_before={} immediate_after_stmt={immediate}",
                tracked.len(),
                sum_before_tracked
            );
        total_tracked += tracked.len();
        assert!(
            immediate <= sum_before_tracked,
            "{shape}: entries {immediate} exceed live-mapping pins {sum_before_tracked} \
                 counted before the statement (leak beyond live mappings)"
        );
        drop(engine);
        // #674 (same class, observed in the gate r2 whole-lib run:
        // vacuum shape left 3 at a single sample after drop under
        // load ~15): poll to zero with a deadline instead of one
        // sample; a genuine leak never reaches zero.
        let reclaim_deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let mut after_engine_drop = pinreg_entries(tracked);
        while after_engine_drop > 0 && std::time::Instant::now() < reclaim_deadline {
            std::thread::sleep(std::time::Duration::from_millis(10));
            after_engine_drop = pinreg_entries(tracked);
        }
        println!("PINREG470_SHAPE {shape} after_engine_drop={after_engine_drop}");
        assert_eq!(
            after_engine_drop, 0,
            "{shape}: registry entries for removed/rewritten files survive with no live holder"
        );
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&warm_root);
    }
    assert!(total_tracked > 0, "shape test examined N operand keys");
    println!("pinreg_shapes_entries_bounded_by_live_mappings N={total_tracked} shapes=7 ok");
}

/// #470 advice test 4 (follower): a replicated DROP applied
/// through the real follower apply path; the dropped table's
/// keys must reach zero with no live holder, bounded by the
/// pre-drop live count immediately after apply.
#[cfg(unix)]
#[test]
fn pinreg_follower_apply_drop_reclaims_keys() {
    use crate::repl::log::scan_wal_dir_read_only;
    use crate::repl::{LogRecord, RecordKind, ReplConfig, ReplState, Role};
    let leader_root =
        std::env::temp_dir().join(format!("pinreg470-foll-leader-{}", std::process::id()));
    let follower_root =
        std::env::temp_dir().join(format!("pinreg470-foll-follower-{}", std::process::id()));
    let _ = fs::remove_dir_all(&leader_root);
    let _ = fs::remove_dir_all(&follower_root);
    fs::create_dir_all(&leader_root).expect("leader root");
    fs::create_dir_all(&follower_root).expect("follower root");
    let lstate = ReplState::new(
        leader_root.clone(),
        ReplConfig {
            node_id: "pinreg470-leader".to_string(),
            initial_role: Some(Role::Leader),
            ..Default::default()
        },
    )
    .expect("leader repl state");
    let _ = lstate.set_role(Role::Leader);
    let leader = crate::Engine::open_with_options(
        &leader_root,
        crate::EngineOptions {
            replication: Some(Arc::clone(&lstate)),
            ..Default::default()
        },
    )
    .expect("leader engine");
    leader
        .execute("CREATE TABLE t (ts TIMESTAMP, px FLOAT)")
        .expect("create t");
    leader
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.5), ('2026-12-12 10:00:00', 2.5)")
        .expect("insert t");
    leader
        .execute("SELECT count(*), sum(px) FROM t")
        .expect("leader select t");
    leader
        .execute("CREATE TABLE keep (ts TIMESTAMP, px FLOAT)")
        .expect("create keep");
    leader
        .execute("INSERT INTO keep VALUES ('2026-12-11 10:00:00', 3.5)")
        .expect("insert keep");
    leader.execute("DROP TABLE t").expect("leader drop t");
    drop(leader);
    let records = scan_wal_dir_read_only(&lstate.wal_dir()).expect("scan leader wal");
    let drop_idx = records
        .iter()
        .position(|r| matches!(r.kind, RecordKind::DropTable { ref name } if name == "t"))
        .unwrap_or_else(|| panic!("DropTable record missing ({} records)", records.len()));
    let fstate = ReplState::new(
        follower_root.clone(),
        ReplConfig {
            node_id: "pinreg470-follower".to_string(),
            initial_role: Some(Role::Replica),
            ..Default::default()
        },
    )
    .expect("follower repl state");
    let follower = crate::Engine::open_with_options(
        &follower_root,
        crate::EngineOptions {
            replication: Some(Arc::clone(&fstate)),
            ..Default::default()
        },
    )
    .expect("follower engine");
    for rec in &records[..drop_idx] {
        follower
            .apply_log_record(rec)
            .expect("apply preceding record");
    }
    let before_q = follower
        .execute("SELECT count(*), sum(px) FROM t")
        .expect("follower select t");
    assert_eq!(
        before_q.as_rows().expect("rows").rows()[0][0],
        crate::sql::value::Value::Long(2),
        "follower sees t rows before drop"
    );
    let t_keys = pinreg_file_keys(&follower_root, "t", 31, None);
    let pinned_keys: Vec<MappingKey> = t_keys
        .iter()
        .copied()
        .filter(|k| mapping_pin_count(*k) > 0)
        .collect();
    let sum_before = pinreg_entries(&pinned_keys);
    assert!(
        sum_before > 0,
        "follower must pin t before drop (N={sum_before})"
    );
    let drop_rec = LogRecord::new(
        records[drop_idx].seq,
        records[drop_idx].term,
        RecordKind::DropTable { name: "t".into() },
    );
    follower
        .apply_log_record(&drop_rec)
        .expect("apply DropTable on follower");
    let immediate = pinreg_entries(&pinned_keys);
    println!(
        "PINREG470_FOLLOWER pinned_keys={} sum_before={} immediate_after_apply={immediate}",
        pinned_keys.len(),
        sum_before
    );
    assert!(
        immediate <= sum_before,
        "follower entries exceed live pins after apply: {immediate} > {sum_before}"
    );
    drop(follower);
    // #674: dropping the engine does not release every cached
    // mapping synchronously — snapshots/background holders drop
    // their pins asynchronously, and under full-parallel load
    // that finishing work can land just after a single sample
    // (`left: 2, right: 0`). Poll on the real condition with a
    // deadline: the keys must reach zero with no live holder,
    // and a genuine leak never does.
    let reclaim_deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut remaining = pinreg_entries(&pinned_keys);
    while remaining > 0 && std::time::Instant::now() < reclaim_deadline {
        std::thread::sleep(std::time::Duration::from_millis(10));
        remaining = pinreg_entries(&pinned_keys);
    }
    assert_eq!(
        remaining, 0,
        "follower dropped-table keys survive with no live holder \
         (still {remaining} after a 30s reclaim poll, N={sum_before})"
    );
    println!("pinreg_follower_apply_drop_reclaims_keys N={sum_before} ok");
    let _ = fs::remove_dir_all(&leader_root);
    let _ = fs::remove_dir_all(&follower_root);
}

#[test]
fn snapshot_clone_gets_fresh_overlay_caches() {
    // A materialised patched column is O(rows) bytes. Sharing it
    // across snapshots retained one full image per past update txid;
    // each snapshot now owns its cache and frees it on drop.
    let dir = tempfile::tempdir().expect("tempdir");
    let mut part = Partition::new(
        dir.path().to_path_buf(),
        Date::new(2026, 12, 11).expect("date"),
        "t".to_string(),
        schema(),
    );
    crate::lock(&part.updated_cache).insert((7, 0, 16), Arc::new(vec![0u128; 1]));
    crate::lock(&part.updated_var_cache).insert((7, 0, 2), Arc::new((vec![0, 8], vec![])));
    assert_eq!(crate::lock(&part.updated_cache).len(), 1);

    let clone = part.snapshot_clone(10);
    assert!(
        crate::lock(&clone.updated_cache).is_empty(),
        "a new snapshot must not inherit stale full-column images"
    );
    assert!(crate::lock(&clone.updated_var_cache).is_empty());
    assert_eq!(
        crate::lock(&part.updated_cache).len(),
        1,
        "the template keeps its own cache until its overlay changes"
    );

    // Re-pinning a different overlay drops the template's stale
    // image too (defensive: no live borrow can exist under &mut).
    let pointer = UpdatedPointer {
        txid: 9,
        gen_name: "-".to_string(),
        layout: LayoutDesc::default(),
        snapshot_end: 10,
        patch_count: 0,
        file_len: 0,
        crc32c: 0,
        seq: 0,
    };
    let state = Arc::new(UpdatedState::from_validated(&pointer, Vec::new()));
    part.set_updated_state(Some(state));
    assert!(crate::lock(&part.updated_cache).is_empty());
    assert!(crate::lock(&part.updated_var_cache).is_empty());
}

fn var_schema() -> Vec<ColumnDef> {
    vec![
        ColumnDef {
            name: "ts".to_string(),
            ty: ColumnType::Timestamp,
            id: 0,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "n".to_string(),
            ty: ColumnType::Numeric,
            id: 0,
            default: None,
            typmod: -1, // unconstrained -> variable tier
        },
    ]
}

fn write_var_pair(dir: &std::path::Path, name: &str, values: &[Option<i64>]) {
    let mut offsets = Vec::new();
    let mut blob = Vec::new();
    offsets.extend_from_slice(&0u64.to_le_bytes());
    for v in values {
        if let Some(x) = v {
            blob.extend_from_slice(&crate::Decimal::from_i64(*x).to_var_blob());
        }
        offsets.extend_from_slice(&(blob.len() as u64).to_le_bytes());
    }
    fs::write(dir.join(name), &offsets).expect("write offsets");
    fs::write(
        dir.join(crate::types::var_blob_file_name(
            &crate::types::column_file_name(name),
        )),
        &blob,
    )
    .expect("write blob");
}

/// A torn blob tail (bytes past the final committed offset) must
/// be trimmed by recovery, and the surviving rows must still read
/// back with NULL preserved as a zero-length span (design §5.4).
#[test]
fn numeric_var_recovery_trims_torn_blob_and_reads() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_file(dir.path(), "ts", 2 * 8);
    write_var_pair(dir.path(), "n", &[Some(7), None]);
    let blob_name = crate::types::var_blob_file_name(&crate::types::column_file_name("n"));
    let mut blob = fs::read(dir.path().join(&blob_name)).expect("read blob");
    blob.extend_from_slice(&crate::Decimal::from_i64(999).to_var_blob());
    fs::write(dir.path().join(&blob_name), &blob).expect("write torn blob");

    let report = recover_partition_dir(dir.path(), &var_schema()).expect("recover");
    assert_eq!(report.row_count, 2);

    let blob = fs::read(dir.path().join(&blob_name)).expect("read trimmed blob");
    let offsets = fs::read(dir.path().join("n")).expect("read offsets");
    let end = u64::from_le_bytes(offsets[16..24].try_into().unwrap()) as usize;
    assert_eq!(blob.len(), end, "blob must be trimmed to offsets[2]");

    let part = Partition::new(
        dir.path().to_path_buf(),
        Date::new(2026, 12, 11).expect("date"),
        "trades".to_string(),
        var_schema(),
    );
    assert_eq!(part.row_count().expect("row count"), 2);
    match part.column("n").expect("column") {
        ColumnSlice::NumericVar { offsets, blob } => {
            assert_eq!(offsets.len(), 3);
            assert_eq!(offsets[1], offsets[2], "row 1 must be NULL");
            assert_eq!(
                crate::Decimal::from_var_blob(&blob[offsets[0] as usize..offsets[1] as usize])
                    .expect("decode")
                    .to_display_string(),
                "7"
            );
        }
        other => panic!("expected numeric-var slice, got {other:?}"),
    }
}

/// An offsets entry pointing past the blob is corruption and must
/// surface as an error, never an out-of-bounds panic.
#[test]
fn numeric_var_read_rejects_out_of_range_offset() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_file(dir.path(), "ts", 2 * 8);
    fs::write(dir.path().join("n"), 0u64.to_le_bytes()).expect("offset[0]");
    let mut offs = 0u64.to_le_bytes().to_vec();
    offs.extend_from_slice(&100u64.to_le_bytes());
    offs.extend_from_slice(&100u64.to_le_bytes());
    fs::write(dir.path().join("n"), &offs).expect("offsets");
    fs::write(
        dir.path().join(crate::types::var_blob_file_name(
            &crate::types::column_file_name("n"),
        )),
        b"",
    )
    .expect("empty blob");
    let part = Partition::new(
        dir.path().to_path_buf(),
        Date::new(2026, 12, 11).expect("date"),
        "trades".to_string(),
        var_schema(),
    );
    assert!(
        matches!(part.column("n"), Err(Error::CorruptColumnFile(_))),
        "out-of-range offset must error"
    );
}

/// NULL is a zero-length span, so a corrupt/torn record inside a
/// non-empty span must be an error: if decode failures were
/// swallowed as `None` the value would silently become NULL and a
/// torn write would look like legitimate data (design §5.4).
#[test]
fn numeric_var_corrupt_record_must_not_read_as_null() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_file(dir.path(), "ts", 8);
    // One row claiming a 12-byte finite record, but the blob holds
    // zero bytes (kind 0 = reserved, never written by `to_var_blob`).
    let mut offs = 0u64.to_le_bytes().to_vec();
    offs.extend_from_slice(&12u64.to_le_bytes());
    fs::write(dir.path().join("n"), &offs).expect("offsets");
    fs::write(
        dir.path().join(crate::types::var_blob_file_name(
            &crate::types::column_file_name("n"),
        )),
        [0u8; 12],
    )
    .expect("blob");
    let part = Partition::new(
        dir.path().to_path_buf(),
        Date::new(2026, 12, 11).expect("date"),
        "trades".to_string(),
        var_schema(),
    );
    match part.column("n") {
        Err(Error::CorruptColumnFile(_)) => {}
        Ok(slice) => panic!("corrupt record silently read as NULL: {slice:?}"),
        other => panic!("expected CorruptColumnFile, got {other:?}"),
    }
}

/// Corrupt offsets must be reported, never panic or perform an
/// out-of-bounds read: descending spans, offsets beyond the blob
/// and absurd (`u64::MAX`) offsets are all corruption.
#[test]
fn numeric_var_read_rejects_descending_and_huge_offsets() {
    for offsets in [
        vec![0u64, 20, 10],   // non-monotonic
        vec![0u64, u64::MAX], // beyond any blob
        vec![9u64, 10],       // offsets[0] must be 0
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        write_file(dir.path(), "ts", 8);
        let mut raw = Vec::new();
        for off in &offsets {
            raw.extend_from_slice(&off.to_le_bytes());
        }
        fs::write(dir.path().join("n"), &raw).expect("offsets");
        fs::write(
            dir.path().join(crate::types::var_blob_file_name(
                &crate::types::column_file_name("n"),
            )),
            vec![1u8; 20],
        )
        .expect("blob");
        let part = Partition::new(
            dir.path().to_path_buf(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            var_schema(),
        );
        assert!(
            matches!(part.column("n"), Err(Error::CorruptColumnFile(_))),
            "offsets {offsets:?} must error"
        );
    }
}

/// `var_blob_len_at` is the DELETE/rollback truncation primitive:
/// asking for a row past the offsets file must fail cleanly.
#[test]
fn var_blob_len_at_rejects_missing_offset_entry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let offsets = dir.path().join("n");
    let blob = dir.path().join(crate::types::var_blob_file_name(
        &crate::types::column_file_name("n"),
    ));
    fs::write(&offsets, 0u64.to_le_bytes()).expect("offsets");
    fs::write(&blob, b"").expect("blob");
    assert!(
        matches!(
            var_blob_len_at(&offsets, &blob, 1),
            Err(Error::CorruptColumnFile(_))
        ),
        "missing offset entry must error"
    );
}

fn write_file(dir: &std::path::Path, name: &str, bytes: usize) {
    fs::write(dir.join(name), vec![0u8; bytes]).expect("write column file");
}

fn append_bytes(dir: &std::path::Path, name: &str, bytes: usize) {
    let mut f = OpenOptions::new()
        .append(true)
        .open(dir.join(name))
        .expect("open column file");
    f.write_all(&vec![0u8; bytes]).expect("append column bytes");
}

/// Regression (Phase 7e `consistent_reads_during_apply` flake):
/// a row-count read racing a column-by-column flush observed
/// torn lengths (`sym` at 7 rows, `ts` still at 6) and errored.
/// `row_count` must retry until the flush lands instead.
#[test]
fn row_count_retries_transient_torn_lengths() {
    let dir = tempfile::tempdir().expect("tempdir");
    // ts and px flushed 6 rows; sym already flushed its 7th.
    write_file(dir.path(), "ts", 6 * 8);
    write_file(dir.path(), "sym", 7 * 4);
    write_file(dir.path(), "px", 6 * 8);
    let healed = dir.path().to_path_buf();
    let healer = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(50));
        append_bytes(&healed, "ts", 8);
        append_bytes(&healed, "px", 8);
    });
    let part = Partition::new(
        dir.path().to_path_buf(),
        Date::new(2026, 12, 11).expect("date"),
        "trades".to_string(),
        schema(),
    );
    assert_eq!(part.row_count().expect("row_count after flush"), 7);
    healer.join().expect("healer thread");
}

/// Soak2 regression: a reader racing a column-by-column buffered
/// flush must NEVER see `corrupt column file`. `live_row_count`
/// (the scan-snapshot path, capped at the published watermark by
/// callers) returns the complete-row minimum instead of erroring,
/// while the exact `row_count` below still errors on a persistent
/// mismatch — the torn tail stays observable to recovery.
#[test]
fn live_row_count_uses_complete_rows_during_torn_flush() {
    let dir = tempfile::tempdir().expect("tempdir");
    // ts and px flushed 6 rows; sym already flushed its 7th.
    write_file(dir.path(), "ts", 6 * 8);
    write_file(dir.path(), "sym", 7 * 4);
    write_file(dir.path(), "px", 6 * 8);
    let part = Partition::new(
        dir.path().to_path_buf(),
        Date::new(2026, 12, 11).expect("date"),
        "trades".to_string(),
        schema(),
    );
    assert_eq!(
        part.live_row_count().expect("live count during torn flush"),
        6,
        "reader count must be the complete-row minimum, never an error"
    );
    // And once the flush lands the live count sees all 7 rows.
    append_bytes(dir.path(), "ts", 8);
    append_bytes(dir.path(), "px", 8);
    assert_eq!(part.live_row_count().expect("live count after flush"), 7);
}

/// A persistent length mismatch is real corruption and must
/// still error (after the retry deadline), not hang or pass.
#[test]
fn row_count_persistent_mismatch_errors() {
    let dir = tempfile::tempdir().expect("tempdir");
    write_file(dir.path(), "ts", 6 * 8);
    write_file(dir.path(), "sym", 7 * 4);
    write_file(dir.path(), "px", 6 * 8);
    let part = Partition::new(
        dir.path().to_path_buf(),
        Date::new(2026, 12, 11).expect("date"),
        "trades".to_string(),
        schema(),
    );
    assert!(
        matches!(part.row_count(), Err(Error::CorruptColumnFile(_))),
        "persistent mismatch must error"
    );
}

/// Regression (mg70, #382 follow-up 10): a metadata row count whose
/// handle resolved the pre-publish generation must not read 0 after a
/// background seal publish flips `CURRENT` and deletes the superseded
/// generation's files. Positional replication apply probes the live
/// physical count on every Append; a stale-generation probe read
/// `rows=0` and fail-stopped a valid replay with a spurious
/// `start_row ahead of current rows=0` LogGap.
#[test]
fn row_count_reresolves_generation_after_publish_deletes_source() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    // 3 rows in the legacy (generation-0) root files.
    write_file(&root, "ts", 3 * 8);
    write_file(&root, "sym", 3 * 4);
    write_file(&root, "px", 3 * 8);

    // Handle resolved BEFORE the publish: storage_dir == root.
    let part = Partition::new(
        root.clone(),
        Date::new(2026, 12, 11).expect("date"),
        "trades".to_string(),
        schema(),
    );
    assert_eq!(part.storage_dir(), root.as_path());
    assert_eq!(part.row_count().expect("pre-publish count"), 3);

    // Background publish: complete gen-000001 with the same rows,
    // flip CURRENT, delete the superseded root column files.
    let gen = root.join("gen-000001");
    fs::create_dir_all(&gen).expect("gen dir");
    write_file(&gen, "ts", 3 * 8);
    write_file(&gen, "sym", 3 * 4);
    write_file(&gen, "px", 3 * 8);
    fs::write(root.join(CURRENT_FILE), "gen-000001\n").expect("flip CURRENT");
    for def in schema() {
        fs::remove_file(root.join(&def.name)).expect("delete superseded column file");
    }

    // The stale-resolved handle must count the LIVE generation, not
    // the deleted one (all-missing would read as a never-written 0).
    assert_eq!(
        part.row_count().expect("post-publish count"),
        3,
        "row_count must re-resolve CURRENT after a publish superseded its generation"
    );

    // Edge: a genuinely never-written partition still counts 0.
    let empty = tempfile::tempdir().expect("tempdir");
    let empty_part = Partition::new(
        empty.path().to_path_buf(),
        Date::new(2026, 12, 11).expect("date"),
        "trades".to_string(),
        schema(),
    );
    assert_eq!(empty_part.row_count().expect("empty count"), 0);
}

/// Review 16 / #558: under continuous publish churn — flip
/// `CURRENT` to a fresh complete generation, then delete the
/// superseded one — a healthy busy partition must keep returning
/// its count: never an error from the generation fence and never
/// a spurious 0. The first fence shape spun to its deadline and
/// errored `CorruptColumnFile("generation changed repeatedly...")`
/// under exactly this churn; the cost-shaped fence probes the
/// live generation with bounded backoff instead (and probes the
/// opened generation first, at main's cost, when nothing moved).
#[test]
fn row_count_returns_count_under_generation_churn() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let gen1 = root.join(generation_name(1));
    fs::create_dir_all(&gen1).expect("gen1 dir");
    write_file(&gen1, "ts", 3 * 8);
    write_file(&gen1, "sym", 3 * 4);
    write_file(&gen1, "px", 3 * 8);
    fs::write(root.join(CURRENT_FILE), "gen-000001\n").expect("CURRENT=gen1");

    let part = Partition::new(
        root.clone(),
        Date::new(2026, 12, 11).expect("date"),
        "trades".to_string(),
        schema(),
    );
    assert_eq!(part.row_count().expect("pre-churn count"), 3);

    // Flipper: publish-shaped churn between two generation dirs
    // (bounded — a monotonic-name flipper accumulates a dir per
    // flip and exhausts the tempdir under suite load): write the
    // inactive generation complete, flip CURRENT to it, delete the
    // superseded generation's files. Content is identical (3 rows)
    // in both, so the equal-name ABA a ping-pong allows is benign.
    let stop = Arc::new(AtomicBool::new(false));
    let flips = Arc::new(AtomicUsize::new(0));
    let (froot, fstop, fflips) = (root.clone(), Arc::clone(&stop), Arc::clone(&flips));
    let flipper = std::thread::spawn(move || {
        let mut live = 1u64;
        while !fstop.load(Ordering::Relaxed) {
            let next = if live == 1 { 2 } else { 1 };
            let newgen = froot.join(generation_name(next));
            fs::create_dir_all(&newgen).expect("gen dir");
            write_file(&newgen, "ts", 3 * 8);
            write_file(&newgen, "sym", 3 * 4);
            write_file(&newgen, "px", 3 * 8);
            let tmp = froot.join("CURRENT.tmp");
            fs::write(&tmp, format!("{}\n", generation_name(next))).expect("CURRENT tmp");
            fs::rename(&tmp, froot.join(CURRENT_FILE)).expect("flip CURRENT");
            fflips.fetch_add(1, Ordering::Relaxed);
            for def in schema() {
                let _ = fs::remove_file(froot.join(generation_name(live)).join(&def.name));
            }
            live = next;
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    });

    // Probe until the churn has demonstrably overlapped the counts
    // (bounded so a broken flipper fails the flips assert below
    // instead of hanging the test).
    let mut counts = 0usize;
    while counts < 200 || flips.load(Ordering::Relaxed) < 10 {
        let n = part
            .row_count()
            .expect("busy partition must return a count, not an error");
        if n != 3 {
            stop.store(true, Ordering::Relaxed);
            let _ = flipper.join();
            let mut dump = format!(
                "wrong count {n} at iteration {counts}; CURRENT={:?}\n",
                fs::read_to_string(root.join(CURRENT_FILE))
            );
            for entry in fs::read_dir(&root).expect("root listing") {
                let p = entry.expect("entry").path();
                if p.is_dir() {
                    let sizes: Vec<String> = schema()
                        .iter()
                        .map(|d| {
                            format!(
                                "{}={:?}",
                                d.name,
                                fs::metadata(p.join(&d.name)).map(|m| m.len())
                            )
                        })
                        .collect();
                    dump.push_str(&format!("{}: {}\n", p.display(), sizes.join(" ")));
                }
            }
            panic!("count under publish churn (iteration {counts}):\n{dump}");
        }
        counts += 1;
        assert!(counts <= 10_000, "churn probe loop did not converge");
    }
    stop.store(true, Ordering::Relaxed);
    flipper.join().expect("flipper thread");
    assert!(
        flips.load(Ordering::Relaxed) >= 10,
        "flipper only made {} flips — churn not exercised",
        flips.load(Ordering::Relaxed)
    );
    eprintln!(
        "busy churn: counts={counts} flips={}",
        flips.load(Ordering::Relaxed)
    );
}

// --- Standalone COPY journal recovery (design §2.4 step 3) ---

fn journal_root(dir: &std::path::Path, date: Date, rows: usize) -> PathBuf {
    let part = dir.join(date.to_string()).join("trades");
    fs::create_dir_all(&part).expect("partition dir");
    crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema");
    for def in schema() {
        write_file(&part, &def.name, rows * def.width());
    }
    part
}

fn write_journal(root: &std::path::Path, txid: u64, frames: &[Vec<u8>]) -> PathBuf {
    let tx_dir = root.join(".tx");
    fs::create_dir_all(&tx_dir).expect("tx dir");
    let path = tx_dir.join(format!("copy-{txid}"));
    let mut f = File::create(&path).expect("journal file");
    for frame in frames {
        journal_append_record(&mut f, frame).expect("append frame");
    }
    f.sync_all().expect("sync journal");
    path
}

fn col_rows(part: &std::path::Path, col: &str, width: usize) -> usize {
    fs::metadata(part.join(col)).expect("column file").len() as usize / width
}

#[test]
fn journal_begin_only_truncates_tail_and_removes_staging() {
    let dir = tempfile::tempdir().expect("tempdir");
    let date = Date::new(2026, 12, 11).expect("date");
    // 5 live rows = 2 committed + 3 invisible in-place tail bytes.
    let part = journal_root(dir.path(), date, 5);
    let seg = part.join(seg_file_name(7, &crate::types::column_file_name("ts")));
    fs::write(&seg, vec![0u8; 16]).expect("seg file");
    let journal = write_journal(
        dir.path(),
        7,
        &[
            journal_encode_begin(7, "trades", 1),
            journal_encode_touch(7, date, 0, 2),
        ],
    );
    recover_copy_journals(dir.path()).expect("recovery");
    assert_eq!(col_rows(&part, "ts", 8), 2, "tail truncated to touch start");
    assert_eq!(col_rows(&part, "sym", 4), 2);
    assert_eq!(col_rows(&part, "px", 8), 2);
    assert!(!seg.exists(), "staging deleted");
    assert!(!journal.exists(), "journal deleted after recovery");
}

#[test]
fn journal_commit_inplace_rollforward_and_overlong_truncate() {
    let dir = tempfile::tempdir().expect("tempdir");
    let date = Date::new(2026, 12, 11).expect("date");
    let part = journal_root(dir.path(), date, 7);
    // COMMIT end = 2 + 3 = 5; one extra row of garbage beyond it.
    write_journal(
        dir.path(),
        8,
        &[
            journal_encode_begin(8, "trades", 1),
            journal_encode_touch(8, date, 0, 2),
            journal_encode_commit(8, "trades", 1, &[(date, 0, 2, 3)]),
        ],
    );
    recover_copy_journals(dir.path()).expect("recovery");
    assert_eq!(col_rows(&part, "ts", 8), 5);
    assert_eq!(col_rows(&part, "sym", 4), 5);
}

#[test]
fn journal_commit_short_staging_is_hard_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let date = Date::new(2026, 12, 11).expect("date");
    // Only 3 physical rows but COMMIT promises end=5: the marker
    // was fsynced, so this is external damage, not a crash window.
    let _part = journal_root(dir.path(), date, 3);
    write_journal(
        dir.path(),
        9,
        &[
            journal_encode_begin(9, "trades", 1),
            journal_encode_touch(9, date, 0, 2),
            journal_encode_commit(9, "trades", 1, &[(date, 0, 2, 3)]),
        ],
    );
    let err = recover_copy_journals(dir.path());
    assert!(
        matches!(err, Err(Error::CorruptColumnFile(_))),
        "expected hard open error, got {err:?}"
    );
}

#[test]
fn journal_torn_commit_parses_as_absent() {
    let dir = tempfile::tempdir().expect("tempdir");
    let date = Date::new(2026, 12, 11).expect("date");
    let part = journal_root(dir.path(), date, 5);
    let tx_dir = dir.path().join(".tx");
    fs::create_dir_all(&tx_dir).expect("tx dir");
    let path = tx_dir.join("copy-10");
    {
        let mut f = File::create(&path).expect("journal");
        journal_append_record(&mut f, &journal_encode_begin(10, "trades", 1)).expect("begin");
        journal_append_record(&mut f, &journal_encode_touch(10, date, 0, 2)).expect("touch");
        f.sync_all().expect("sync");
        // Torn COMMIT: only half the framed record reached disk.
        let mut frame = Vec::new();
        let payload = journal_encode_commit(10, "trades", 1, &[(date, 0, 2, 3)]);
        frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        frame.extend_from_slice(&crc32c_fast(&payload).to_le_bytes());
        frame.extend_from_slice(&payload);
        use std::io::Write as _;
        f.write_all(&frame[..frame.len() / 2]).expect("torn write");
        f.sync_all().expect("sync torn");
    }
    let parsed = journal_parse(&fs::read(&path).expect("read journal"));
    assert_eq!(
        parsed.len(),
        2,
        "torn COMMIT must parse as absent: {parsed:?}"
    );
    recover_copy_journals(dir.path()).expect("recovery");
    // BEGIN-only path: tail truncated to the touch start.
    assert_eq!(col_rows(&part, "ts", 8), 2);
}

#[test]
fn journal_commit_newpartition_and_segment_rollforward() {
    let dir = tempfile::tempdir().expect("tempdir");
    let date = Date::new(2026, 12, 11).expect("date");
    let date2 = Date::new(2026, 12, 12).expect("date2");
    // NewPartition: staging generation with 3 rows, no live files.
    let part_new = dir.path().join(date2.to_string()).join("trades");
    let staging = part_new.join(copy_tmp_dir_name(11));
    fs::create_dir_all(&staging).expect("staging");
    crate::types::write_schema_file(&part_new.join(".schema"), &schema()).expect("schema");
    for def in schema() {
        write_file(&staging, &def.name, 3 * def.width());
    }
    // Segment: 2 live rows + 2 segment rows.
    let part_seg = journal_root(dir.path(), date, 2);
    for def in schema() {
        fs::write(
            part_seg.join(seg_file_name(
                12,
                &crate::types::column_file_name(&def.name),
            )),
            vec![0u8; 2 * def.width()],
        )
        .expect("segment file");
    }
    write_journal(
        dir.path(),
        11,
        &[
            journal_encode_begin(11, "trades", 1),
            journal_encode_commit(11, "trades", 1, &[(date2, 1, 0, 3)]),
        ],
    );
    write_journal(
        dir.path(),
        12,
        &[
            journal_encode_begin(12, "trades", 1),
            journal_encode_commit(12, "trades", 1, &[(date, 2, 2, 2)]),
        ],
    );
    recover_copy_journals(dir.path()).expect("recovery");
    assert_eq!(
        live_partition_rows(&part_new, &schema()),
        3,
        "new partition flipped into place"
    );
    assert!(!staging.exists(), "staging renamed away");
    assert_eq!(col_rows(&part_seg, "ts", 8), 4, "segment merged at start");
    assert!(
        fs::metadata(part_seg.join(seg_file_name(12, &crate::types::column_file_name("ts"))))
            .is_err(),
        "segment files deleted after merge"
    );
}

/// Fixture for multi-table commit-group recovery: tx 11 commits
/// a NewPartition (3 staged rows, no live files), tx 12 commits
/// a Segment merge (2 live + 2 segment rows) — both journals
/// carry COMMIT records, grouped under gid 11.
fn group_fixture(dir: &std::path::Path) -> (PathBuf, PathBuf) {
    let date = Date::new(2026, 12, 11).expect("date");
    let date2 = Date::new(2026, 12, 12).expect("date2");
    let part_new = dir.join(date2.to_string()).join("trades");
    let staging = part_new.join(copy_tmp_dir_name(11));
    fs::create_dir_all(&staging).expect("staging");
    crate::types::write_schema_file(&part_new.join(".schema"), &schema()).expect("schema");
    for def in schema() {
        write_file(&staging, &def.name, 3 * def.width());
    }
    let part_seg = journal_root(dir, date, 2);
    for def in schema() {
        fs::write(
            part_seg.join(seg_file_name(
                12,
                &crate::types::column_file_name(&def.name),
            )),
            vec![0u8; 2 * def.width()],
        )
        .expect("segment file");
    }
    write_journal(
        dir,
        11,
        &[
            journal_encode_begin(11, "trades", 1),
            journal_encode_commit(11, "trades", 1, &[(date2, 1, 0, 3)]),
        ],
    );
    write_journal(
        dir,
        12,
        &[
            journal_encode_begin(12, "trades", 1),
            journal_encode_commit(12, "trades", 1, &[(date, 2, 2, 2)]),
        ],
    );
    (part_new, part_seg)
}

#[test]
fn journal_group_undecided_discards_decided_rolls_forward() {
    // Crash after both journal COMMITs but before the group
    // DECIDED marker: NEITHER table publishes.
    let dir = tempfile::tempdir().expect("tempdir");
    let (part_new, part_seg) = group_fixture(dir.path());
    crate::sql::tx::write_tx_group(dir.path(), 11, &[11, 12], false).expect("intent");
    recover_copy_journals(dir.path()).expect("recovery");
    assert!(
        !part_new.join("ts").exists(),
        "undecided group must not flip the new partition"
    );
    assert_eq!(
        col_rows(&part_seg, "ts", 8),
        2,
        "undecided group must not merge the segment"
    );
    assert!(
        !crate::sql::tx::tx_group_intent_path(dir.path(), 11).exists(),
        "group files cleaned by recovery"
    );

    // Same fixture WITH the decided marker: BOTH roll forward.
    let dir = tempfile::tempdir().expect("tempdir");
    let (part_new, part_seg) = group_fixture(dir.path());
    crate::sql::tx::write_tx_group(dir.path(), 11, &[11, 12], false).expect("intent");
    crate::sql::tx::write_tx_group(dir.path(), 11, &[11, 12], true).expect("decided");
    recover_copy_journals(dir.path()).expect("recovery");
    assert_eq!(
        live_partition_rows(&part_new, &schema()),
        3,
        "decided group flips the new partition"
    );
    assert_eq!(
        col_rows(&part_seg, "ts", 8),
        4,
        "decided group merges the segment"
    );
    assert!(
        !crate::sql::tx::tx_group_decided_path(dir.path(), 11).exists(),
        "group files cleaned by recovery"
    );
}

#[test]
fn cleanup_tx_staging_keeps_live_txids_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let date = Date::new(2026, 12, 11).expect("date");
    let part = journal_root(dir.path(), date, 1);
    let dead = part.join(seg_file_name(20, &crate::types::column_file_name("ts")));
    let live = part.join(seg_file_name(21, &crate::types::column_file_name("ts")));
    fs::write(&dead, vec![0u8; 8]).expect("dead seg");
    fs::write(&live, vec![0u8; 8]).expect("live seg");
    let keep: std::collections::HashSet<u64> = [21].into_iter().collect();
    cleanup_tx_staging(dir.path(), &keep).expect("gc");
    assert!(!dead.exists(), "orphan staging collected");
    assert!(live.exists(), "live tx staging kept");
}

/// Issue #303: discarding a rolled-back COPY's staging must also
/// remove the orphan partition skeleton it created in a brand-new
/// partition (`.schema` only, no live column files), while never
/// touching a partition with committed rows (mixed case) or an
/// empty-but-live epoch partition (column files exist at zero
/// length). A sidecar certifying nonzero bytes for missing files
/// is real damage, not a skeleton, and is kept for verify-data.
#[test]
fn orphan_skeleton_removed_on_staging_delete_never_live_partition() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let zero_sidecar = |part: &std::path::Path| {
        let mut body = format!("{CHECKSUMS_HEADER}\n");
        for def in schema() {
            body.push_str(&format!("{} 0 00000000\n", def.name));
        }
        let text = format!("{body}#end {:08x}\n", crc32c_fast(body.as_bytes()));
        fs::write(part.join(CHECKSUMS_FILE), text).expect("zero sidecar");
    };
    let mut n = 0usize;

    // Case A (new day, rolled back): .schema + zero sidecar + seg
    // staging only. Deleting the tx staging removes the skeleton.
    // A live epoch sibling exists (as for any real table), which
    // the live-elsewhere guard requires; without one the dir is
    // kept for torn-create healing (covered by the FULL suite's
    // torn-create tests).
    let _epoch = journal_root(root, Date::new(1970, 1, 1).expect("date"), 1);
    let date_a = Date::new(2024, 1, 1).expect("date");
    let part_a = journal_root(root, date_a, 0);
    for def in schema() {
        fs::remove_file(part_a.join(&def.name)).expect("drop live placeholder");
    }
    zero_sidecar(&part_a);
    fs::write(
        part_a.join(seg_file_name(30, &crate::types::column_file_name("ts"))),
        vec![0u8; 16],
    )
    .expect("seg");
    delete_tx_staging_in_partition(&part_a, 30);
    n += 1;
    assert!(!part_a.exists(), "case A: orphan skeleton removed");

    // Case B (mixed existing day): committed live rows + a second
    // tx's seg staging. Deleting staging keeps rows byte-identical.
    let date_b = Date::new(2024, 1, 2).expect("date");
    let part_b = journal_root(root, date_b, 2);
    let live_ts = fs::read(part_b.join("ts")).expect("live ts");
    fs::write(
        part_b.join(seg_file_name(31, &crate::types::column_file_name("ts"))),
        vec![0u8; 16],
    )
    .expect("seg");
    delete_tx_staging_in_partition(&part_b, 31);
    n += 1;
    assert!(part_b.is_dir(), "case B: committed partition kept");
    assert_eq!(fs::read(part_b.join("ts")).expect("live ts after"), live_ts);

    // Case C (epoch-style empty live partition): zero-length live
    // column files exist, so this is a real empty partition.
    let date_c = Date::new(2024, 1, 3).expect("date");
    let part_c = journal_root(root, date_c, 0);
    fs::write(
        part_c.join(seg_file_name(32, &crate::types::column_file_name("ts"))),
        vec![0u8; 16],
    )
    .expect("seg");
    delete_tx_staging_in_partition(&part_c, 32);
    n += 1;
    assert!(
        part_c.join(".schema").exists(),
        "case C: empty live partition kept"
    );
    assert!(part_c.join("ts").exists(), "case C: live column file kept");

    // Case D (real damage, not a skeleton): sidecar certifies
    // nonzero bytes but the live files are gone. Kept untouched.
    let dir_d = tempfile::tempdir().expect("tempdir");
    let part_d = journal_root(dir_d.path(), date_a, 0);
    for def in schema() {
        fs::remove_file(part_d.join(&def.name)).expect("drop live placeholder");
    }
    {
        let mut body = format!("{CHECKSUMS_HEADER}\n");
        body.push_str("ts 16 00000000\nsym 8 00000000\npx 16 00000000\n");
        let text = format!("{body}#end {:08x}\n", crc32c_fast(body.as_bytes()));
        fs::write(part_d.join(CHECKSUMS_FILE), text).expect("nonzero sidecar");
    }
    fs::write(
        part_d.join(seg_file_name(33, &crate::types::column_file_name("ts"))),
        vec![0u8; 16],
    )
    .expect("seg");
    delete_tx_staging_in_partition(&part_d, 33);
    n += 1;
    assert!(
        part_d.join(".schema").exists(),
        "case D: nonzero sidecar kept"
    );

    // The surviving tree (cases B+C, A removed) verifies clean:
    // this is the verify-data rc=0 assertion at unit level.
    let reports = verify_data_dir(root).expect("verify walk");
    n += 1;
    assert!(!reports.is_empty(), "verify walk examined partitions");
    for (path, report) in &reports {
        assert!(
            report.corruption().is_none(),
            "case A-C tree must verify clean, corruption at {}",
            path.display()
        );
    }
    eprintln!("orphan skeleton cases examined: N={n}");
}

// --- Storage-audit regression tests (F-05/F-06/F-10/F-11) ---

/// F-10: recovery must adopt a strictly newer complete orphan
/// generation instead of deleting it, when `CURRENT` names an
/// older generation (the flip-reversion window).
#[test]
fn f10_recovery_adopts_newer_complete_generation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.01.01").join("trades");
    let gen1 = part.join("gen-000001");
    let gen2 = part.join("gen-000002");
    fs::create_dir_all(&gen1).expect("gen1");
    fs::create_dir_all(&gen2).expect("gen2");
    for def in schema() {
        write_file(&gen1, &def.name, 2 * def.width());
        write_file(&gen2, &def.name, 3 * def.width());
    }
    fs::write(part.join(CURRENT_FILE), "gen-000001\n").expect("CURRENT");
    // Stale flags describing the superseded generation must be
    // discarded (and the removal journalled) before the adopted
    // generation's flags are trusted.
    fs::write(part.join(".attrs"), "sorted ts 1\n").expect("stale attrs");
    let report = recover_partition_dir(&part, &schema()).expect("recovery");
    assert!(
        !part.join(".attrs").exists(),
        "stale attrs discarded on adoption"
    );
    assert_eq!(report.row_count, 3, "adopted generation rows must win");
    assert_eq!(
        fs::read_to_string(part.join(CURRENT_FILE))
            .expect("CURRENT after")
            .trim(),
        "gen-000002",
        "CURRENT must flip to the adopted generation"
    );
    assert!(gen2.is_dir(), "adopted generation retained");
    assert!(!gen1.exists(), "superseded generation collected");
}

/// F-10: a directory-sync failure at the `CURRENT` flip must
/// surface as an error, not be swallowed as best-effort.
#[test]
fn f10_flip_current_surfaces_dir_sync_failure() {
    let dir = tempfile::tempdir().expect("tempdir");
    set_sync_dir_fault(true);
    let res = flip_current(dir.path(), "gen-000001");
    set_sync_dir_fault(false);
    assert!(res.is_err(), "flip must fail when its dir fsync fails");
}

/// F-05: a staging fsync failure during `publish_new_partition`
/// must abort the publish before the rename, leaving staging
/// in place for a retry.
#[test]
fn f05_staging_sync_failure_aborts_publish() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.01.01").join("trades");
    let staging = part.join(copy_tmp_dir_name(77));
    fs::create_dir_all(&staging).expect("staging");
    crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema");
    for def in schema() {
        write_file(&staging, &def.name, 3 * def.width());
    }
    set_staging_sync_fault(true);
    let res = publish_new_partition(&part, 77, &schema(), 3);
    set_staging_sync_fault(false);
    assert!(res.is_err(), "publish must fail on staging sync error");
    assert!(staging.is_dir(), "staging retained for redo after failure");
    assert!(
        !part.join(CURRENT_FILE).exists(),
        "CURRENT must not flip on a failed publish"
    );
    // Retry without the fault completes the commit.
    let rows = publish_new_partition(&part, 77, &schema(), 3).expect("retry publish");
    assert_eq!(rows, 3);
    assert!(!staging.exists(), "staging renamed away on retry");
}

/// F-06: when recovery's `.attrs` repair cannot be made
/// durable (dir sync fails after the file removal), recovery
/// must error instead of reporting success with a stale flag
/// left to be trusted on the next open.
#[test]
fn f06_recovery_attrs_dir_sync_failure_errors() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("part");
    fs::create_dir_all(&part).expect("part dir");
    // ts has a torn 4th row and is unsorted over the first 3;
    // the stored flag wrongly claims sorted.
    let mut ts = Vec::new();
    for v in [300i64, 100, 200, 999] {
        ts.extend_from_slice(&v.to_le_bytes());
    }
    fs::write(part.join("ts"), &ts).expect("ts");
    write_file(&part, "sym", 3 * 4);
    write_file(&part, "px", 3 * 8);
    fs::write(part.join(".attrs"), "sorted ts 1\n").expect("attrs");
    set_sync_dir_fault(true);
    let res = recover_partition_dir(&part, &schema());
    set_sync_dir_fault(false);
    assert!(
        res.is_err(),
        "recovery must surface the failed attrs dir sync, got {res:?}"
    );
}

/// F-11: `Partition::close` must surface a failed `.closed`
/// dir sync instead of reporting a durable seal.
#[test]
fn f11_partition_close_surfaces_dir_sync_failure() {
    let dir = tempfile::tempdir().expect("tempdir");
    let part_dir = dir.path().join("part");
    fs::create_dir_all(&part_dir).expect("part dir");
    for def in schema() {
        write_file(&part_dir, &def.name, def.width());
    }
    let mut part = Partition::new(
        part_dir,
        Date::new(2026, 12, 11).expect("date"),
        "trades".to_string(),
        schema(),
    );
    set_sync_dir_fault(true);
    let res = part.close();
    set_sync_dir_fault(false);
    assert!(
        res.is_err(),
        "close must fail when the .closed dir sync fails"
    );
}

/// Issue #430 (table test): `create_dir_all_synced` on a
/// 3-component chain has 3 parent-sync steps (sync root for
/// `a`, sync `a` for `b`, sync `b` for `c`). Injecting the
/// fault at EACH step must fail the call, leave every
/// not-yet-proven component absent or registered unproven,
/// fail again on an armed retry, and succeed cleanly once
/// disarmed.
#[test]
fn create_dir_all_synced_fails_at_every_step_and_retry_resyncs() {
    let mut cases = 0u32;
    for step in 0..3u64 {
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let a = root.join("a");
        let b = a.join("b");
        let c = b.join("c");
        arm_sync_dir_fault_on_call(step);
        let res = create_dir_all_synced(&c);
        disarm_sync_dir_faults();
        assert!(
            res.is_err(),
            "step {step}: first call must fail, got {res:?}"
        );
        // The failed component (shallow order a,b,c) and every
        // deeper one must be absent or unproven; shallower
        // components already synced this call legitimately exist
        // proven.
        let comps = [&a, &b, &c];
        for comp in &comps[step as usize..] {
            assert!(
                !comp.exists() || entry_unproven(comp),
                "step {step}: {} exists but is not registered unproven",
                comp.display()
            );
        }
        // Armed retry: fail ALL syncs. (Arming the same step
        // index would not map: shallower components stay proven,
        // so the retry's sync sequence is shorter by design.)
        set_sync_dir_fault(true);
        let res2 = create_dir_all_synced(&c);
        set_sync_dir_fault(false);
        assert!(
            res2.is_err(),
            "step {step}: armed retry must fail, got {res2:?}"
        );
        create_dir_all_synced(&c).expect("clean retry");
        for comp in [&a, &b, &c] {
            assert!(
                comp.is_dir(),
                "step {step}: {} after clean retry",
                comp.display()
            );
            assert!(
                !entry_unproven(comp),
                "step {step}: {} still unproven after clean retry",
                comp.display()
            );
        }
    }
    eprintln!("create_dir_all_synced step cases examined: N={cases}");
    assert_eq!(cases, 3);
}

// --- DELETE tombstone plumbing (design §4, task 1) ---

fn test_layout() -> LayoutDesc {
    LayoutDesc {
        epoch: 3,
        body_rows: 100,
        parted_crc: 0xDEAD_BEEF,
        body_crc: 0x1234_5678,
        codec_crc: 0,
    }
}

fn write_partition_rows(dir: &std::path::Path, rows: usize) {
    for def in schema() {
        write_file(dir, &def.name, rows * def.width());
    }
}

/// Hand-build a tombstone bitmap + pointer under the partition's
/// CURRENT layout derivation (the task 3/4 fixture shape).
fn write_tombstone(
    dir: &std::path::Path,
    txid: u64,
    snapshot_end: usize,
    deleted: &[usize],
) -> DeletedPointer {
    let mut bm = DeletedBitmap::new(snapshot_end);
    for &row in deleted {
        bm.set(row);
    }
    write_deleted_bitmap(dir, txid, bm.as_bytes()).expect("write bitmap");
    let ptr = DeletedPointer::from_bitmap(
        txid,
        live_generation_name(dir),
        current_layout_desc(dir).expect("layout"),
        &bm,
    );
    ptr.write_atomic(dir).expect("write pointer");
    ptr
}

#[test]
fn deleted_bitmap_roundtrip_boundary_sizes() {
    let dir = tempfile::tempdir().expect("tempdir");
    for snapshot_end in [0usize, 1, 7, 8, 9, 262_144] {
        let mut bm = DeletedBitmap::new(snapshot_end);
        assert_eq!(bm.len(), snapshot_end.div_ceil(8), "len for {snapshot_end}");
        if snapshot_end > 0 {
            bm.set(0);
            bm.set(snapshot_end - 1);
            bm.set(snapshot_end / 2);
        }
        // Out-of-universe rows are never set (§4.2 invariant).
        bm.set(snapshot_end);
        bm.set(snapshot_end + 100);
        let want: Vec<usize> = (0..snapshot_end).filter(|&r| bm.is_set(r)).collect();
        assert_eq!(bm.popcount(), want.len(), "popcount for {snapshot_end}");
        // Staging write -> .bm rename -> read back -> validate.
        let path = write_deleted_bitmap(dir.path(), 42 + snapshot_end as u64, bm.as_bytes())
            .expect("write bitmap");
        assert!(path.exists());
        let raw = read_deleted_bitmap(&path).expect("read bitmap");
        let back = DeletedBitmap::from_bytes(raw, snapshot_end).expect("bitmap parses");
        assert_eq!(back, bm, "round-trip at {snapshot_end} rows");
        assert_eq!(back.popcount_below(snapshot_end), want.len());
        if snapshot_end > 0 {
            assert!(back.is_set(snapshot_end - 1));
            assert!(!back.is_set(snapshot_end));
        }
    }
}

#[test]
fn deleted_bitmap_bit_order_is_lsb_first() {
    let mut bm = DeletedBitmap::new(16);
    bm.set(1);
    bm.set(8);
    bm.set(15);
    assert_eq!(bm.as_bytes(), &[0b10, 0b1000_0001]);
    bm.clear(8);
    assert_eq!(bm.as_bytes(), &[0b10, 0b1000_0000]);
    assert_eq!(bm.popcount(), 2);
    assert_eq!(bm.popcount_below(8), 1);
    assert_eq!(bm.popcount_below(9), 1);
    assert_eq!(bm.popcount_below(16), 2);
}

#[test]
fn deleted_bitmap_successor_or_extends() {
    // §5.4: extend with zeros to the larger snapshot_end, OR bits.
    let mut old = DeletedBitmap::new(8);
    old.set(1);
    let mut new = DeletedBitmap::new(16);
    new.set(9);
    new.or_extend(&old);
    assert_eq!(new.snapshot_end(), 16);
    assert!(new.is_set(1) && new.is_set(9));
    assert_eq!(new.popcount(), 2);
    // Reverse order: old extended by the new universe.
    let mut successor = old.clone();
    successor.or_extend(&new);
    assert_eq!(successor, new);
}

#[test]
fn deleted_pointer_roundtrip_whole_mode_and_legacy_gen() {
    let mut bm = DeletedBitmap::new(9);
    bm.set(0);
    bm.set(8);
    let ptr = DeletedPointer::from_bitmap(77, "-".to_string(), test_layout(), &bm);
    assert_eq!(ptr.bitmap_len, 2);
    assert_eq!(ptr.deleted_count, 2);
    assert_eq!(ptr.crc32c, crate::repl::log::crc32c(bm.as_bytes()));
    let line = ptr.to_line();
    assert!(
        line.starts_with("v1 77 - 3 100 deadbeef 12345678 9 2 2 "),
        "{line}"
    );
    assert!(line.ends_with('\n'));
    assert_eq!(DeletedPointer::parse_line(&line).expect("parse"), ptr);

    // Whole mode: length 0, crc 0, deleted_count == snapshot_end.
    let whole = DeletedPointer::for_whole_partition(78, "gen-000003".into(), test_layout(), 41);
    let line = whole.to_line();
    assert!(line.contains(" gen-000003 "), "{line}");
    let parsed = DeletedPointer::parse_line(&line).expect("parse whole");
    assert_eq!(parsed, whole);
    assert_eq!(parsed.bitmap_len, 0);
    assert_eq!(parsed.crc32c, 0);
    assert_eq!(parsed.deleted_count, 41);
}

#[test]
fn deleted_pointer_file_write_read_and_live_gen() {
    let dir = tempfile::tempdir().expect("tempdir");
    // Legacy generation 0: no CURRENT -> "-".
    assert_eq!(live_generation_name(dir.path()), "-");
    let mut bm = DeletedBitmap::new(5);
    bm.set(2);
    let ptr = DeletedPointer::from_bitmap(9, "-".into(), test_layout(), &bm);
    ptr.write_atomic(dir.path()).expect("write pointer");
    assert_eq!(
        DeletedPointer::read_from(dir.path()).expect("read pointer"),
        Some(ptr.clone())
    );
    // Gen-named generation resolves from CURRENT.
    fs::write(dir.path().join(CURRENT_FILE), "gen-000003\n").expect("CURRENT");
    assert_eq!(live_generation_name(dir.path()), "gen-000003");
    // Absent pointer reads as None (never-deleted partition).
    let other = tempfile::tempdir().expect("tempdir");
    assert_eq!(
        DeletedPointer::read_from(other.path()).expect("absent"),
        None
    );
    assert_eq!(
        LayoutDesc::read_from(other.path()).expect("absent layout"),
        None
    );
    // .layout round-trip.
    test_layout()
        .write_atomic(dir.path())
        .expect("write layout");
    assert_eq!(
        LayoutDesc::read_from(dir.path()).expect("read layout"),
        Some(test_layout())
    );
    assert_eq!(
        LayoutDesc::parse_line(&test_layout().to_line()).expect("parse layout"),
        test_layout()
    );
}

#[test]
fn deleted_pointer_validation_rejects_corruption() {
    let layout = test_layout();
    let mut bm = DeletedBitmap::new(9);
    bm.set(0);
    bm.set(8);
    let ptr = DeletedPointer::from_bitmap(5, "gen-000001".into(), layout, &bm);
    let ok = validate_deleted_pointer(&ptr, bm.as_bytes(), "gen-000001", &layout, 100);
    assert_eq!(ok.expect("valid"), DeletedPointerState::Live);

    // Corrupt CRC: flip a tombstone bit without fixing the pointer.
    let mut corrupt = bm.as_bytes().to_vec();
    corrupt[0] ^= 0b10;
    assert!(matches!(
        validate_deleted_pointer(&ptr, &corrupt, "gen-000001", &layout, 100),
        Err(Error::CorruptColumnFile(_))
    ));

    // Truncated bitmap: file shorter than pointer bitmap_len.
    assert!(matches!(
        validate_deleted_pointer(&ptr, &bm.as_bytes()[..1], "gen-000001", &layout, 100),
        Err(Error::CorruptColumnFile(_))
    ));

    // Popcount mismatch: pointer count lies (CRC recomputed so
    // only the popcount cross-check can catch it).
    let mut lying = ptr.clone();
    lying.deleted_count += 1;
    assert!(matches!(
        validate_deleted_pointer(&lying, bm.as_bytes(), "gen-000001", &layout, 100),
        Err(Error::CorruptColumnFile(_))
    ));

    // Padding bits beyond snapshot_end are rejected (§18).
    let mut padded = bm.as_bytes().to_vec();
    padded[1] |= 0b10; // row 9 >= snapshot_end 9
    assert!(matches!(
        DeletedBitmap::from_bytes(padded.clone(), 9),
        Err(Error::CorruptColumnFile(_))
    ));

    // snapshot_end beyond recovered physical rows is corruption.
    assert!(matches!(
        validate_deleted_pointer(&ptr, bm.as_bytes(), "gen-000001", &layout, 8),
        Err(Error::CorruptColumnFile(_))
    ));

    // Whole-mode inconsistencies are corruption, not inert.
    let whole = DeletedPointer::for_whole_partition(6, "gen-000001".into(), layout, 10);
    assert_eq!(
        validate_deleted_pointer(&whole, &[], "gen-000001", &layout, 10).expect("whole valid"),
        DeletedPointerState::Live
    );
    let mut bad_whole = whole.clone();
    bad_whole.deleted_count = 9;
    assert!(matches!(
        validate_deleted_pointer(&bad_whole, &[], "gen-000001", &layout, 10),
        Err(Error::CorruptColumnFile(_))
    ));
    assert!(matches!(
        validate_deleted_pointer(&whole, &[0], "gen-000001", &layout, 10),
        Err(Error::CorruptColumnFile(_))
    ));
}

#[test]
fn deleted_pointer_and_layout_parse_reject_malformed_lines() {
    // A committed pointer that cannot be parsed must fail loudly
    // (CorruptColumnFile), never be silently treated as absent
    // (§18 step 4: dropping it would resurrect acked deletions).
    for bad in [
        "",
        "v2 5 - 3 100 deadbeef 12345678 9 2 2 00000000\n",
        "v1 five - 3 100 deadbeef 12345678 9 2 2 00000000\n",
        "v1 5 nowhere 3 100 deadbeef 12345678 9 2 2 00000000\n",
        "v1 5 - 3 100 deadbeef 12345678 9 2 2\n",
        "v1 5 - 3 100 deadbeef 12345678 9 2 2 00000000 extra\n",
        "v1 5 - 3 100 xyz 12345678 9 2 2 00000000\n",
    ] {
        assert!(
            matches!(
                DeletedPointer::parse_line(bad),
                Err(Error::CorruptColumnFile(_))
            ),
            "pointer line must be rejected: {bad:?}"
        );
    }
    for bad in [
        "",
        "v2 3 100 deadbeef 12345678\n",
        "v1 3 100 deadbeef\n",
        "v1 3 100 deadbeef 12345678 extra\n",
    ] {
        assert!(
            matches!(
                LayoutDesc::parse_line(bad),
                Err(Error::CorruptColumnFile(_))
            ),
            "layout line must be rejected: {bad:?}"
        );
    }
}

#[test]
fn deleted_pointer_gen_or_layout_mismatch_is_inert() {
    let layout = test_layout();
    let bm = DeletedBitmap::new(4);
    let ptr = DeletedPointer::from_bitmap(5, "gen-000001".into(), layout, &bm);
    // Generation flip superseded the pointer: inert, not an error.
    assert_eq!(
        validate_deleted_pointer(&ptr, bm.as_bytes(), "gen-000002", &layout, 100)
            .expect("inert gen"),
        DeletedPointerState::InertGenMismatch
    );
    // Layout event intervened (descriptor moved): inert, not error.
    let moved = LayoutDesc {
        epoch: layout.epoch + 1,
        ..layout
    };
    assert_eq!(
        validate_deleted_pointer(&ptr, bm.as_bytes(), "gen-000001", &moved, 100)
            .expect("inert layout"),
        DeletedPointerState::InertLayoutMismatch
    );
}

#[test]
fn partition_deleted_slot_defaults_absent_and_snapshot_pins() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut part = Partition::new(
        dir.path().to_path_buf(),
        Date::new(2026, 12, 11).expect("date"),
        "trades".to_string(),
        schema(),
    );
    assert!(part.deleted_state().is_none(), "absent by default");
    let bm = DeletedBitmap::new(4);
    let ptr = DeletedPointer::from_bitmap(3, "-".into(), test_layout(), &bm);
    let state = Arc::new(DeletedState::from_validated(&ptr, bm.as_bytes().to_vec()));
    part.set_deleted_state(Some(Arc::clone(&state)));
    let snap = part.snapshot_clone(4);
    assert!(Arc::ptr_eq(snap.deleted_state().expect("pinned"), &state));
    // Re-seeding/clearing the template must not move the snapshot.
    part.set_deleted_state(None);
    assert!(part.deleted_state().is_none());
    assert!(snap.deleted_state().is_some(), "snapshot pin survives");
    // Whole-mode DeletedState semantics (§4.4).
    let whole_ptr = DeletedPointer::for_whole_partition(4, "-".into(), test_layout(), 10);
    let whole = DeletedState::from_validated(&whole_ptr, Vec::new());
    assert!(whole.is_whole_mode());
    assert!(whole.is_deleted(9) && !whole.is_deleted(10));
    assert_eq!(whole.deleted_below(15), 10);
    assert_eq!(whole.live_below(15), 5);
}

#[test]
fn deleted_state_any_deleted_in_gates_ranges() {
    let dir = tempfile::tempdir().expect("tempdir");
    let ptr = write_tombstone(dir.path(), 11, 10, &[2, 9]);
    let state = load_deleted_state(dir.path(), 10)
        .expect("load")
        .expect("live state");
    assert_eq!(state.txid, ptr.txid);
    assert!(!state.any_deleted_in(0..2));
    assert!(state.any_deleted_in(2..3));
    assert!(!state.any_deleted_in(3..9));
    assert!(state.any_deleted_in(9..10));
    assert!(!state.any_deleted_in(10..20), "beyond snapshot_end");
    assert!(!state.any_deleted_in(5..5), "empty range");
    assert!(state.any_deleted_in(0..10));
    assert!(state.any_deleted_in(1..3), "edge byte masking");
    assert!(!state.any_deleted_in(3..8));

    // Whole mode: every in-universe row counts.
    let whole_ptr = DeletedPointer::for_whole_partition(12, "-".into(), LayoutDesc::default(), 10);
    whole_ptr.write_atomic(dir.path()).expect("whole pointer");
    let whole = load_deleted_state(dir.path(), 10)
        .expect("load whole")
        .expect("whole state");
    assert!(whole.is_whole_mode());
    assert!(whole.any_deleted_in(0..1));
    assert!(whole.any_deleted_in(9..10));
    assert!(!whole.any_deleted_in(10..11));
}

#[test]
fn deleted_word_matches_per_row_bits_at_all_alignments() {
    // Word-at-a-time bitmap access (design section 19): for
    // every start alignment, `deleted_word` bit j must equal
    // `is_deleted(start + j)`, including the snapshot_end tail.
    let n = 200usize;
    let mut bm = DeletedBitmap::new(n);
    let deleted_rows: Vec<usize> = (0..n).filter(|i| i % 3 == 0 || i % 64 == 63).collect();
    for &r in &deleted_rows {
        bm.set(r);
    }
    let ptr = DeletedPointer::from_bitmap(31, "-".into(), test_layout(), &bm);
    let state = DeletedState::from_validated(&ptr, bm.as_bytes().to_vec());
    for start in 0..n {
        let word = state.deleted_word(start);
        for j in 0..64usize {
            let row = start + j;
            let expect = row < n && state.is_deleted(row);
            assert_eq!(
                ((word >> j) & 1) == 1,
                expect,
                "start {start} bit {j} (row {row})"
            );
        }
    }
    assert_eq!(state.deleted_word(n), 0, "beyond snapshot_end");
    assert_eq!(state.deleted_word(n + 100), 0);
    // Whole mode: every in-universe bit set, tail masked.
    let whole_ptr = DeletedPointer::for_whole_partition(32, "-".into(), test_layout(), 10);
    let whole = DeletedState::from_validated(&whole_ptr, Vec::new());
    assert_eq!(whole.deleted_word(0), (1u64 << 10) - 1, "rows 0..10 set");
    assert_eq!(
        whole.deleted_word(8),
        0b11,
        "only rows 8,9 below snapshot_end"
    );
    assert_eq!(whole.deleted_word(10), 0);
    // deleted_below word-popcount agrees with per-row counting.
    for end in 0..=n + 5 {
        let expect = (0..end.min(n)).filter(|&r| state.is_deleted(r)).count();
        assert_eq!(state.deleted_below(end), expect, "deleted_below({end})");
    }
}

#[test]
fn crc32c_fast_matches_software_reference() {
    // The hardware path (where present) must be bit-identical
    // to the software CRC32C: pointers store CRCs that other
    // modules validate with the reference implementation.
    assert_eq!(crc32c_fast(b"123456789"), 0xE306_9283);
    assert_eq!(crc32c_fast(b""), 0);
    let mut state = 0x1234_5678_9ABC_DEFCu64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state >> 32) as u8
    };
    for len in (0..300usize).chain([511, 512, 513, 4095, 4096, 4097, 65_537, 1_000_003]) {
        let data: Vec<u8> = (0..len).map(|_| next()).collect();
        assert_eq!(
            crc32c_fast(&data),
            crate::repl::log::crc32c(&data),
            "len {len}"
        );
    }
}

#[test]
fn deleted_bitmap_or_word_and_chunk_bytes_count_newly() {
    let n = 130usize;
    let mut bm = DeletedBitmap::new(n);
    bm.set(1);
    bm.set(64);
    // Word at 0: bits for rows 0..64 with rows 1 and 2 set ->
    // only row 2 is newly set.
    let newly = bm.or_word(0, 0b110);
    assert_eq!(newly, 1);
    assert!(bm.is_set(1) && bm.is_set(2) && !bm.is_set(3));
    // Unaligned word at 63: rows 63 and 64 (64 already set).
    let newly = bm.or_word(63, 0b11);
    assert_eq!(newly, 1, "row 63 new, row 64 already set");
    assert!(bm.is_set(63) && bm.is_set(64));
    // Tail word at 128: only rows 128,129 are in-universe; the
    // high bits of the supplied word must be masked off.
    let newly = bm.or_word(128, u64::MAX);
    assert_eq!(newly, 2);
    assert_eq!(bm.popcount(), 6, "rows 1,2,63,64,128,129");
    assert!(bm.as_bytes().last().is_some_and(|b| b & 0xFC == 0));

    // Chunk-bytes merge (the DELETE scan path): OR + newly.
    let mut bm2 = DeletedBitmap::new(n);
    bm2.set(10);
    let chunk: Vec<u8> = {
        let mut c = DeletedBitmap::new(64);
        c.set(10);
        c.set(11);
        c.set(63);
        c.as_bytes().to_vec()
    };
    assert_eq!(bm2.or_chunk_bytes(0, &chunk), 2, "rows 11,63 newly set");
    assert!(bm2.is_set(10) && bm2.is_set(11) && bm2.is_set(63));
    assert_eq!(bm2.or_chunk_bytes(0, &chunk), 0, "idempotent re-merge");

    // fill_below expands a whole-mode predecessor byte-wise.
    let mut bm3 = DeletedBitmap::new(n);
    bm3.fill_below(70);
    assert_eq!(bm3.popcount(), 70);
    assert!(bm3.is_set(69) && !bm3.is_set(70));
    bm3.fill_below(0);
    assert_eq!(bm3.popcount(), 70, "fill_below(0) is a no-op");
}

#[test]
fn load_deleted_state_inert_and_corrupt_cases() {
    // Live pointer loads; corrupt bitmap (CRC flip) is a hard error.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_tombstone(dir.path(), 21, 10, &[0, 3]);
    let state = load_deleted_state(dir.path(), 10)
        .expect("load")
        .expect("live");
    assert!(state.is_deleted(0) && state.is_deleted(3) && !state.is_deleted(1));
    let bm_path = dir.path().join(deleted_bitmap_file_name(21));
    let mut bytes = fs::read(&bm_path).expect("read bitmap");
    bytes[0] ^= 0b1_0000;
    fs::write(&bm_path, &bytes).expect("corrupt bitmap");
    assert!(
        matches!(
            load_deleted_state(dir.path(), 10),
            Err(Error::CorruptColumnFile(_))
        ),
        "corrupt live bitmap must be a hard error"
    );

    // Missing bitmap under a live pointer is corruption too.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_tombstone(dir.path(), 22, 10, &[1]);
    fs::remove_file(dir.path().join(deleted_bitmap_file_name(22))).expect("remove bitmap");
    assert!(matches!(
        load_deleted_state(dir.path(), 10),
        Err(Error::CorruptColumnFile(_))
    ));

    // Gen mismatch => inert (None), even with the bitmap absent.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    let bm = DeletedBitmap::new(10);
    let ptr = DeletedPointer::from_bitmap(23, "gen-000001".into(), LayoutDesc::default(), &bm);
    ptr.write_atomic(dir.path()).expect("pointer");
    assert!(load_deleted_state(dir.path(), 10)
        .expect("inert gen loads as absent")
        .is_none());

    // Layout mismatch (persisted .layout moved) => inert.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_tombstone(dir.path(), 24, 10, &[4]);
    LayoutDesc {
        epoch: 9,
        ..LayoutDesc::default()
    }
    .write_atomic(dir.path())
    .expect("layout");
    assert!(load_deleted_state(dir.path(), 10)
        .expect("inert layout loads as absent")
        .is_none());

    // Snapshot_end past physical rows => corruption.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_tombstone(dir.path(), 25, 10, &[4]);
    assert!(matches!(
        load_deleted_state(dir.path(), 4),
        Err(Error::CorruptColumnFile(_))
    ));
}

#[test]
fn load_deleted_state_retries_when_bitmap_gc_races_pointer() {
    // #391: a reader that read pointer tx31 passes the gen/layout
    // check, then (paused here) a successor DELETE publishes tx32
    // and GCs the tx31 bitmap -- the exact exec.rs publish+GC
    // order. On the unfixed code the bitmap open fails ENOENT and
    // surfaces as a spurious CorruptColumnFile; the fixed loader
    // re-reads the pointer, sees it was superseded, and loads tx32.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_tombstone(dir.path(), 31, 10, &[1]);
    let root = dir.path().to_path_buf();
    let hook_root = root.clone();
    set_overlay_load_pause_hook(
        root.clone(),
        Box::new(move || {
            write_tombstone(&hook_root, 32, 10, &[1, 2]);
            let _ = fs::remove_file(hook_root.join(deleted_bitmap_file_name(31)));
        }),
    );
    eprintln!("churn391 race cases N=1");
    let state = load_deleted_state(dir.path(), 10)
        .expect("superseded bitmap GC must not surface as corrupt")
        .expect("live successor state");
    assert_eq!(state.txid, 32, "loader must return the successor pointer");
    assert!(state.is_deleted(1) && state.is_deleted(2) && !state.is_deleted(0));
}

#[test]
fn current_layout_desc_derives_from_parted_then_prefers_layout_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    // Unsealed, no .layout: zero descriptor.
    assert_eq!(
        current_layout_desc(dir.path()).expect("default"),
        LayoutDesc::default()
    );
    // Sealed cluster column: derived from the .parted offsets.
    let parted = PartedIndex::new(vec![0, 2, 5], 5, 1).expect("parted");
    // CRC-valid `.attrs` (readers distrust trailer-less files, #390).
    fs::write(
        dir.path().join(".attrs"),
        attributes::format_attrs_full(&BTreeMap::new(), &BTreeMap::new(), Some("sym")),
    )
    .expect("attrs");
    parted.save(dir.path(), "sym").expect("save parted");
    let mut offset_bytes = Vec::new();
    for o in [0u64, 2, 5] {
        offset_bytes.extend_from_slice(&o.to_le_bytes());
    }
    let derived = current_layout_desc(dir.path()).expect("derived");
    assert_eq!(derived.epoch, 0);
    assert_eq!(derived.body_rows, 5);
    assert_eq!(derived.parted_crc, crate::repl::log::crc32c(&offset_bytes));
    // No dictionary file two levels up in this fixture: present
    // slots hash as empty strings, exactly as the seal-time
    // computation would hash them with an empty dictionary.
    assert_eq!(derived.body_crc, body_crc(&[0, 2, 5], &[]));
    assert_ne!(derived.body_crc, 0);
    // A persisted .layout wins over derivation.
    test_layout().write_atomic(dir.path()).expect("layout");
    assert_eq!(
        current_layout_desc(dir.path()).expect("persisted"),
        test_layout()
    );
}

#[test]
fn body_crc_depends_only_on_present_strings_and_runs() {
    let dict = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    // Slots: A x2, X x0, B x1, NULL x0. (offsets len = 3 + 2)
    let with_unrelated = body_crc(&[0, 2, 2, 3, 3], &dict(&["A", "X", "B"]));
    // Same present runs, but the unrelated entry X is gone and B
    // sits at a different raw id: identical descriptor.
    let without_unrelated = body_crc(&[0, 2, 3, 3], &dict(&["A", "B"]));
    assert_eq!(with_unrelated, without_unrelated);
    // Trailing append-only growth (new slots never present in the
    // body) does not move it either.
    let grown = body_crc(&[0, 2, 3, 3, 3], &dict(&["A", "B", "NEW", "NEWER"]));
    assert_eq!(with_unrelated, grown);
    // A different string in a PRESENT slot changes it.
    let renamed = body_crc(&[0, 2, 3, 3], &dict(&["A", "C"]));
    assert_ne!(with_unrelated, renamed);
    // Different run lengths change it.
    let longer = body_crc(&[0, 3, 4, 4], &dict(&["A", "B"]));
    assert_ne!(without_unrelated, longer);
    // The NULL bucket is part of the body identity and distinct
    // from an empty-string symbol slot.
    let nulls = body_crc(&[0, 2, 3, 4], &dict(&["A", "B"]));
    assert_ne!(without_unrelated, nulls);
    let empty_sym = body_crc(&[0, 2, 3, 3], &dict(&["A", ""]));
    assert_ne!(with_unrelated, empty_sym);
}

#[test]
fn crc32c_stream_matches_one_shot() {
    let data: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
    let mut stream = Crc32cStream::new();
    let mut pos = 0;
    for chunk in [1usize, 7, 64, 3, 1024, 13, 4096, 5, 2048, 511, 17] {
        let end = (pos + chunk).min(data.len());
        stream.update(&data[pos..end]);
        pos = end;
    }
    stream.update(&data[pos..]);
    assert_eq!(stream.finish(), crc32c_fast(&data));
    assert_eq!(Crc32cStream::new().finish(), crc32c_fast(&[]));
}

#[test]
fn body_content_crc_pins_values_order_and_body_bound() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path();
    let write_col = |name: &str, bytes: &[u8]| {
        fs::write(root.join(name), bytes).expect("col");
    };
    let ts: Vec<u8> = [10i64, 20, 30]
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    let sym: Vec<u8> = [7u32, 7, 9].iter().flat_map(|v| v.to_le_bytes()).collect();
    let px: Vec<u8> = [1.5f64, 2.5, 3.5]
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    write_col("ts", &ts);
    write_col("sym", &sym);
    write_col("px", &px);
    let before = body_content_crc(root, &schema(), 3).expect("crc");
    // Within-slice swap (rows 0/1 share symbol 7): the run-based
    // CRC cannot see it, the content CRC must change.
    let swapped: Vec<u8> = [2.5f64, 1.5, 3.5]
        .iter()
        .flat_map(|v| v.to_le_bytes())
        .collect();
    write_col("px", &swapped);
    let after = body_content_crc(root, &schema(), 3).expect("crc swapped");
    assert_ne!(before, after);
    let dict: Vec<String> = vec!["A".to_string(), "B".to_string()];
    assert_eq!(
        body_crc(&[0, 2, 3, 3], &dict),
        body_crc(&[0, 2, 3, 3], &dict),
        "run CRC is unchanged by the swap (documented blind spot)"
    );
    // Tail rows past body_rows do not enter the hash: appending a
    // fourth row to every column leaves the body CRC unchanged.
    write_col("px", &swapped);
    for (name, extra) in [
        ("ts", 40i64.to_le_bytes().to_vec()),
        ("sym", 9u32.to_le_bytes().to_vec()),
        ("px", 4.5f64.to_le_bytes().to_vec()),
    ] {
        let mut cur = fs::read(root.join(name)).expect("read col");
        cur.extend_from_slice(&extra);
        write_col(name, &cur);
    }
    assert_eq!(
        body_content_crc(root, &schema(), 3).expect("crc tail"),
        after
    );
    // A short/missing column hashes zero-padded, deterministically.
    write_col("px", &[0u8; 8]);
    let short1 = body_content_crc(root, &schema(), 3).expect("crc short");
    let short2 = body_content_crc(root, &schema(), 3).expect("crc short again");
    assert_eq!(short1, short2);
    assert_ne!(short1, after);
}

#[test]
fn recover_deleted_pointers_gcs_inert_and_orphans_keeps_live() {
    // Live pointer survives; .bm.tmp / .deleted.tmp / orphan .bm go.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_tombstone(dir.path(), 31, 10, &[1, 8]);
    fs::write(dir.path().join(".del-31.bm.tmp"), b"partial").expect("tmp");
    fs::write(dir.path().join(".deleted.tmp"), b"v1 junk\n").expect("ptr tmp");
    fs::write(dir.path().join(".del-999.bm"), b"orphan").expect("orphan");
    recover_deleted_pointers(dir.path(), &schema(), false).expect("recover");
    assert!(dir.path().join(DELETED_POINTER_FILE).exists());
    assert!(dir.path().join(deleted_bitmap_file_name(31)).exists());
    assert!(!dir.path().join(".del-31.bm.tmp").exists());
    assert!(!dir.path().join(".deleted.tmp").exists());
    assert!(!dir.path().join(".del-999.bm").exists());
    assert_eq!(
        load_deleted_state(dir.path(), 10)
            .expect("still live")
            .expect("state")
            .deleted_count,
        2
    );

    // Inert (gen mismatch): pointer + bitmap GC'd, nothing seeded.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    let bm = DeletedBitmap::new(10);
    write_deleted_bitmap(dir.path(), 32, bm.as_bytes()).expect("bitmap");
    DeletedPointer::from_bitmap(32, "gen-000001".into(), LayoutDesc::default(), &bm)
        .write_atomic(dir.path())
        .expect("pointer");
    recover_deleted_pointers(dir.path(), &schema(), false).expect("recover inert");
    assert!(!dir.path().join(DELETED_POINTER_FILE).exists());
    assert!(!dir.path().join(deleted_bitmap_file_name(32)).exists());

    // Corrupt live bitmap: hard error, pointer left in place.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_tombstone(dir.path(), 33, 10, &[2]);
    let bm_path = dir.path().join(deleted_bitmap_file_name(33));
    let mut bytes = fs::read(&bm_path).expect("bitmap");
    bytes[0] ^= 0b100;
    fs::write(&bm_path, &bytes).expect("corrupt");
    assert!(matches!(
        recover_deleted_pointers(dir.path(), &schema(), false),
        Err(Error::CorruptColumnFile(_))
    ));
    assert!(dir.path().join(DELETED_POINTER_FILE).exists());
}

/// F7 recovery deferral: a live tombstone pointer whose
/// `snapshot_end` exceeds the recovered physical rows (crash
/// mid-DROP `remove_dir_all` can leave `.deleted` after the
/// column files are gone) hard-refuses boot in a WAL-less
/// standalone dir, but defers to WAL replay when `<root>/wal`
/// exists — replay re-applies the resolving DROP/DELETE record
/// before the pointer is validated again.
#[test]
fn recover_deleted_pointers_defers_snapshot_overrun_to_wal_replay() {
    // No WAL: hard error (standalone behaviour unchanged).
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.12.11").join("t");
    fs::create_dir_all(&part).expect("part dir");
    write_partition_rows(&part, 3);
    write_tombstone(&part, 77, 10, &[1]);
    assert!(!deleted_pointer_deferred(&part, 3, false));
    assert!(matches!(
        recover_deleted_pointers(&part, &schema(), false),
        Err(Error::CorruptColumnFile(_))
    ));

    // WAL present (caller-supplied verdict for the hot-root WAL):
    // deferred, pointer + bitmap kept byte-intact.
    let dir = tempfile::tempdir().expect("tempdir");
    let part = dir.path().join("2026.12.11").join("t");
    fs::create_dir_all(&part).expect("part dir");
    fs::create_dir_all(dir.path().join("wal")).expect("wal dir");
    write_partition_rows(&part, 3);
    write_tombstone(&part, 77, 10, &[1]);
    assert!(deleted_pointer_deferred(&part, 3, true));
    // Healthy bounds never defer.
    assert!(!deleted_pointer_deferred(&part, 10, true));
    recover_deleted_pointers(&part, &schema(), true).expect("deferred to replay");
    assert!(part.join(DELETED_POINTER_FILE).exists());
    assert!(part.join(deleted_bitmap_file_name(77)).exists());
}

fn write_live_updated(dir: &std::path::Path, txid: u64) -> UpdatedPointer {
    let gen_name = live_generation_name(dir);
    let layout = current_layout_desc(dir).expect("layout");
    write_updated_patch_file(dir, txid, &[]).expect("write patch");
    let ptr = UpdatedPointer::from_patches(txid, gen_name, layout, 0, &[], &[]);
    ptr.write_atomic(dir).expect("write pointer");
    ptr
}

#[test]
fn gc_inert_overlay_artifacts_drops_stale_keeps_live_and_respects_temps() {
    // Live pointers + artifacts survive; orphans and staging temps go.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_tombstone(dir.path(), 71, 10, &[1, 4]);
    let updated = write_live_updated(dir.path(), 72);
    assert_eq!(
        UpdatedPointer::read_from(dir.path())
            .expect("read")
            .as_ref(),
        Some(&updated)
    );
    fs::write(dir.path().join(".deleted.tmp"), b"junk").expect("tmp");
    fs::write(dir.path().join(".updated.tmp"), b"junk").expect("tmp");
    fs::write(dir.path().join(".del-71.bm.tmp"), b"partial").expect("tmp");
    fs::write(dir.path().join(".upd-72.bin.tmp"), b"partial").expect("tmp");
    fs::write(dir.path().join(".del-999.bm"), b"orphan").expect("orphan");
    fs::write(dir.path().join(".upd-999.bin"), b"orphan").expect("orphan");
    gc_inert_overlay_artifacts(dir.path(), true);
    assert!(dir.path().join(DELETED_POINTER_FILE).exists());
    assert!(dir.path().join(UPDATED_POINTER_FILE).exists());
    assert!(dir.path().join(deleted_bitmap_file_name(71)).exists());
    assert!(dir.path().join(updated_patch_file_name(72)).exists());
    assert!(!dir.path().join(".deleted.tmp").exists());
    assert!(!dir.path().join(".updated.tmp").exists());
    assert!(!dir.path().join(".del-71.bm.tmp").exists());
    assert!(!dir.path().join(".upd-72.bin.tmp").exists());
    assert!(!dir.path().join(".del-999.bm").exists());
    assert!(!dir.path().join(".upd-999.bin").exists());

    // Stale generation/layout pointers are inert: pointer + artifact
    // go, while `clean_temps = false` leaves staging temps alone.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    let bm = DeletedBitmap::new(10);
    write_deleted_bitmap(dir.path(), 73, bm.as_bytes()).expect("bitmap");
    DeletedPointer::from_bitmap(73, "gen-000001".into(), LayoutDesc::default(), &bm)
        .write_atomic(dir.path())
        .expect("pointer");
    let mut stale_layout = current_layout_desc(dir.path()).expect("layout");
    stale_layout.epoch += 7;
    write_updated_patch_file(dir.path(), 74, &[]).expect("patch");
    UpdatedPointer::from_patches(
        74,
        live_generation_name(dir.path()),
        stale_layout,
        0,
        &[],
        &[],
    )
    .write_atomic(dir.path())
    .expect("pointer");
    fs::write(dir.path().join(".deleted.tmp"), b"junk").expect("tmp");
    fs::write(dir.path().join(".del-74.bm.tmp"), b"partial").expect("tmp");
    gc_inert_overlay_artifacts(dir.path(), false);
    assert!(!dir.path().join(DELETED_POINTER_FILE).exists());
    assert!(!dir.path().join(deleted_bitmap_file_name(73)).exists());
    assert!(!dir.path().join(UPDATED_POINTER_FILE).exists());
    assert!(!dir.path().join(updated_patch_file_name(74)).exists());
    assert!(dir.path().join(".deleted.tmp").exists());
    assert!(dir.path().join(".del-74.bm.tmp").exists());
    gc_inert_overlay_artifacts(dir.path(), true);
    assert!(!dir.path().join(".deleted.tmp").exists());
    assert!(!dir.path().join(".del-74.bm.tmp").exists());

    // ALTER-carry marker rebinds stale pointers instead of dropping.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_tombstone(dir.path(), 75, 10, &[2]);
    write_live_updated(dir.path(), 78);
    fs::write(
        dir.path().join(".alter-complete"),
        "carry_deleted=1\ncarry_updated=1\n",
    )
    .expect("marker");
    let live_layout = current_layout_desc(dir.path()).expect("layout");
    let mut stale_layout = live_layout;
    stale_layout.epoch += 3;
    let mut dptr = DeletedPointer::read_from(dir.path())
        .expect("read")
        .expect("ptr");
    dptr.layout = stale_layout;
    dptr.write_atomic(dir.path()).expect("stale pointer");
    let mut uptr = UpdatedPointer::read_from(dir.path())
        .expect("read")
        .expect("ptr");
    uptr.layout = stale_layout;
    uptr.write_atomic(dir.path()).expect("stale pointer");
    gc_inert_overlay_artifacts(dir.path(), true);
    let drebound = DeletedPointer::read_from(dir.path())
        .expect("read")
        .expect("kept");
    assert_eq!(drebound.txid, 75);
    assert_eq!(drebound.layout, live_layout);
    assert!(dir.path().join(deleted_bitmap_file_name(75)).exists());
    let urebound = UpdatedPointer::read_from(dir.path())
        .expect("read")
        .expect("kept");
    assert_eq!(urebound.txid, 78);
    assert_eq!(urebound.layout, live_layout);
    assert!(dir.path().join(updated_patch_file_name(78)).exists());

    // Unparseable pointer: family is left for recovery, but temps still
    // clean; the other family's orphan GC still runs.
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    fs::write(dir.path().join(DELETED_POINTER_FILE), b"v1 not a pointer\n").expect("corrupt");
    fs::write(dir.path().join(deleted_bitmap_file_name(76)), b"keep").expect("orphan");
    fs::write(dir.path().join(".deleted.tmp"), b"junk").expect("tmp");
    fs::write(dir.path().join(".del-77.bm"), b"orphan").expect("orphan");
    fs::write(dir.path().join(".upd-77.bin"), b"orphan").expect("orphan");
    gc_inert_overlay_artifacts(dir.path(), true);
    assert!(dir.path().join(DELETED_POINTER_FILE).exists());
    assert!(dir.path().join(deleted_bitmap_file_name(76)).exists());
    assert!(dir.path().join(".del-77.bm").exists());
    assert!(!dir.path().join(".deleted.tmp").exists());
    assert!(!dir.path().join(".upd-77.bin").exists());
}

// #435 regression tests (round 2 discipline). Publisher threads
// stage the artifact `.tmp` outside every lock, then hold the
// writer guard only across rename -> pointer flip — exactly
// like the patched production publishers. The sweep holds the
// same guard across its pointer read + unlink, so it can
// neither observe a renamed artifact without its pointer nor
// unlink one between rename and flip. On the pre-fix tree the
// sweep takes no guard, the publisher completes inside the
// window, and each test fails with a live pointer whose
// artifact was swept.
fn write_valid_live_updated(dir: &std::path::Path, txid: u64) {
    let bytes = encode_updated_patches(&[]);
    write_updated_patch_file(dir, txid, &bytes).expect("write patch");
    let ptr = UpdatedPointer::from_patches(
        txid,
        live_generation_name(dir),
        current_layout_desc(dir).expect("layout"),
        0,
        &[],
        &bytes,
    );
    ptr.write_atomic(dir).expect("write pointer");
}

// The GC pause hook is a single process-wide slot, so the four
// race tests below must not run concurrently with each other
// (a parallel test would overwrite another's hook). Assertions
// are unchanged; this only serializes the interception point.
static GC_SWEEP_RACE_TEST_SERIAL: Mutex<()> = Mutex::new(());

fn wait_flag(flag: &std::sync::atomic::AtomicBool, dur: std::time::Duration) -> bool {
    let deadline = std::time::Instant::now() + dur;
    while std::time::Instant::now() < deadline {
        if flag.load(std::sync::atomic::Ordering::SeqCst) {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    flag.load(std::sync::atomic::Ordering::SeqCst)
}

#[test]
fn gc_sweep_keeps_deleted_successor_published_after_pointer_read() {
    let _serial = crate::lock(&GC_SWEEP_RACE_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_tombstone(dir.path(), 80, 10, &[1]);
    let root = dir.path().to_path_buf();
    let published = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hook_root = root.clone();
    let hook_published = std::sync::Arc::clone(&published);
    set_overlay_gc_pause_hook(
        root.clone(),
        Box::new(move || {
            let done = std::sync::Arc::clone(&hook_published);
            std::thread::spawn(move || {
                // Stage outside the guard, then rename + flip
                // under it (round-2 publisher discipline).
                let mut bm = DeletedBitmap::new(10);
                bm.set(1);
                bm.set(2);
                let bytes = bm.as_bytes().to_vec();
                stage_deleted_bitmap(&hook_root, 81, &bytes).expect("stage bm 81");
                let ptr = DeletedPointer::from_bitmap(
                    81,
                    live_generation_name(&hook_root),
                    current_layout_desc(&hook_root).expect("layout"),
                    &bm,
                );
                let entry = writer_guard_entry(&hook_root);
                let _g = entry.mutex.lock();
                publish_staged_deleted_bitmap(&hook_root, 81, &bytes).expect("publish bm 81");
                ptr.write_atomic(&hook_root).expect("flip pointer 81");
                let _ = fs::remove_file(hook_root.join(deleted_bitmap_file_name(80)));
                done.store(true, std::sync::atomic::Ordering::SeqCst);
            });
            // Pre-fix: the publisher finishes inside the window.
            // Fixed: it blocks on the writer guard the sweep
            // holds, so this wait simply times out.
            let _ = wait_flag(&hook_published, std::time::Duration::from_secs(2));
        }),
    );
    gc_inert_overlay_artifacts(dir.path(), true);
    assert!(
        wait_flag(&published, std::time::Duration::from_secs(5)),
        "publisher thread never published"
    );
    assert!(
        dir.path().join(deleted_bitmap_file_name(81)).exists(),
        "sweep unlinked the successor bitmap (#435)"
    );
    let state = load_deleted_state(dir.path(), 10)
        .expect("load successor")
        .expect("successor state");
    assert_eq!(state.txid, 81);
}

#[test]
fn gc_sweep_keeps_updated_successor_published_after_pointer_read() {
    let _serial = crate::lock(&GC_SWEEP_RACE_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_valid_live_updated(dir.path(), 90);
    let root = dir.path().to_path_buf();
    let published = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hook_root = root.clone();
    let hook_published = std::sync::Arc::clone(&published);
    set_overlay_gc_pause_hook(
        root.clone(),
        Box::new(move || {
            let done = std::sync::Arc::clone(&hook_published);
            std::thread::spawn(move || {
                let bytes = encode_updated_patches(&[]);
                stage_updated_patch_file(&hook_root, 91, &bytes).expect("stage patch 91");
                let ptr = UpdatedPointer::from_patches(
                    91,
                    live_generation_name(&hook_root),
                    current_layout_desc(&hook_root).expect("layout"),
                    0,
                    &[],
                    &bytes,
                );
                let entry = writer_guard_entry(&hook_root);
                let _g = entry.mutex.lock();
                publish_staged_updated_patch_file(&hook_root, 91, &bytes)
                    .expect("publish patch 91");
                ptr.write_atomic(&hook_root).expect("flip pointer 91");
                let _ = fs::remove_file(hook_root.join(updated_patch_file_name(90)));
                done.store(true, std::sync::atomic::Ordering::SeqCst);
            });
            let _ = wait_flag(&hook_published, std::time::Duration::from_secs(2));
        }),
    );
    gc_inert_overlay_artifacts(dir.path(), true);
    assert!(
        wait_flag(&published, std::time::Duration::from_secs(5)),
        "publisher thread never published"
    );
    assert!(
        dir.path().join(updated_patch_file_name(91)).exists(),
        "sweep unlinked the successor patch (#435)"
    );
    let state = load_updated_state(dir.path(), 10, &schema())
        .expect("load successor")
        .expect("successor state");
    assert_eq!(state.txid, 91);
}

#[test]
fn gc_sweep_keeps_deleted_artifact_written_before_pointer_flip() {
    let _serial = crate::lock(&GC_SWEEP_RACE_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_tombstone(dir.path(), 80, 10, &[1]);
    let root = dir.path().to_path_buf();
    let artifact_written = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let flipped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let pub_root = root.clone();
    let pub_written = std::sync::Arc::clone(&artifact_written);
    let pub_release = std::sync::Arc::clone(&release);
    let pub_flipped = std::sync::Arc::clone(&flipped);
    let publisher = std::thread::spawn(move || {
        // Stage outside the guard, then rename under it and
        // pause before the flip: the exact window a lock-free
        // sweep would unlink .del-81.bm in.
        let bytes = fs::read(pub_root.join(deleted_bitmap_file_name(80))).expect("read bm");
        stage_deleted_bitmap(&pub_root, 81, &bytes).expect("stage bm 81");
        let entry = writer_guard_entry(&pub_root);
        let _g = entry.mutex.lock();
        rename_staged_deleted_bitmap(&pub_root, 81).expect("rename bm 81");
        pub_written.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(wait_flag(&pub_release, std::time::Duration::from_secs(30)));
        let mut ptr = DeletedPointer::read_from(&pub_root)
            .expect("read ptr")
            .expect("ptr");
        ptr.txid = 81;
        ptr.write_atomic(&pub_root).expect("flip pointer");
        pub_flipped.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    assert!(
        wait_flag(&artifact_written, std::time::Duration::from_secs(5)),
        "publisher never wrote the artifact"
    );
    let gc_done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gc_root = root.clone();
    let gc_flag = std::sync::Arc::clone(&gc_done);
    let gc_thread = std::thread::spawn(move || {
        gc_inert_overlay_artifacts(&gc_root, true);
        gc_flag.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    // Fixed: the sweep blocks on the writer guard until the
    // publisher flips. Pre-fix: it completes and unlinks the
    // staged artifact inside the window.
    let sweep_blocked = !wait_flag(&gc_done, std::time::Duration::from_secs(2));
    release.store(true, std::sync::atomic::Ordering::SeqCst);
    publisher.join().expect("publisher panicked");
    gc_thread.join().expect("gc panicked");
    assert!(flipped.load(std::sync::atomic::Ordering::SeqCst));
    assert!(
        dir.path().join(deleted_bitmap_file_name(81)).exists(),
        "sweep unlinked staged artifact before its flip (#435); sweep_blocked={sweep_blocked}"
    );
    let state = load_deleted_state(dir.path(), 10)
        .expect("load successor")
        .expect("successor state");
    assert_eq!(state.txid, 81);
}

#[test]
fn gc_sweep_keeps_updated_artifact_written_before_pointer_flip() {
    let _serial = crate::lock(&GC_SWEEP_RACE_TEST_SERIAL);
    let dir = tempfile::tempdir().expect("tempdir");
    write_partition_rows(dir.path(), 10);
    write_valid_live_updated(dir.path(), 90);
    let root = dir.path().to_path_buf();
    let artifact_written = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let release = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let pub_root = root.clone();
    let pub_written = std::sync::Arc::clone(&artifact_written);
    let pub_release = std::sync::Arc::clone(&release);
    let publisher = std::thread::spawn(move || {
        let bytes = fs::read(pub_root.join(updated_patch_file_name(90))).expect("read patch");
        stage_updated_patch_file(&pub_root, 91, &bytes).expect("stage patch 91");
        let entry = writer_guard_entry(&pub_root);
        let _g = entry.mutex.lock();
        rename_staged_updated_patch_file(&pub_root, 91).expect("rename patch 91");
        pub_written.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(wait_flag(&pub_release, std::time::Duration::from_secs(30)));
        let ptr = UpdatedPointer::from_patches(
            91,
            live_generation_name(&pub_root),
            current_layout_desc(&pub_root).expect("layout"),
            0,
            &[],
            &bytes,
        );
        ptr.write_atomic(&pub_root).expect("flip pointer");
    });
    assert!(
        wait_flag(&artifact_written, std::time::Duration::from_secs(5)),
        "publisher never wrote the artifact"
    );
    let gc_done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gc_root = root.clone();
    let gc_flag = std::sync::Arc::clone(&gc_done);
    let gc_thread = std::thread::spawn(move || {
        gc_inert_overlay_artifacts(&gc_root, true);
        gc_flag.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    let sweep_blocked = !wait_flag(&gc_done, std::time::Duration::from_secs(2));
    release.store(true, std::sync::atomic::Ordering::SeqCst);
    publisher.join().expect("publisher panicked");
    gc_thread.join().expect("gc panicked");
    assert!(
        dir.path().join(updated_patch_file_name(91)).exists(),
        "sweep unlinked staged patch before its flip (#435); sweep_blocked={sweep_blocked}"
    );
    let state = load_updated_state(dir.path(), 10, &schema())
        .expect("load successor")
        .expect("successor state");
    assert_eq!(state.txid, 91);
}

fn write_delete_journal(
    root: &std::path::Path,
    txid: u64,
    table: &str,
    date: Date,
    pointer: &DeletedPointer,
) -> std::path::PathBuf {
    let tx_dir = root.join(".tx");
    fs::create_dir_all(&tx_dir).expect("tx dir");
    let path = tx_dir.join(format!("delete-{txid}"));
    let payload = journal_encode_delete_commit(
        txid,
        table,
        1,
        42,
        &[DeleteJournalPartition {
            date,
            pointer: pointer.clone(),
        }],
    );
    let mut f = File::create(&path).expect("journal");
    journal_append_record(&mut f, &payload).expect("frame");
    drop(f);
    path
}

// Second half of the extracted #[cfg(test)] block, moved verbatim
// by include! so every test keeps its partition::tests::* path.
include!("tests_part2.rs");
