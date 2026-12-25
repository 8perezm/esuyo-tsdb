//! #335: a retained WAL record must not cost tens of bytes of live heap.
//! With the default retention the WAL is never purged, so whatever the
//! index holds per record grows with every write a server ever takes.
//!
//! The live-heap total is process-wide, so snapshots are taken settled
//! (see `settled_live`): the standby segment prefill runs on a
//! background thread whose transients must not land in the
//! measurement. (It used to heap-allocate an 8 MiB zero buffer per
//! preallocation, held across its `sync_all`; the product now writes
//! zeros from a static buffer, so the worker holds no large heap at
//! all — the measurement is deterministic on the retained index, on
//! branch and on main alike. The per-record threshold is unchanged.)
//! A planted-growth negative control at the end proves the
//! measurement still catches real per-record retention.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use esuyo_tsdb::repl::log::{Wal, WalConfig, WalSync};
use esuyo_tsdb::repl::record::RecordKind;

struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call is forwarded unchanged to the system allocator.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size(), Ordering::Relaxed);
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        System.dealloc(ptr, layout)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Live-heap total sampled after quiescing: poll until the total is
/// unchanged across 20 consecutive 1 ms samples (capped at ~10 s).
/// Callers invoke this only after appends have stopped, when the
/// WAL index no longer grows; the standby prefill worker then holds
/// only small transient allocations (its zero buffer is static), so
/// the settled value is the retained index alone. The cap keeps a
/// hypothetically chatty background thread from hanging the test;
/// any residual jitter is far below the assert headroom.
fn settled_live() -> usize {
    let mut last = LIVE.load(Ordering::Relaxed);
    let mut stable = 0u32;
    for _ in 0..10_000 {
        std::thread::sleep(std::time::Duration::from_millis(1));
        let now = LIVE.load(Ordering::Relaxed);
        if now == last {
            stable += 1;
            if stable >= 20 {
                break;
            }
        } else {
            stable = 0;
            last = now;
        }
    }
    last
}

#[test]
fn retained_records_cost_a_few_bytes_each() {
    const RECORDS: u64 = 50_000;
    let dir = tempfile::tempdir().expect("tempdir");
    let config = WalConfig {
        segment_bytes: 256 * 1024,
        sync: WalSync::None,
    };
    let wal = Wal::open(dir.path(), config.clone()).expect("open");
    let append = |wal: &Wal, n: u64| {
        for _ in 0..n {
            wal.append(RecordKind::Noop, 1).expect("append");
        }
    };
    // Warm up: one-time buffers and the first segments.
    append(&wal, 10_000);
    let before = settled_live();
    append(&wal, RECORDS);
    let grown = settled_live().saturating_sub(before);
    let per_record = grown as f64 / RECORDS as f64;
    println!("{grown} live bytes for {RECORDS} records: {per_record:.2} B/record");
    assert!(wal.segment_infos().len() > 1, "expected several segments");
    assert!(per_record < 4.0, "{per_record:.2} live bytes per record");

    // The index rebuilt at open is as small and finds every record.
    drop(wal);
    let before_open = settled_live();
    let wal = Wal::open(dir.path(), config).expect("reopen");
    let held = settled_live().saturating_sub(before_open);
    let total = 10_000 + RECORDS;
    assert_eq!(wal.last_seq(), total);
    assert!(
        (held as u64) < 4 * total + 64 * 1024,
        "{held} bytes held after reopen for {total} records"
    );
    for seq in [1, 127, 128, 129, total / 2, total] {
        let record = wal.read_at(seq).expect("read").expect("present");
        assert_eq!(record.seq, seq);
    }
    drop(wal);

    // Negative control: plant a real per-record retention (64 live
    // bytes per record, retained in a Vec) and confirm the same
    // settled measurement + threshold catches it. The settled
    // snapshots and the 4.0 B/record assert above are only worth
    // keeping if they still fire on genuine growth.
    let before_plant = settled_live();
    let mut sink: Vec<Box<[u8; 64]>> = Vec::new();
    for _ in 0..RECORDS {
        sink.push(Box::new([7u8; 64]));
    }
    assert_eq!(sink.len() as u64, RECORDS);
    let planted = settled_live().saturating_sub(before_plant);
    let planted_per_record = planted as f64 / RECORDS as f64;
    println!(
        "planted control N={RECORDS}: {planted} live bytes retained, \
         {planted_per_record:.2} B/record (must trip the <4.0 assert)"
    );
    std::hint::black_box(&sink);
    assert!(
        planted_per_record >= 4.0,
        "measurement must catch planted per-record growth, got {planted_per_record:.2} B/record"
    );
    drop(sink);
}
