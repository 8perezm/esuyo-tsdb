//! #335: a retained WAL record must not cost tens of bytes of live heap.
//! With the default retention the WAL is never purged, so whatever the
//! index holds per record grows with every write a server ever takes.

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
    let before = LIVE.load(Ordering::Relaxed);
    append(&wal, RECORDS);
    let grown = LIVE.load(Ordering::Relaxed).saturating_sub(before);
    let per_record = grown as f64 / RECORDS as f64;
    println!("{grown} live bytes for {RECORDS} records: {per_record:.2} B/record");
    assert!(wal.segment_infos().len() > 1, "expected several segments");
    assert!(per_record < 4.0, "{per_record:.2} live bytes per record");

    // The index rebuilt at open is as small and finds every record.
    drop(wal);
    let before_open = LIVE.load(Ordering::Relaxed);
    let wal = Wal::open(dir.path(), config).expect("reopen");
    let held = LIVE.load(Ordering::Relaxed).saturating_sub(before_open);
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
}
