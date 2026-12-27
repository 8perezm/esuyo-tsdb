use super::*;

/// Arm the one-shot flush fault (see above).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_flush_buffers_fault() {
    FLUSH_BUFFERS_FAIL_NEXT.with(|c| c.set(true));
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn flush_buffers_fault_check() -> Result<()> {
    let armed = FLUSH_BUFFERS_FAIL_NEXT.with(|c| c.replace(false));
    if armed {
        return Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "injected flush_buffers failure (simulated ENOSPC)",
        )));
    }
    Ok(())
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(super) fn flush_buffers_fault_check() -> Result<()> {
    Ok(())
}

/// Arm the column-write fault hook on the calling thread: the next
/// `after_successful_writes` column writes succeed and the following
/// one fails with an injected I/O error (the hook then
/// auto-disables). Pass `-1` to disarm. Compiled only under
/// `cfg(test)` or the `fault-inject` feature; production binaries
/// never carry it (see `Wal::set_fault_fsync`).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_column_write_fault(after_successful_writes: i64) {
    COLUMN_WRITE_FAIL_AFTER.with(|c| c.set(after_successful_writes));
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn column_write_fault_check() -> Result<()> {
    COLUMN_WRITE_FAIL_AFTER.with(|c| {
        let cur = c.get();
        if cur < 0 {
            return Ok(());
        }
        if cur == 0 {
            c.set(-1);
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "injected column write failure (simulated ENOSPC)",
            )));
        }
        c.set(cur - 1);
        Ok(())
    })
}

/// Arm the one-shot partition-truncate fault on the calling thread:
/// the next `truncate_partition_to` fails with an injected I/O error.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_partition_truncate_fault() {
    TRUNCATE_FAIL_NEXT.with(|c| c.set(true));
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn truncate_fault_check() -> Result<()> {
    let armed = TRUNCATE_FAIL_NEXT.with(|c| c.replace(false));
    if armed {
        return Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "injected partition truncate failure",
        )));
    }
    Ok(())
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(super) fn truncate_fault_check() -> Result<()> {
    Ok(())
}

/// Arm/disarm sync recording on the calling thread.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_sync_recording(on: bool) {
    SYNC_RECORDING.with(|c| c.set(on));
}

/// Whether the calling thread records synced files.
#[cfg(any(test, feature = "fault-inject"))]
pub(crate) fn sync_recording() -> bool {
    SYNC_RECORDING.with(|c| c.get())
}

/// Drain the calling thread's synced-file log (in sync order).
#[cfg(any(test, feature = "fault-inject"))]
pub fn take_synced_files() -> Vec<PathBuf> {
    SYNCED_FILES.with(|v| std::mem::take(&mut *v.borrow_mut()))
}

pub(crate) fn record_synced_file(path: &Path) {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        if SYNC_RECORDING.with(|c| c.get()) {
            SYNCED_FILES.with(|v| v.borrow_mut().push(path.to_path_buf()));
        }
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    let _ = path;
}

// ---------------------------------------------------------------------------
// Test/fault-inject pause hook for append-vs-MOVE ordering (H1): when
// armed for a table, an append pauses inside `append_inner` (with its
// `TierWriteGuard` already held) so a test can start a MOVE and prove
// the move waits for the suspended append instead of straddling it.
// One-shot, table-scoped, 60 s safety timeout.
// ---------------------------------------------------------------------------

#[cfg(any(test, feature = "fault-inject"))]
static SYNC_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SYNC_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SYNC_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SYNC_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

/// Arm the one-shot sync pause for `table`: the next
/// `sync_partition_files` for that table pauses after resolving the
/// partition path (and confirming the storage dir exists) but before
/// opening any column file, so a test can relocate/delete the source
/// partition exactly in the resolve->open window of a dirty-sync.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn arm_sync_pause_for(table: &str) {
    SYNC_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    SYNC_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&SYNC_PAUSE_TABLE) = Some(table.to_string());
    SYNC_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn sync_pause_reached() -> bool {
    SYNC_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn release_sync_pause() {
    SYNC_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn sync_pause_checkpoint(table: &str) {
    if !SYNC_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&SYNC_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !SYNC_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    SYNC_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !SYNC_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    SYNC_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(super) fn sync_pause_checkpoint(_table: &str) {}

#[cfg(any(test, feature = "fault-inject"))]
static APPEND_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static APPEND_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static APPEND_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static APPEND_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn arm_append_pause_for(table: &str) {
    APPEND_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    APPEND_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&APPEND_PAUSE_TABLE) = Some(table.to_string());
    APPEND_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn append_pause_reached() -> bool {
    APPEND_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn release_append_pause() {
    APPEND_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn append_pause_checkpoint(table: &str) {
    if !APPEND_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&APPEND_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !APPEND_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    APPEND_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !APPEND_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    APPEND_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(super) fn append_pause_checkpoint(_table: &str) {}

// Test-only one-shot pause INSIDE `append_inner` AFTER the writer
// is acquired (cached or freshly opened) and BEFORE `write_batch`,
// with the writers lock and the per-partition writer guard (#264)
// held — the exact window of the reviewer's
// `review_flip_mid_append_loses_rows` (#264): a generation switch
// publisher must block on the guard until this append completes.
#[cfg(any(test, feature = "fault-inject"))]
static MID_APPEND_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static MID_APPEND_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static MID_APPEND_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static MID_APPEND_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

/// Arm the one-shot mid-append pause for `table`.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_mid_append_pause_for(table: &str) {
    MID_APPEND_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    MID_APPEND_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&MID_APPEND_PAUSE_TABLE) = Some(table.to_string());
    MID_APPEND_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn mid_append_pause_reached() -> bool {
    MID_APPEND_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_mid_append_pause() {
    MID_APPEND_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn mid_append_pause_checkpoint(table: &str) {
    if !MID_APPEND_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&MID_APPEND_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !MID_APPEND_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    MID_APPEND_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !MID_APPEND_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    MID_APPEND_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(super) fn mid_append_pause_checkpoint(_table: &str) {}

/// Serializes every test that arms the process-global mid-append
/// pause (one table slot): parallel tests would overwrite each
/// other's armed table name and un-park the wrong append.
#[cfg(test)]
pub(crate) static WRITER_GUARD_TEST_SERIAL: Mutex<()> = Mutex::new(());

/// Lock [`WRITER_GUARD_TEST_SERIAL`] (poison-tolerant via
/// [`crate::lock`]).
#[cfg(test)]
pub(crate) fn writer_guard_test_serial() -> std::sync::MutexGuard<'static, ()> {
    crate::lock(&WRITER_GUARD_TEST_SERIAL)
}

// Test-only one-shot pause INSIDE `open_writer`, after the storage
// directory resolution and torn-append recovery but before the
// column-file opens, so a test can flip `CURRENT` to a successor
// generation (and delete the superseded one) exactly in the
// resolve->open window of a writer open. Table-scoped, one-shot,
// 60 s safety timeout, mirroring the append pause above.
#[cfg(any(test, feature = "fault-inject"))]
static OPEN_WRITER_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static OPEN_WRITER_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static OPEN_WRITER_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static OPEN_WRITER_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

/// Arm the one-shot open-writer pause for `table`.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_open_writer_pause_for(table: &str) {
    OPEN_WRITER_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    OPEN_WRITER_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&OPEN_WRITER_PAUSE_TABLE) = Some(table.to_string());
    OPEN_WRITER_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn open_writer_pause_reached() -> bool {
    OPEN_WRITER_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_open_writer_pause() {
    OPEN_WRITER_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn open_writer_pause_checkpoint(table: &str) {
    if !OPEN_WRITER_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&OPEN_WRITER_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !OPEN_WRITER_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    OPEN_WRITER_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !OPEN_WRITER_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    OPEN_WRITER_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(super) fn open_writer_pause_checkpoint(_table: &str) {}

// Test-only one-shot pause INSIDE `truncate_partition_to`, after the
// storage directory resolution and before the `set_len` loop, so a
// test can flip `CURRENT` to a successor generation (and delete the
// superseded one) exactly in the resolve->truncate window (#274).
// Table-scoped, one-shot, 60 s safety timeout, mirroring the open
// pause above. Tests that arm it hold `writer_guard_test_serial`.
#[cfg(any(test, feature = "fault-inject"))]
static TRUNCATE_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static TRUNCATE_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static TRUNCATE_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static TRUNCATE_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

/// Arm the one-shot truncate pause for `table`.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_truncate_pause_for(table: &str) {
    TRUNCATE_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    TRUNCATE_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&TRUNCATE_PAUSE_TABLE) = Some(table.to_string());
    TRUNCATE_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn truncate_pause_reached() -> bool {
    TRUNCATE_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_truncate_pause() {
    TRUNCATE_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn truncate_pause_checkpoint(table: &str) {
    if !TRUNCATE_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&TRUNCATE_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !TRUNCATE_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    TRUNCATE_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !TRUNCATE_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    TRUNCATE_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(super) fn truncate_pause_checkpoint(_table: &str) {}

#[cfg(any(test, feature = "fault-inject"))]
static LAYOUT_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static LAYOUT_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static LAYOUT_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static LAYOUT_PAUSE_TARGET: Mutex<Option<(String, String)>> = Mutex::new(None);

/// Arm the one-shot layout pause for (`table`, `op`): the next
/// layout-touching by-path operation (`close` / `seal` / `compress`
/// prepare / `vacuum` prepare) for that table pauses right after it
/// resolves the partition path (with its tier write guard already
/// held), so a test can run a real MOVE exactly in the
/// resolve->use window (#250).
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn arm_layout_pause_for(table: &str, op: &str) {
    LAYOUT_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    LAYOUT_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&LAYOUT_PAUSE_TARGET) = Some((table.to_string(), op.to_string()));
    LAYOUT_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn layout_pause_reached() -> bool {
    LAYOUT_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn release_layout_pause() {
    LAYOUT_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn layout_pause_checkpoint(table: &str, op: &str) {
    if !LAYOUT_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&LAYOUT_PAUSE_TARGET);
        if armed_for.as_ref().map(|(t, o)| (t.as_str(), o.as_str())) != Some((table, op)) {
            return;
        }
    }
    if !LAYOUT_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    LAYOUT_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !LAYOUT_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    LAYOUT_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(super) fn layout_pause_checkpoint(_table: &str, _op: &str) {}

#[cfg(test)]
pub(super) fn reset_ts_scan_counters() {
    TS_FULL_SCANS.with(|c| c.set(0));
    TS_TAIL_READS.with(|c| c.set(0));
}

#[cfg(test)]
pub(super) fn ts_full_scans() -> u64 {
    TS_FULL_SCANS.with(|c| c.get())
}

#[cfg(test)]
pub(super) fn ts_tail_reads() -> u64 {
    TS_TAIL_READS.with(|c| c.get())
}
