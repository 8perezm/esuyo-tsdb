use super::*;

/// Rows streamed per chunk in builds/conversions (§4.3 uses 64k).
pub(super) const CHUNK_ROWS: usize = 65_536;

// ---------------------------------------------------------------------------
// Fault injection (mirrors `crate::cluster::set_seal_fault`)
// ---------------------------------------------------------------------------

/// Fault point 1: mid-build (after a partition's tmp build).
pub const ALTER_FAULT_MID_BUILD: u32 = 1;
/// Fault point 2: after delta-copy + `.alter-complete` marker.
pub const ALTER_FAULT_AFTER_MARKER: u32 = 2;
/// Fault point 3: after tmp→gen rename, before the CURRENT flip.
pub const ALTER_FAULT_PRE_FLIP: u32 = 3;
/// Fault point 4: after a partition's CURRENT flip.
pub const ALTER_FAULT_AFTER_FLIP: u32 = 4;
/// Fault point 5: mid schema/attrs rewrites (after first partition).
pub const ALTER_FAULT_MID_SCHEMA: u32 = 5;
/// Fault point 6: mid table rename (after first directory rename).
pub const ALTER_FAULT_MID_RENAME: u32 = 6;

#[allow(dead_code)] // read only under cfg(test)/fault-inject
static ALTER_FAULT_POINT: AtomicU32 = AtomicU32::new(0);

/// Arm a fault at ALTER checkpoint `point` (0 = disarmed). The fault is
/// sticky: it fires at every matching checkpoint until explicitly
/// disarmed with `set_alter_fault(0)`.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_alter_fault(point: u32) {
    ALTER_FAULT_POINT.store(point, Ordering::SeqCst);
}

/// Whether an ALTER fault is currently armed (test-only).
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn alter_fault_armed() -> bool {
    ALTER_FAULT_POINT.load(Ordering::SeqCst) != 0
}

/// Deterministic pause at the end of the leader ALTER prebuild
/// (all partitions built, nothing proposed yet): the kill point
/// tests exercise without timing luck. Armed only by the
/// `ESUYO_ALTER_PAUSE_FILE` environment variable and only in
/// test/fault-inject builds — production binaries compile this to
/// a no-op. While armed the hook creates the named file, then
/// blocks until the file is removed (or 10 minutes pass).
#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn alter_prebuild_pause_hook() {
    let Ok(path) = std::env::var("ESUYO_ALTER_PAUSE_FILE") else {
        return;
    };
    let path = PathBuf::from(path);
    if fs::write(&path, b"alter prebuild paused\n").is_err() {
        return;
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
    while path.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(super) fn alter_prebuild_pause_hook() {}

/// Deterministic pause inside ALTER publish, after the
/// `.alter-complete` marker is durable and before the tmp→gen
/// rename/flip (the post-commit crash window). Armed only by the
/// `ESUYO_ALTER_PUBLISH_PAUSE_FILE` environment variable and only
/// in test/fault-inject builds: while the named file exists the
/// hook blocks (10-minute cap); deleting it releases the publish.
/// Production binaries compile this to a no-op.
#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn alter_publish_pause_hook() {
    let Ok(path) = std::env::var("ESUYO_ALTER_PUBLISH_PAUSE_FILE") else {
        return;
    };
    let path = PathBuf::from(path);
    if !path.exists() {
        return;
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(600);
    while path.exists() && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(super) fn alter_publish_pause_hook() {}

pub(super) fn fault_checkpoint(point: u32) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        // Deliberately sticky (no store(0) here): a one-shot fault could be
        // consumed by a background ALTER of a concurrent test before the
        // test that armed it reached its own checkpoint, so that ALTER
        // unexpectedly succeeded. Keeping the fault armed until the test
        // disarms it means the intended ALTER always sees the fault too.
        if ALTER_FAULT_POINT.load(Ordering::SeqCst) == point {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                format!("injected ALTER fault at checkpoint {point}"),
            )));
        }
    }
    let _ = point;
    Ok(())
}

// Deterministic pause point for the unit regression proving an ALTER
// publish (done holding the commit lock + publish gate, ending in the
// catalog-locked handle swap) cannot deadlock against a concurrent
// `BEGIN` whose live-count snapshot takes the publish gate (read):
// the pause fires right after the publish gate is taken, so the test
// can run the BEGIN to its blocking point deterministically.
#[cfg(test)]
static ALTER_PUBLISH_PAUSE_ARMED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
static ALTER_PUBLISH_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
static ALTER_PUBLISH_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(test)]
static ALTER_PUBLISH_PAUSE_TABLE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

/// Serializes the pause-hook tests (BEGIN/gather races below): the pause
/// statics are process-global, so two paused publishes at once would
/// steal each other's arming. Hold for a whole test.
#[cfg(test)]
pub(crate) static ALTER_PUBLISH_PAUSE_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
pub(crate) fn arm_alter_publish_pause_for(table: &str) {
    ALTER_PUBLISH_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    ALTER_PUBLISH_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&ALTER_PUBLISH_PAUSE_TABLE) = Some(table.to_string());
    ALTER_PUBLISH_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(test)]
pub(crate) fn alter_publish_pause_reached() -> bool {
    ALTER_PUBLISH_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(test)]
pub(crate) fn release_alter_publish_pause() {
    ALTER_PUBLISH_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(test)]
pub(super) fn alter_publish_pause_after_gate(table: &str) {
    if !ALTER_PUBLISH_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&ALTER_PUBLISH_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !ALTER_PUBLISH_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    ALTER_PUBLISH_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !ALTER_PUBLISH_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    ALTER_PUBLISH_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(test))]
pub(super) fn alter_publish_pause_after_gate(_table: &str) {}

// ---------------------------------------------------------------------------
// txid allocation (process-wide; ALTERs are rare vs COPY txids)
// ---------------------------------------------------------------------------

static ALTER_TXID_COUNTER: AtomicU64 = AtomicU64::new(0);
static ALTER_TXID_BASE: std::sync::OnceLock<u64> = std::sync::OnceLock::new();

/// A fresh ALTER/RENAME/REPAIR txid, unique across processes by
/// construction (time-nanos ^ pid seed + atomic counter).
pub(crate) fn next_alter_txid() -> u64 {
    let base = *ALTER_TXID_BASE.get_or_init(|| {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        nanos ^ ((std::process::id() as u64) << 32) ^ 0xA17E_0000
    });
    base.wrapping_add(ALTER_TXID_COUNTER.fetch_add(1, Ordering::SeqCst))
        .max(1)
}
