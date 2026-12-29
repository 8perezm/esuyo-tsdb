use super::*;

/// On-disk table handle: the Phase 1 [`Table`] behind a writer mutex,
/// plus a per-table partition cache (LRU by last use, bounded by
/// `EngineOptions::partition_cache_capacity`). Cached templates share
/// lazily-mapped columns and grouped indexes across queries; each query
/// takes a snapshot clone with a row-count watermark, so appends after
/// the snapshot are invisible to it. Writers bump the per-date
/// generation on append; snapshot acquisition validates generation +
/// live row count + closed flag and refreshes (extending cached grouped
/// indexes over the appended segment) when they diverge.
/// Buffer-only move flush hook for one [`DiskTable`] (R1): flushes and
/// drops the cached writer for the moving date without fsyncing the
/// source column files. See [`crate::tiering::MoveBufferHook`].
pub(super) struct DiskMoveBufferHook {
    pub(super) writers: std::sync::Weak<std::sync::Mutex<crate::table::WritersState>>,
}

impl crate::tiering::MoveBufferHook for DiskMoveBufferHook {
    fn drop_writer_buffers(&self, date: Date) -> Result<()> {
        // Lock discipline (deadlock fix): take ONLY the writer-cache
        // lock, never the owning `Mutex<Table>`. A writer blocked in
        // `TierRegistry::begin_write` on this date's finalization
        // fence still holds the table lock (catalog appends lock the
        // table before `Table::append` fences), while the mover is
        // inside that fence waiting for this hook to run — taking
        // the table lock here wedged both sides. The writer-cache
        // lock alone serializes against in-flight appends (they
        // hold it across their write), and a fenced writer has
        // written nothing yet, so dropping its cached writer here
        // is exact: its append reopens at the new tier location
        // once the fence opens. The date is marked dirty-evicted
        // (as `Table::drop_writer_for_date` did) so the next
        // `Table::flush` fsyncs the flushed column files by path;
        // a missing partition dir is a no-op there.
        let Some(writers) = self.writers.upgrade() else {
            return Ok(());
        };
        let mut state = crate::lock(&writers);
        if let Some(mut writer) = state.remove(date) {
            let flushed = writer.flush_buffers();
            state.mark_dirty(date);
            flushed?;
        }
        Ok(())
    }

    fn alive(&self) -> bool {
        self.writers.strong_count() > 0
    }
}

pub struct DiskTable {
    pub(super) table: std::sync::Mutex<Table>,
    /// Shared auto-seal/delete hold sets, captured from the wrapped
    /// `Table` at construction (the same `Arc`s the `Table` and all
    /// its clones use — mirroring `Table::writers_state`). #553:
    /// hold checks must NEVER take `table`'s mutex. The bg-vacuum
    /// publish rechecks the auto-seal hold while holding the writers
    /// lock, and appends hold the table mutex across `Table::append`
    /// (which then waits on the writers lock) — locking the table
    /// there inverted the order (writers -> table vs table ->
    /// writers) and deadlocked the node. Reading/writing these
    /// `Arc<Mutex<..>>` sets directly keeps the table mutex out of
    /// every hold path.
    pub(super) auto_seal_holds: Arc<Mutex<HashSet<Date>>>,
    pub(super) delete_holds: Arc<Mutex<HashMap<Date, usize>>>,
    /// Tier registry captured at wrap time (R5): `Table::set_tiers`
    /// only runs before a `DiskTable` is built, so snapshots and
    /// tier lookups read this `Arc` directly instead of locking the
    /// table and cloning the whole `Table` per call. `None` for
    /// handles built outside a `Database`.
    pub(super) tiers: Option<std::sync::Arc<crate::tiering::TierRegistry>>,
    pub(super) cache: std::sync::Mutex<PartitionCacheState>,
    pub(super) capacity: usize,
    /// Published (visible) row count per partition date — the atomic
    /// INSERT visibility watermark (design §2.3/§3.6). Seeded from
    /// physical column lengths at open (after recovery) and advanced
    /// only at statement/record publish points; physical rows beyond
    /// the watermark are invisible to snapshots. Physical storage is
    /// append-only between publishes, so `physical >= visible` is an
    /// invariant snapshots validate. Absent entry = not yet loaded:
    /// the first reader/writer lazy-loads it from physical lengths
    /// (writers pre-insert it before their first bytes land, so a
    /// concurrent reader can never lazy-load a mid-append tail).
    pub(super) visible: std::sync::Mutex<HashMap<Date, usize>>,
    /// Live tombstone state per partition (design §4.3/DELETE):
    /// sibling of `visible`. `Some(None)` = seeded absent (pointer
    /// absent or inert); an absent entry = not yet loaded (lazy load
    /// on first snapshot, like `visible`). Read-only handles refresh
    /// via pointer-compare on every snapshot (§4.3 D13). DELETE
    /// itself never moves `visible` — physical positions are stable.
    pub(super) deleted: std::sync::Mutex<HashMap<Date, Option<Arc<DeletedState>>>>,
    /// Published UPDATE overlay per partition (UPDATE design §4.3):
    /// the mirror of `deleted` — seeded lazily on first snapshot,
    /// refreshed by pointer-compare in read-only mode, swapped
    /// atomically by `publish_updated_batch` under the publish gate.
    pub(super) updated: std::sync::Mutex<HashMap<Date, Option<Arc<UpdatedState>>>>,
    /// Opened read-only (another process holds the writer lock):
    /// snapshots refresh the visible watermark from physical lengths
    /// on every read, preserving the pre-A1 serving semantics (the
    /// writer process's publish state is not shared with this one).
    pub(super) read_only: bool,
    /// Partitions recovery skipped as damaged (#468), captured at
    /// wrap time like `tiers`: the snapshot fast path must never
    /// reuse a cached template for a newly-registered damaged
    /// partition (the refresh path refuses via `Table::partition`).
    pub(super) damaged: Option<std::sync::Arc<crate::database::DamagedRegistry>>,
}

#[derive(Default)]
pub(super) struct PartitionCacheState {
    entries: HashMap<Date, CachedPartition>,
    generations: HashMap<Date, u64>,
    clock: u64,
    /// Cached `Table::partitions()` listing (Phase 7c Q12: a
    /// `read_dir` per query cost tens of µs even when warm). Cleared
    /// on every append/seal/invalidation — all catalog write paths
    /// bump generations there — and on cache clear. Partition dirs
    /// added by another process while the engine runs are picked up
    /// on reopen (single-writer contract).
    pub(super) dates: Option<Vec<Date>>,
}

pub(super) struct CachedPartition {
    template: Arc<Partition>,
    pub(super) row_count: usize,
    generation: u64,
    closed: bool,
    /// Tier-registry epoch at template build time: a tier switch
    /// bumps it, forcing a refresh (the template's path — and its
    /// reader pin — belong to the old tier location).
    tier_epoch: u64,
    last_used: u64,
}

// ---------------------------------------------------------------------------
// Test/fault-inject pause hook for reader-vs-SEAL races (design §11).
// When armed, a grouped snapshot acquisition pauses deterministically
// right after it has captured AND pinned every snapshot, so a test can
// SEAL in that window and prove the in-flight statement still reads its
// own generation instead of failing on a removed file. One-shot and
// table-scoped so parallel tests cannot consume each other's arm; a
// 60 s safety timeout keeps a wedged test from hanging the suite.
// ---------------------------------------------------------------------------

#[cfg(any(test, feature = "fault-inject"))]
static SNAPSHOT_PAUSE_ARMED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SNAPSHOT_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SNAPSHOT_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SNAPSHOT_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn arm_snapshot_pause_for(table: &str) {
    SNAPSHOT_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    SNAPSHOT_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    *crate::lock(&SNAPSHOT_PAUSE_TABLE) = Some(table.to_string());
    SNAPSHOT_PAUSE_ARMED.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn snapshot_pause_reached() -> bool {
    SNAPSHOT_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn release_snapshot_pause() {
    SNAPSHOT_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn snapshot_pause_after_acquire(table: &str) {
    if !SNAPSHOT_PAUSE_ARMED.load(std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&SNAPSHOT_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return; // armed for another statement; leave the arm in place
        }
    }
    if !SNAPSHOT_PAUSE_ARMED.swap(false, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    SNAPSHOT_PAUSE_REACHED.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !SNAPSHOT_PAUSE_RELEASE.load(std::sync::atomic::Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    SNAPSHOT_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(super) fn snapshot_pause_after_acquire(_table: &str) {}

/// A consistent on-disk partition snapshot for one query.
pub(crate) struct DiskSnapshot {
    pub partition: Arc<Partition>,
    pub row_count: usize,
    /// Tombstone state pinned with this snapshot (design §10.1):
    /// the query sees exactly this bitmap for its whole duration,
    /// even if a DELETE publishes newer tombstones mid-query.
    /// `None` = no live `.deleted` pointer (pre-DELETE behaviour).
    /// Physical (replication-verification) snapshots always carry
    /// `None` — they read stored rows, tombstoned or not.
    pub deleted: Option<Arc<DeletedState>>,
    /// UPDATE overlay pinned with this snapshot (UPDATE design §4.3):
    /// the query sees exactly this patch set for its whole duration.
    /// `None` = no live `.updated` pointer; physical snapshots always
    /// carry `None` (they read stored rows, patched or not).
    pub updated: Option<Arc<UpdatedState>>,
}

pub(super) fn watermark_mix(h: &mut u64, v: u64) {
    *h ^= v.wrapping_add(0x9e37_79b9_7f4a_7c15);
    *h = h.wrapping_mul(0x0000_0100_0000_01b3);
}

pub(super) fn watermark_mix_bytes(h: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        watermark_mix(h, u64::from(b));
    }
}

/// Mix a table's schema identity into a matview source fingerprint.
/// Any column add/drop/rename/retype/typmod change must move the
/// fingerprint even when the physical rewrite generation resets.
pub(super) fn watermark_mix_schema(h: &mut u64, schema: &[ColumnDef], schema_version: u64) {
    watermark_mix(h, schema_version);
    watermark_mix(h, schema.len() as u64);
    for col in schema {
        watermark_mix_bytes(h, col.name.as_bytes());
        watermark_mix_bytes(h, col.ty.as_str().as_bytes());
        watermark_mix(h, u64::from(col.id));
        watermark_mix(h, u64::from(col.typmod as u32));
    }
}

// Fault hook (test/fault-inject only): park the first stable-count
// attempt for one partition root between resolving its storage
// directory and reading the count, so a test can flip the generation
// (a background-seal publish) inside that window deterministically.
// Root-scoped like the bg-seal pause: the state is process-global, so
// only counts under the armed root park.
#[cfg(any(test, feature = "fault-inject"))]
static LIVE_COUNT_PAUSE_ROOT: Mutex<Option<std::path::PathBuf>> = Mutex::new(None);
#[cfg(any(test, feature = "fault-inject"))]
static LIVE_COUNT_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static LIVE_COUNT_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Arm the stable-count window pause for partition roots under `root`.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub(crate) fn arm_live_count_pause(root: &Path) {
    use std::sync::atomic::Ordering::SeqCst;
    *crate::lock(&LIVE_COUNT_PAUSE_ROOT) = Some(root.to_path_buf());
    LIVE_COUNT_PAUSE_RELEASE.store(false, SeqCst);
    LIVE_COUNT_PAUSE_REACHED.store(false, SeqCst);
}

/// Wait until a stable count parks inside the window (30 s safety).
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub(crate) fn wait_live_count_pause(timeout: std::time::Duration) -> bool {
    use std::sync::atomic::Ordering::SeqCst;
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if LIVE_COUNT_PAUSE_REACHED.load(SeqCst) {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    false
}

/// Release a parked stable count.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub(crate) fn release_live_count_pause() {
    LIVE_COUNT_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn pause_live_count_window(root: &Path, attempt: u32) {
    use std::sync::atomic::Ordering::SeqCst;
    if attempt != 0 {
        return;
    }
    let applies = {
        let scoped = crate::lock(&LIVE_COUNT_PAUSE_ROOT);
        scoped.as_ref().is_some_and(|t| root.starts_with(t))
    };
    if !applies {
        return;
    }
    LIVE_COUNT_PAUSE_REACHED.store(true, SeqCst);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !LIVE_COUNT_PAUSE_RELEASE.load(SeqCst) && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn pause_live_count_window(_root: &Path, _attempt: u32) {}

impl DiskTable {
    pub(super) fn lock(&self) -> std::sync::MutexGuard<'_, Table> {
        crate::lock(&self.table)
    }

    /// Whether `date` is auto-seal-held, WITHOUT taking the table
    /// mutex (#553 — see the `auto_seal_holds` field). Safe to call
    /// while holding the writers lock (vacuum publish recheck).
    pub(super) fn auto_seal_hold(&self, date: Date) -> bool {
        crate::lock(&self.auto_seal_holds).contains(&date)
    }

    /// Hold/release `date`'s auto-seal without the table mutex
    /// (same lock discipline as [`Self::auto_seal_hold`]).
    pub(super) fn set_auto_seal_hold(&self, date: Date, held: bool) {
        let mut holds = crate::lock(&self.auto_seal_holds);
        if held {
            holds.insert(date);
        } else {
            holds.remove(&date);
        }
    }

    /// Refcounted delete-hold set/release without the table mutex.
    pub(super) fn set_delete_hold(&self, date: Date, held: bool) {
        let mut holds = crate::lock(&self.delete_holds);
        if held {
            *holds.entry(date).or_insert(0) += 1;
        } else if let Some(count) = holds.get_mut(&date) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                holds.remove(&date);
            }
        }
    }

    pub(super) fn note_append(&self, date: Date) {
        let mut cache = crate::lock(&self.cache);
        *cache.generations.entry(date).or_insert(0) += 1;
        cache.dates = None;
    }

    pub(super) fn clear_cache(&self) {
        {
            let mut cache = crate::lock(&self.cache);
            cache.entries.clear();
            cache.generations.clear();
            cache.dates = None;
        }
        crate::lock(&self.deleted).clear();
        crate::lock(&self.updated).clear();
    }

    pub(super) fn invalidate_date(&self, date: Date) {
        {
            let mut cache = crate::lock(&self.cache);
            cache.entries.remove(&date);
            *cache.generations.entry(date).or_insert(0) += 1;
            cache.dates = None;
        }
        crate::lock(&self.deleted).remove(&date);
        crate::lock(&self.updated).remove(&date);
    }

    /// Tombstone state for `date` at `physical_rows` (design §4.3):
    /// seeded map hit in writable mode; lazy validated load on first
    /// use; pointer-compare refresh in read-only mode (the `.deleted`
    /// file is re-stated on every snapshot so a second writer's
    /// publish becomes visible without a restart — D13). Corrupt
    /// live pointers propagate as [`Error::CorruptColumnFile`].
    pub(super) fn deleted_state_for(
        &self,
        date: Date,
        partition_root: &Path,
        physical_rows: usize,
    ) -> Result<Option<Arc<DeletedState>>> {
        let seeded = crate::lock(&self.deleted).get(&date).cloned();
        let loaded = if self.read_only {
            // §5.2 step 4: with a strict manifest, the certified
            // overlay (reconstructed from its recorded pointer
            // bytes) is authoritative and the on-disk pointer —
            // possibly newer/uncertified — is ignored entirely.
            // #459: a strict manifest with a missing/corrupt
            // certified payload refuses here — never the uncertified
            // on-disk pointer fallback below.
            let view = match crate::types::read_schema_file(&partition_root.join(".schema")) {
                Ok(schema) => crate::manifest_recovery::read_only_manifest_view(
                    partition_root,
                    &crate::partition::resolve_storage_dir(partition_root),
                    &schema,
                )?,
                Err(_) => None,
            };
            match view {
                Some(v) => v.deleted,
                None => {
                    let cached = seeded.as_ref().and_then(|s| s.as_ref());
                    crate::partition::load_deleted_state_cached(
                        partition_root,
                        physical_rows as u64,
                        cached,
                    )?
                }
            }
        } else if let Some(state) = seeded {
            match &state {
                None => return Ok(state),
                Some(s) => {
                    // A layout event that bypassed this handle's
                    // invalidation (Table-level auto-seal flips
                    // CURRENT without a catalog generation bump)
                    // leaves the seeded state bound to the old
                    // generation/layout: its bits would tombstone
                    // the wrong rows in the new layout. Re-validate
                    // the binding on every seeded hit and reload
                    // from disk when it moved (the seal filters
                    // tombstones, so the reload normally finds the
                    // pointer gone/inert). Cost: one CURRENT read +
                    // one `.layout`/`.parted` derivation, only on
                    // partitions that carry tombstones.
                    let live_gen = crate::partition::live_generation_name(partition_root);
                    let layout = crate::partition::current_layout_desc(partition_root)?;
                    if s.gen_name == live_gen && s.layout == layout {
                        return Ok(state);
                    }
                    crate::partition::load_deleted_state(partition_root, physical_rows as u64)?
                }
            }
        } else {
            crate::partition::load_deleted_state(partition_root, physical_rows as u64)?
        };
        crate::lock(&self.deleted).insert(date, loaded.clone());
        Ok(loaded)
    }

    /// UPDATE overlay state for `date` at `physical_rows` (UPDATE
    /// design §4.3): the exact mirror of [`Self::deleted_state_for`]
    /// over the `updated` map — seeded hit with live gen/layout
    /// revalidation in writable mode, pointer-compare refresh in
    /// read-only mode, lazy validated load on first use.
    fn updated_state_for(
        &self,
        date: Date,
        partition_root: &Path,
        physical_rows: usize,
        schema: &[ColumnDef],
    ) -> Result<Option<Arc<UpdatedState>>> {
        let seeded = crate::lock(&self.updated).get(&date).cloned();
        let loaded = if self.read_only {
            // §5.2 step 4: certified manifest overlay wins over
            // the on-disk pointer (mirrors `deleted_state_for`).
            // #459: missing certified payload refuses (`?`), never
            // the uncertified on-disk fallback.
            let view = crate::manifest_recovery::read_only_manifest_view(
                partition_root,
                &crate::partition::resolve_storage_dir(partition_root),
                schema,
            )?;
            match view {
                Some(v) => v.updated,
                None => {
                    let cached = seeded.as_ref().and_then(|s| s.as_ref());
                    crate::partition::load_updated_state_cached(
                        partition_root,
                        physical_rows as u64,
                        schema,
                        cached,
                    )?
                }
            }
        } else if let Some(state) = seeded {
            match &state {
                None => return Ok(state),
                Some(s) => {
                    let live_gen = crate::partition::live_generation_name(partition_root);
                    let layout = crate::partition::current_layout_desc(partition_root)?;
                    if s.gen_name == live_gen && s.layout == layout {
                        return Ok(state);
                    }
                    crate::partition::load_updated_state(
                        partition_root,
                        physical_rows as u64,
                        schema,
                    )?
                }
            }
        } else {
            crate::partition::load_updated_state(partition_root, physical_rows as u64, schema)?
        };
        crate::lock(&self.updated).insert(date, loaded.clone());
        Ok(loaded)
    }

    /// Live row count of `date` read from a single resolved generation.
    ///
    /// A background-seal publish flips `CURRENT` and deletes the
    /// superseded generation's files without holding the table lock,
    /// so a plain construct-then-stat can resolve the old generation,
    /// lose its files to the publish, and read 0 for a healthy
    /// partition (missing column files stat as empty). Re-resolve
    /// after the read: if the generation moved under us, retry on
    /// the new one. Publishes are one-shot flips, so a few attempts
    /// converge; persistent flipping errors rather than guessing.
    pub(super) fn stable_live_row_count(&self, date: Date) -> Result<usize> {
        for attempt in 0..8 {
            let part = {
                let table = self.lock();
                table.partition(date)?
            };
            let resolved_at_open = part.storage_dir().to_path_buf();
            let root = part.path().to_path_buf();
            pause_live_count_window(&root, attempt);
            let rc = part.live_row_count()?;
            if crate::partition::resolve_storage_dir(&root) == resolved_at_open {
                return Ok(rc);
            }
            if attempt + 1 < 8 {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        Err(Error::TypeError(
            "partition generation changed repeatedly during row count".into(),
        ))
    }

    /// Current published row count for `date`, lazy-loading it from
    /// physical lengths when absent (the caller holds the handle's
    /// publish-read lock, or no publish is in flight). Read-only
    /// handles refresh from physical lengths on every call. Errors
    /// propagate: a lazy load against a corrupt partition must not
    /// silently publish a guessed count.
    pub(super) fn visible_count(&self, date: Date) -> Result<usize> {
        // Live files only ever hold committed rows (the COPY
        // frontend lands Segment files and merges at commit), so
        // physical lengths are the visibility truth here.
        if self.read_only {
            let physical = self.stable_live_row_count(date)?;
            crate::lock(&self.visible).insert(date, physical);
            return Ok(physical);
        }
        if let Some(v) = crate::lock(&self.visible).get(&date).copied() {
            return Ok(v);
        }
        let seeded = self.stable_live_row_count(date)?;
        let mut visible = crate::lock(&self.visible);
        Ok(*visible.entry(date).or_insert(seeded))
    }

    /// Pre-insert the visible entry for `date` (lazy-loading the
    /// pre-append count when absent) and return it. Writers call this
    /// BEFORE their first bytes land so a concurrent reader observes
    /// the pre-append watermark instead of lazy-loading a tail.
    pub(super) fn ensure_visible_entry(&self, date: Date) -> Result<usize> {
        self.visible_count(date)
    }

    /// Publish `rows` as the visible count for `date` (monotonic: a
    /// publish never lowers the watermark — idempotent replay of an
    /// already-covered append must not hide later rows; rollback via
    /// `truncate_partition_date` sets the absolute count instead).
    /// Caller holds the handle's publish-write lock. Bumps the cache
    /// generation so cached templates refresh at the new watermark.
    pub(super) fn publish_visible_inner(&self, date: Date, rows: usize) {
        {
            let mut visible = crate::lock(&self.visible);
            let entry = visible.entry(date).or_insert(rows);
            *entry = (*entry).max(rows);
        }
        self.note_append(date);
    }

    /// Set the visible count for `date` absolutely (rollback/truncate
    /// paths, where physical rows were just cut to match). Caller
    /// holds the handle's publish-write lock.
    pub(super) fn set_visible_inner(&self, date: Date, rows: usize) {
        crate::lock(&self.visible).insert(date, rows);
    }

    /// Snapshot of the visible-watermark map (ALTER handle swap
    /// carries watermarks over verbatim — row counts never change
    /// under ALTER, design §4.3 step 5).
    pub(crate) fn visible_map_snapshot(&self) -> HashMap<Date, usize> {
        crate::lock(&self.visible).clone()
    }

    /// Replace the visible-watermark map (ALTER swap seeding: the
    /// old handle's published counts, not a fresh physical scan —
    /// an unpublished in-place tail must stay invisible).
    pub(crate) fn seed_visible_map(&self, map: HashMap<Date, usize>) {
        *crate::lock(&self.visible) = map;
    }

    /// Snapshot of the seeded tombstone-state map (ALTER handle swap
    /// carries it over verbatim, exactly like the visible watermarks:
    /// row positions and tombstone bits do not change under ALTER,
    /// and `deleted_state_for` revalidates gen/layout on use).
    pub(crate) fn deleted_map_snapshot(&self) -> HashMap<Date, Option<Arc<DeletedState>>> {
        crate::lock(&self.deleted).clone()
    }

    /// Replace the seeded tombstone-state map (ALTER swap seeding).
    /// Without this the replacement handle starts with no tombstones
    /// seeded, so `live_row_count_fast` counts deleted rows as live
    /// until the first snapshot lazy-loads them (#230 review, #249
    /// follow-up: 5/600 ALTER-swap overcounts).
    pub(crate) fn seed_deleted_map(&self, map: HashMap<Date, Option<Arc<DeletedState>>>) {
        *crate::lock(&self.deleted) = map;
    }

    /// Set individual visible-watermark entries absolutely
    /// (snapshot-install seeding from the manifest's `visible`
    /// section, design §5.4): entries for dates not listed keep
    /// their physical-scan seeding.
    pub(crate) fn seed_visible_entries(&self, entries: &[(Date, usize)]) {
        let mut visible = crate::lock(&self.visible);
        for &(date, rows) in entries {
            visible.insert(date, rows);
        }
    }

    /// Flush and drop every cached column writer (ALTER/RENAME
    /// publish: writers hold old-generation paths open — on Windows
    /// they would block renames/deletes, and a stale writer could
    /// otherwise append into a superseded generation).
    pub(crate) fn drop_all_writers(&self) {
        self.lock().drop_all_writers();
    }

    /// Physical (watermark-bypassing) snapshot for `date`: a fresh,
    /// uncached partition at the live physical row count. Replication
    /// overlap verification reads through this so rows appended
    /// earlier in the same record (physical but not yet published)
    /// verify correctly. Caller holds the publish-read lock.
    pub(super) fn snapshot_physical_inner(&self, date: Date) -> Result<DiskSnapshot> {
        let table = self.lock();
        let p = table.partition(date)?;
        let rc = p.live_row_count()?;
        // Pin the generation's files/metadata while the table lock is
        // held: a concurrent SEAL removes the superseded files under
        // this same lock, so a later lazy column open in the scan would
        // otherwise fail with CorruptColumnFile.
        p.pin_snapshot_state();
        drop(table);
        p.set_row_count_hint(rc);
        Ok(DiskSnapshot {
            partition: Arc::new(p),
            row_count: rc,
            // Physical snapshot: replication verification reads
            // stored rows verbatim, tombstoned or not (§10.3
            // covers SQL readers; internal verification is not one).
            deleted: None,
            updated: None,
        })
    }

    /// Partition dates, cached across queries (Phase 7c Q12: a
    /// `read_dir` per query dominated point lookups). Invalidated on
    /// every catalog write path above; see `PartitionCacheState::dates`.
    pub(super) fn dates(&self) -> Result<Vec<Date>> {
        {
            let cache = crate::lock(&self.cache);
            if let Some(dates) = &cache.dates {
                return Ok(dates.clone());
            }
        }
        let dates = self.lock().partitions()?;
        let mut cache = crate::lock(&self.cache);
        // A concurrent write may have invalidated while we listed;
        // only populate when still empty.
        if cache.dates.is_none() {
            cache.dates = Some(dates.clone());
        }
        Ok(dates)
    }

    /// Snapshot `date` at the published watermark (`physical_only =
    /// false`, the query path) or at the live physical row count
    /// (`true`, replication verification). The caller holds the
    /// handle's publish-read lock (single `disk_snapshot`, or one
    /// grouped acquisition for a whole query) so the watermark cannot
    /// advance mid-acquisition. Cache entries keep tracking PHYSICAL
    /// row counts (template freshness); only the returned snapshot
    /// watermark is the visible count.
    /// Current tier-registry epoch for `date` (0 without tiering).
    /// R5: reads the registry captured at wrap time, and a hot-only
    /// registry (no tier to switch to, so the epoch never moves)
    /// answers 0 without touching the epochs lock — no tiering
    /// configured stays off every snapshot's lock path.
    fn tier_epoch(&self, date: Date) -> u64 {
        match &self.tiers {
            Some(registry) if !registry.is_hot_only() => registry.epoch(date),
            _ => 0,
        }
    }

    pub(super) fn snapshot_inner(&self, date: Date, physical_only: bool) -> Result<DiskSnapshot> {
        let visible = if physical_only {
            None
        } else {
            Some(self.visible_count(date)?)
        };
        let watermark = |physical: usize, part_path: &Path| -> Result<usize> {
            match visible {
                Some(v) if v > physical => {
                    // L2/H4: a missing partition directory is media loss
                    // / a missing tier root, not "corrupt column files".
                    if !part_path.is_dir() {
                        return Err(Error::TierUnavailable(format!(
                            "partition directory {} for {date} is missing (tier root \
                             missing/unmounted or data removed externally); visible rows \
                             {v} but no partition files are present",
                            part_path.display()
                        )));
                    }
                    Err(Error::CorruptColumnFile(format!(
                        "visible rows {v} exceed physical rows {physical} for partition {date} \
                         (column files truncated outside the publish path?)"
                    )))
                }
                Some(v) => Ok(v),
                None => Ok(physical),
            }
        };
        if self.capacity == 0 {
            // Hold the disk lock across the row-count read: unlocked,
            // it can race a concurrent column flush and observe torn
            // file lengths (Phase 7e flake).
            let table = self.lock();
            let mut p = table.partition(date)?;
            let rc_physical = p.scan_row_count(physical_only)?;
            p.pin_snapshot_state();
            drop(table);
            let rc = watermark(rc_physical, p.path())?;
            let deleted = if physical_only {
                None
            } else {
                self.deleted_state_for(date, p.path(), rc_physical)?
            };
            let updated = if physical_only {
                None
            } else {
                let schema = p.schema().to_vec();
                self.updated_state_for(date, p.path(), rc_physical, &schema)?
            };
            p.set_deleted_state(deleted.clone());
            p.set_updated_state(updated.clone());
            p.set_row_count_hint(rc);
            return Ok(DiskSnapshot {
                partition: Arc::new(p),
                row_count: rc,
                deleted,
                updated,
            });
        }
        // Fast path: cached template still current.
        let tier_epoch = self.tier_epoch(date);
        {
            let mut cache = crate::lock(&self.cache);
            let gen = cache.generations.get(&date).copied().unwrap_or(0);
            cache.clock += 1;
            let used = cache.clock;
            if let Some(entry) = cache.entries.get_mut(&date) {
                // Closed partitions are immutable under the engine
                // contract: appends to them fail, and every in-process
                // seal/close bumps this date's generation via
                // `invalidate_date`, so a closed entry at the current
                // generation needs no metadata revalidation (Phase 7c
                // Q12: per-column metadata + `.closed` probe cost
                // ~150-260µs/query warm). The CURRENT/storage_dir
                // check stays even for closed entries: a background
                // seal queued by a since-dropped engine can flip the
                // generation without bumping THIS handle's generation
                // (see the refresh-path reuse check below). Open
                // partitions keep the full check below (also catches
                // the Table-level auto-seal, which flips CURRENT for
                // older partitions without a catalog generation bump).
                let closed_current = entry.closed
                    && entry.generation == gen
                    && entry.tier_epoch == tier_epoch
                    && crate::partition::resolve_storage_dir(entry.template.path())
                        == entry.template.storage_dir();
                // `storage_dir` check: a seal flips CURRENT to a new
                // generation under the same row count — the template
                // must be refreshed when the live generation moved.
                // F3: visible snapshots never reuse a template whose
                // sidecar verdict failed — closed shortcut included.
                // #468: likewise never reuse a template for a
                // partition registered damaged since (the refresh
                // path below refuses via `Table::partition`).
                let damaged_cached = self
                    .damaged
                    .as_ref()
                    .is_some_and(|r| r.contains_raw(entry.template.path()));
                if !damaged_cached
                    && (closed_current
                        || (entry.generation == gen
                            && entry.tier_epoch == tier_epoch
                            && crate::partition::resolve_storage_dir(entry.template.path())
                                == entry.template.storage_dir()
                            && entry.template.scan_row_count(physical_only).ok()
                                == Some(entry.row_count)
                            && entry.template.is_closed() == entry.closed))
                    && (physical_only || entry.template.live_row_count().is_ok())
                {
                    entry.last_used = used;
                    let cached_path = entry.template.path().to_path_buf();
                    let rc = watermark(entry.row_count, &cached_path)?;
                    let deleted = if physical_only {
                        None
                    } else {
                        self.deleted_state_for(date, entry.template.path(), entry.row_count)?
                    };
                    let updated = if physical_only {
                        None
                    } else {
                        let schema = entry.template.schema().to_vec();
                        self.updated_state_for(
                            date,
                            entry.template.path(),
                            entry.row_count,
                            &schema,
                        )?
                    };
                    let mut snap = entry.template.snapshot_clone(rc);
                    snap.set_deleted_state(deleted.clone());
                    snap.set_updated_state(updated.clone());
                    return Ok(DiskSnapshot {
                        partition: Arc::new(snap),
                        row_count: rc,
                        deleted,
                        updated,
                    });
                }
            }
        }
        // Refresh path: flush writers and build a new template.
        // The row count is read while still holding the disk lock —
        // after `partition()` returns the lock would be dropped and
        // the unlocked length read could race a concurrent flush
        // (torn lengths, Phase 7e flake).
        let (mut fresh, rc) = {
            let table = self.lock();
            let fresh = table.partition(date)?;
            // F3: scan_row_count so a memoized sidecar bit-rot
            // verdict refuses visible snapshots here too (physical
            // snapshots keep pure metadata counts for replay).
            let rc = fresh.scan_row_count(physical_only)?;
            // Pin under the table lock so a SEAL cannot remove a column
            // file before the scan opens it, and cannot change `.attrs`
            // out from under this generation's row order.
            fresh.pin_snapshot_state();
            (fresh, rc)
        };
        let closed = fresh.is_closed();
        let mut cache = crate::lock(&self.cache);
        let gen = cache.generations.get(&date).copied().unwrap_or(0);
        if let Some(entry) = cache.entries.get(&date) {
            // `storage_dir` must match the freshly resolved template's:
            // a seal can flip CURRENT under the same row count /
            // cache generation / closed flag (e.g. a bg-seal job queued
            // by a dropped engine publishing after reopen, which
            // invalidates the OLD handle only). Reusing the pre-flip
            // template then scans rows in stale coordinates.
            if entry.row_count == rc
                && entry.generation == gen
                && entry.tier_epoch == tier_epoch
                && entry.closed == closed
                && entry.template.storage_dir() == fresh.storage_dir()
            {
                cache.clock += 1;
                let used = cache.clock;
                let entry = cache.entries.get_mut(&date).ok_or_else(|| {
                    Error::TypeError("internal: partition cache entry vanished".into())
                })?;
                entry.last_used = used;
                let cached_path2 = entry.template.path().to_path_buf();
                let rc_visible = watermark(rc, &cached_path2)?;
                let deleted = if physical_only {
                    None
                } else {
                    self.deleted_state_for(date, entry.template.path(), rc)?
                };
                let updated = if physical_only {
                    None
                } else {
                    let schema = entry.template.schema().to_vec();
                    self.updated_state_for(date, entry.template.path(), rc, &schema)?
                };
                let mut snap = entry.template.snapshot_clone(rc_visible);
                snap.set_deleted_state(deleted.clone());
                snap.set_updated_state(updated.clone());
                return Ok(DiskSnapshot {
                    partition: Arc::new(snap),
                    row_count: rc_visible,
                    deleted,
                    updated,
                });
            }
            if !closed
                && !entry.closed
                && rc >= entry.row_count
                && entry.template.storage_dir() == fresh.storage_dir()
            {
                let old_rows = entry.row_count;
                for (col, gi) in entry.template.cached_group_indexes() {
                    if gi.row_count() != old_rows {
                        continue;
                    }
                    if rc == old_rows {
                        fresh.seed_group_index(&col, gi);
                    } else if let Ok(syms) = fresh.symbol_column(&col) {
                        let seg = &syms[old_rows..rc.min(syms.len())];
                        if seg.len() == rc - old_rows {
                            if let Ok(extended) = gi.extended(seg, old_rows) {
                                fresh.seed_group_index(&col, Arc::new(extended));
                            }
                        }
                    }
                }
            }
        }
        let deleted = if physical_only {
            None
        } else {
            self.deleted_state_for(date, fresh.path(), rc)?
        };
        let updated = if physical_only {
            None
        } else {
            let schema = fresh.schema().to_vec();
            self.updated_state_for(date, fresh.path(), rc, &schema)?
        };
        fresh.set_deleted_state(deleted.clone());
        fresh.set_updated_state(updated.clone());
        fresh.set_row_count_hint(rc);
        let fresh_path = fresh.path().to_path_buf();
        let template = Arc::new(fresh);
        cache.clock += 1;
        let used = cache.clock;
        cache.entries.insert(
            date,
            CachedPartition {
                template: Arc::clone(&template),
                row_count: rc,
                generation: gen,
                closed,
                tier_epoch,
                last_used: used,
            },
        );
        while cache.entries.len() > self.capacity {
            let lru = cache
                .entries
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(d, _)| *d);
            match lru {
                Some(d) => {
                    cache.entries.remove(&d);
                }
                None => break,
            }
        }
        let rc_visible = watermark(rc, &fresh_path)?;
        let snap = template.snapshot_clone(rc_visible);
        Ok(DiskSnapshot {
            partition: Arc::new(snap),
            row_count: rc_visible,
            deleted,
            updated,
        })
    }
}

pub(crate) fn build_disk_columns(
    schema: &[ColumnDef],
    rows: &[Vec<Value>],
) -> Result<Vec<ColumnData>> {
    let mut columns = Vec::with_capacity(schema.len());
    for (idx, def) in schema.iter().enumerate() {
        let column = match def.ty {
            ColumnType::Bool => ColumnData::Bool(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Bool(b) => Ok(crate::types::bool_to_stored(Some(*b))),
                        Value::Null => Ok(crate::types::BOOL_NULL),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into BOOLEAN column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<u8>>>()?,
            ),
            ColumnType::Short => ColumnData::Short(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(SHORT_NULL),
                        Value::Long(v) => checked_short(*v),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into SMALLINT column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<i16>>>()?,
            ),
            ColumnType::Int => ColumnData::Int(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(INT_NULL),
                        Value::Long(v) => checked_int(*v),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into INTEGER column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<i32>>>()?,
            ),
            ColumnType::Long => ColumnData::Long(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(LONG_NULL),
                        Value::Long(v) => checked_long(*v),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into LONG column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<i64>>>()?,
            ),
            ColumnType::Real => ColumnData::Real(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(REAL_NULL),
                        Value::Float(f) => Ok(if f.is_nan() { REAL_NULL } else { *f as f32 }),
                        Value::Long(v) => Ok(*v as f32),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into REAL column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<f32>>>()?,
            ),
            ColumnType::Float => ColumnData::Float(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(FLOAT_NULL),
                        Value::Float(v) => Ok(*v),
                        Value::Long(v) => Ok(*v as f64),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into DOUBLE column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<f64>>>()?,
            ),
            ColumnType::Symbol => ColumnData::SymbolStr(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(None),
                        Value::Text(s) => Ok(Some(s.clone())),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into SYMBOL column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<Option<String>>>>()?,
            ),
            ColumnType::Timestamp => ColumnData::Timestamp(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(TIMESTAMP_NULL),
                        Value::Timestamp(v) => Ok(*v),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into TIMESTAMP column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<i64>>>()?,
            ),
            ColumnType::Uuid => ColumnData::Uuid(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(crate::types::UUID_NULL),
                        Value::Uuid(u) => u.checked(),
                        Value::Text(s) => crate::uuid::Uuid::parse(s)?.checked(),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into UUID column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<_>>>()?,
            ),
            ColumnType::Numeric => {
                let decimals: Vec<Option<Decimal>> = rows
                    .iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(None),
                        other => Ok(Some(value_to_decimal(other)?)),
                    })
                    .collect::<Result<Vec<Option<Decimal>>>>()?;
                if def.is_variable_numeric() {
                    // Variable tier keeps exact decimals; rounding through
                    // `to_fixed_coeff` would error for unconstrained / p>38
                    // typmods (and silently lose digits otherwise).
                    ColumnData::NumericVar(decimals)
                } else {
                    match def.precision() {
                        Some(p) if p >= 19 => ColumnData::Numeric16(
                            decimals
                                .iter()
                                .map(|d| match d {
                                    None => Ok(NUMERIC16_NULL),
                                    Some(d) => match d.to_fixed_coeff(def.typmod)? {
                                        FixedCoeff::F16(c) => Ok(c),
                                        FixedCoeff::F8(c) => Ok(i128::from(c)),
                                    },
                                })
                                .collect::<Result<Vec<i128>>>()?,
                        ),
                        _ => ColumnData::Numeric8(
                            decimals
                                .iter()
                                .map(|d| match d {
                                    None => Ok(NUMERIC8_NULL),
                                    Some(d) => match d.to_fixed_coeff(def.typmod)? {
                                        FixedCoeff::F8(c) => Ok(c),
                                        FixedCoeff::F16(_) => {
                                            Err(Error::Overflow("numeric field overflow".into()))
                                        }
                                    },
                                })
                                .collect::<Result<Vec<i64>>>()?,
                        ),
                    }
                }
            }
        };
        columns.push(column);
    }
    Ok(columns)
}
