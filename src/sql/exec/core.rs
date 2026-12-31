use super::*;

/// Test-only switch: when disarmed, the symbol+bucket fast paths decline
/// and the same SQL runs through the materialised generic aggregation
/// path. Enabled in production; see `tests/bars_sym_bucket_differential.rs`.
#[cfg(feature = "fault-inject")]
static BARS_FASTPATH_ENABLED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(true);
#[cfg(feature = "fault-inject")]
pub fn set_bars_fastpath_enabled(enabled: bool) {
    BARS_FASTPATH_ENABLED.store(enabled, std::sync::atomic::Ordering::Relaxed);
}
#[cfg(feature = "fault-inject")]
pub(crate) fn bars_fastpath_enabled() -> bool {
    BARS_FASTPATH_ENABLED.load(std::sync::atomic::Ordering::Relaxed)
}
#[cfg(feature = "fault-inject")]
static BARS_FASTPATH_HITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
#[cfg(feature = "fault-inject")]
pub fn bars_fastpath_hits() -> u64 {
    BARS_FASTPATH_HITS.load(std::sync::atomic::Ordering::Relaxed)
}
#[cfg(feature = "fault-inject")]
pub fn reset_bars_fastpath_hits() {
    BARS_FASTPATH_HITS.store(0, std::sync::atomic::Ordering::Relaxed);
}
#[cfg(feature = "fault-inject")]
pub(crate) fn note_bars_fastpath_hit() {
    BARS_FASTPATH_HITS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
}

/// `ESUYO_EXEC_PROFILE=1` phase timers for the window/materialise
/// paths (Phase 7d item 5). Checked once per query phase, never
/// per row, so the fields cost nothing on the hot path when off.
pub(super) fn exec_profile_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("ESUYO_EXEC_PROFILE").is_some())
}

#[inline]
pub(super) fn kept(mask: &MaskPred<'_>, i: usize) -> bool {
    mask.test(i)
}

pub(super) fn rev_cmp_local(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        BinaryOp::LtEq => BinaryOp::GtEq,
        other => other,
    }
}

/// Cancellation probe re-exported for the roles commit sequencer
/// (R5-4), which polls the token while waiting for its proposal turn.
pub(crate) fn check_token_pub(cancel: Option<&CancelToken>) -> Result<()> {
    check_token(cancel)
}

/// Raft mode cannot allocate serial values safely: `SeqAlloc` is not a
/// proposed Raft command, so after a leader change the new leader would
/// count from its own state and hand out ids already handed out by the old
/// leader. Rather than risk duplicates we refuse serial columns in Raft
/// mode with [`Error::Unsupported`] (SQLSTATE `0A000`) — both when creating
/// them and when ingesting into a table that already carries one (e.g. a
/// table created before this node joined the cluster).
pub(crate) fn reject_serial_in_raft(engine: &crate::Engine, schema: &[ColumnDef]) -> Result<()> {
    if engine.replication().is_some_and(|s| s.is_raft_mode())
        && schema
            .iter()
            .any(|c| matches!(c.default, Some(ColumnDefault::NextVal(_))))
    {
        return Err(Error::Unsupported(
            "serial columns are not supported in Raft mode; use standalone or manual replication"
                .into(),
        ));
    }
    Ok(())
}

/// Secondary unique-index definitions for the UNIQUE constraints a
/// CREATE TABLE declared, in declaration order. The constraint name
/// is the index name (PostgreSQL's backing-index naming), so error
/// messages and ON CONFLICT arbiter inference work unchanged.
pub(super) fn unique_constraint_index_defs(
    table: &str,
    enforcement: &super::super::catalog_meta::EnforcementState,
) -> Vec<super::super::indexes::IndexDef> {
    enforcement
        .uniques
        .iter()
        .map(|u| super::super::indexes::IndexDef {
            name: u.name.clone(),
            table: table.to_string(),
            descending: vec![false; u.columns.len()],
            columns: u.columns.clone(),
            unique: true,
        })
        .collect()
}

/// Refuse a unique-constraint index name that is already taken by an
/// index, table or view (relations share one namespace), and verify
/// every definition round-trips through the canonical SQL spelling
/// apply will re-parse — the same gates CREATE UNIQUE INDEX applies.
/// Indexes belonging to `replacing` (an OR REPLACE target whose drop
/// rides the same batch) do not clash.
pub(super) fn check_unique_constraint_names(
    engine: &crate::Engine,
    defs: &[super::super::indexes::IndexDef],
    replacing: Option<&str>,
) -> Result<()> {
    let replaced_names: Vec<String> = match replacing {
        Some(t) => engine
            .indexes_for_table(t)
            .iter()
            .map(|i| i.def.name.clone())
            .collect(),
        None => Vec::new(),
    };
    for def in defs {
        let rendered = def.definition_sql();
        let parsed = super::super::indexes::IndexDef::parse_definition(&rendered)?;
        if parsed != *def {
            return Err(Error::TypeError(format!(
                "index definition {rendered:?} does not round-trip"
            )));
        }
        let index_clash = engine.index_exists(&def.name) && !replaced_names.contains(&def.name);
        let table_clash = engine.table_exists(&def.name)
            && !matches!(replacing, Some(t) if t.eq_ignore_ascii_case(&def.name));
        if index_clash || table_clash || engine.view_exists(&def.name) {
            return Err(Error::TableExists(def.name.clone()));
        }
    }
    Ok(())
}

/// #307: drop dates holding no physical rows (no partition, or a
/// zero-row partition) from a maintenance statement's targets.
/// SEAL/COMPRESS on such a date create nothing and report success
/// with 0 rows affected, like VACUUM — sealing/compressing them
/// materialised a `.schema`-less skeleton that poisoned the next
/// ALTER. Physical (not visible) rows decide: an all-tombstoned
/// partition still seals (vacuum-on-seal) and compresses.
pub(super) fn dates_with_physical_rows(
    handle: &TableHandle,
    dates: Vec<crate::types::Date>,
) -> Result<Vec<crate::types::Date>> {
    let mut out = Vec::with_capacity(dates.len());
    for d in dates {
        if handle.physical_row_count_for_date(d)? > 0 {
            out.push(d);
        }
    }
    Ok(out)
}

/// Settle every in-flight layout job (seal/vacuum/compress) for
/// `(table, dates)` WITHOUT holding the write gate/barrier or the
/// repl write lock (#404 F2). Explicit SEAL/VACUUM statements call
/// this gate-free before capturing their log fences, so INSERTs
/// keep flowing while a previous partition build finishes; the
/// under-gate recheck (plus the non-blocking `any_layout_inflight`
/// guard) then proves no publish can land between the recheck and
/// the log write. Must be called holding no commit/layout guard a
/// publish needs.
pub(super) fn settle_layout_partitions(
    engine: &crate::Engine,
    table_name: &str,
    dates: &[crate::types::Date],
    cancel: Option<&CancelToken>,
) -> Result<()> {
    if let Some(root) = engine.root() {
        let targets: Vec<(String, crate::types::Date)> =
            dates.iter().map(|d| (table_name.to_string(), *d)).collect();
        crate::bg_seal::wait_partitions_settled_cancellable(root, &targets, &|| {
            check_token(cancel)
        })?;
        crate::bg_vacuum::wait_partitions_settled_cancellable(root, &targets, &|| {
            check_token(cancel)
        })?;
        crate::bg_compress::wait_partitions_settled_cancellable(root, &targets, &|| {
            check_token(cancel)
        })?;
    } else {
        check_token(cancel)?;
    }
    Ok(())
}

/// Non-blocking snapshot: is any layout job (seal/vacuum/compress)
/// for these partitions in flight right now? Called under the gate
/// only to decide "log now" vs "drop the gate, settle gate-free,
/// recapture" (#404 F2) — never to wait.
pub(super) fn any_layout_inflight(
    engine: &crate::Engine,
    targets: &[(String, crate::types::Date)],
) -> bool {
    let Some(root) = engine.root() else {
        return false;
    };
    crate::bg_seal::any_inflight(root, targets)
        || crate::bg_vacuum::any_inflight(root, targets)
        || crate::bg_compress::any_inflight(root, targets)
}

/// Whether `dates` spans more than one distinct day.
pub(super) fn spans_multiple_dates(dates: &[Date]) -> bool {
    let mut sorted = dates.to_vec();
    sorted.sort();
    sorted.dedup();
    sorted.len() > 1
}

// ---------------------------------------------------------------------------
// DELETE execution (design §§5-6, task 5 — standalone only)
// ---------------------------------------------------------------------------

/// Test/fault-inject pause at SELECT entry (#244): when armed for
/// a specific cancel token, `execute_select` pauses deterministically
/// after planning, before any chunk runs. A test can then cancel
/// the token *while the statement is provably in flight* (reached
/// flag set, result not yet sent) instead of sleeping a
/// baseline-derived fraction of a measured run and hoping the
/// query is still running. The pause polls the token and a release
/// flag, with a 60 s safety timeout so a wedged test cannot hang
/// the suite forever. One-shot and keyed by token identity, so
/// parallel statements can never consume another test's arm.
#[cfg(any(test, feature = "fault-inject"))]
pub(super) static QUERY_PAUSE_TOKEN: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static QUERY_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static QUERY_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
/// Engine-identity filter for the unkeyed arm (0 = any engine):
/// `arm_query_pause_next_for_engine` parks only statements running
/// on that engine, so parallel tests driving other engines in the
/// same process can never consume the arm.
#[cfg(any(test, feature = "fault-inject"))]
pub(super) static QUERY_PAUSE_ENGINE: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);
/// `esuyo_wait_for_seq` seq filter for the seq-keyed arm (0 = none):
/// `arm_query_pause_next_wait_for_seq` parks only a wait_for_seq
/// statement waiting on exactly this seq, on ANY engine. The
/// gateway cancel-forwarding test needs this because the gateway's
/// read routing may execute the pipeline's wait_for_seq on a
/// replica rather than the leader (random pick among eligible
/// replicas + a verify pass, src/gateway/session.rs), so an
/// engine-keyed arm on the leader may never be reached; the seq
/// argument (999999999) identifies the test's own statement on
/// whichever node runs it, and no other statement waits on it
/// (the gateway's own lag-verification waits use real, small seqs).
#[cfg(any(test, feature = "fault-inject"))]
pub(super) static QUERY_PAUSE_WAIT_SEQ: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by the pause tests
pub fn arm_query_pause_for_token(token: &CancelToken) {
    QUERY_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_WAIT_SEQ.store(0, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_ENGINE.store(0, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_TOKEN.store(
        token as *const CancelToken as usize,
        std::sync::atomic::Ordering::SeqCst,
    );
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by the pause tests
pub fn query_pause_reached() -> bool {
    QUERY_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by the pause tests
pub fn release_query_pause() {
    QUERY_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

/// Sentinel arm value for [`arm_query_pause_next`]: park the next
/// statement that reaches `execute_query`, whatever token it carries
/// (wire tests cannot know the server-side token in advance).
#[cfg(any(test, feature = "fault-inject"))]
pub(super) const QUERY_PAUSE_NEXT: usize = usize::MAX;

/// Arm the query pause for the *next* statement reaching
/// `execute_query`, regardless of its cancel token. Used by wire
/// tests (in-process server) to observe "statement in flight" as
/// state instead of sleeping a fixed delay before sending a
/// CancelRequest. One-shot, like the token-keyed arm.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by the pause tests
pub fn arm_query_pause_next() {
    QUERY_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_WAIT_SEQ.store(0, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_ENGINE.store(0, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_TOKEN.store(QUERY_PAUSE_NEXT, std::sync::atomic::Ordering::SeqCst);
}

/// Like [`arm_query_pause_next`], but only statements executing on
/// `engine` consume the arm. For tests running several engines in
/// one process (gateway clusters), where must-not-park statements
/// on sibling engines are the common case.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by the pause tests
pub fn arm_query_pause_next_for_engine(engine: &crate::Engine) {
    QUERY_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_WAIT_SEQ.store(0, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_ENGINE.store(
        engine as *const crate::Engine as usize,
        std::sync::atomic::Ordering::SeqCst,
    );
    QUERY_PAUSE_TOKEN.store(QUERY_PAUSE_NEXT, std::sync::atomic::Ordering::SeqCst);
}

/// Arm the query pause for the next `esuyo_wait_for_seq(seq, ..)`
/// statement, on any engine (#350). See `QUERY_PAUSE_WAIT_SEQ`.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: used by the pause tests
pub fn arm_query_pause_next_wait_for_seq(seq: u64) {
    QUERY_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_ENGINE.store(0, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_WAIT_SEQ.store(seq, std::sync::atomic::Ordering::SeqCst);
    QUERY_PAUSE_TOKEN.store(QUERY_PAUSE_NEXT, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn park_at_query_pause(cancel: Option<&CancelToken>) {
    QUERY_PAUSE_REACHED.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !QUERY_PAUSE_RELEASE.load(std::sync::atomic::Ordering::SeqCst) {
        if cancel.is_some_and(|_| check_token(cancel).is_err()) {
            break;
        }
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    QUERY_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
}

/// Seq-keyed pause entry for the `esuyo_wait_for_seq` intercept
/// (src/sql/mod.rs): parks only when the armed seq matches this
/// statement's seq, whatever engine it runs on (#350).
#[cfg(any(test, feature = "fault-inject"))]
pub(crate) fn query_pause_at_wait_for_seq(seq: u64, cancel: Option<&CancelToken>) {
    if QUERY_PAUSE_TOKEN.load(std::sync::atomic::Ordering::SeqCst) != QUERY_PAUSE_NEXT {
        return;
    }
    if QUERY_PAUSE_WAIT_SEQ.load(std::sync::atomic::Ordering::SeqCst) != seq {
        return; // armed for another wait_for_seq; leave the arm
    }
    if QUERY_PAUSE_TOKEN.swap(0, std::sync::atomic::Ordering::SeqCst) != QUERY_PAUSE_NEXT {
        return;
    }
    QUERY_PAUSE_WAIT_SEQ.store(0, std::sync::atomic::Ordering::SeqCst);
    park_at_query_pause(cancel);
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(crate) fn query_pause_at_wait_for_seq(_seq: u64, _cancel: Option<&CancelToken>) {}

// ---------------------------------------------------------------------------
// Atomic-batch crash-injection hooks (keyed upsert / CTAS batch flush).
// Mirrors the DELETE/UPDATE hooks above: a checkpoint returns an error
// instead of killing the process, and tests then drop + reopen the
// engine to stand in for the crash/restart boundary.
// ---------------------------------------------------------------------------

/// Arm point: the captured statement batch has NOT been logged yet.
/// A crash here leaves no trace: no update, no append, no table
/// (CTAS) — the statement is all-or-nothing aborted.
pub const BATCH_FAULT_BEFORE_LOG: u32 = 1;
/// Arm point: the batch frame/entry IS logged and applied; only the
/// client reply was interrupted. The statement committed; the fault
/// surfaces as outcome-unknown, exactly like a post-marker crash.
pub const BATCH_FAULT_AFTER_LOG: u32 = 2;

#[cfg(any(test, feature = "fault-inject"))]
static BATCH_FAULT_POINT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

/// Arm a one-shot atomic-batch fault (0 = disarms). Test/fault-inject only.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn set_batch_fault(point: u32) {
    BATCH_FAULT_POINT.store(point, std::sync::atomic::Ordering::SeqCst);
}

/// Disarm any armed atomic-batch fault. Test/fault-inject only.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn batch_fault_checkpoint_disarm() {
    BATCH_FAULT_POINT.store(0, std::sync::atomic::Ordering::SeqCst);
}

pub(crate) fn batch_fault_checkpoint(point: u32) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        if BATCH_FAULT_POINT.load(std::sync::atomic::Ordering::SeqCst) == point {
            BATCH_FAULT_POINT.store(0, std::sync::atomic::Ordering::SeqCst);
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                format!("injected atomic-batch fault at checkpoint {point}"),
            )));
        }
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    let _ = point;
    Ok(())
}

/// Deterministic pause inside the per-row-commit loops (fault-inject
/// only, #689 round 2): armed at an applied-row count, the statement
/// thread parks right after that many rows landed, letting a test
/// cancel the statement with a known applied count. Bounded so a
/// stranded test cannot spin a thread forever.
#[cfg(any(test, feature = "fault-inject"))]
static UPDATE_FROM_PAUSE_AT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(u64::MAX);
#[cfg(any(test, feature = "fault-inject"))]
static UPDATE_FROM_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static UPDATE_FROM_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_update_from_pause_after(applied: u64) {
    UPDATE_FROM_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    UPDATE_FROM_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    UPDATE_FROM_PAUSE_AT.store(applied, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn update_from_pause_reached() -> bool {
    UPDATE_FROM_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_update_from_pause() {
    UPDATE_FROM_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn pause_park(
    at: &std::sync::atomic::AtomicU64,
    reached: &std::sync::atomic::AtomicBool,
    release: &std::sync::atomic::AtomicBool,
    applied: u64,
) {
    if at.load(std::sync::atomic::Ordering::SeqCst) == applied {
        at.store(u64::MAX, std::sync::atomic::Ordering::SeqCst);
        reached.store(true, std::sync::atomic::Ordering::SeqCst);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
        while !release.load(std::sync::atomic::Ordering::SeqCst)
            && std::time::Instant::now() < deadline
        {
            std::thread::yield_now();
        }
        reached.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

#[cfg(any(test, feature = "fault-inject"))]
pub(crate) fn update_from_pause_checkpoint(applied: u64) {
    pause_park(
        &UPDATE_FROM_PAUSE_AT,
        &UPDATE_FROM_PAUSE_REACHED,
        &UPDATE_FROM_PAUSE_RELEASE,
        applied,
    );
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(crate) fn update_from_pause_checkpoint(_applied: u64) {}

/// Separate pause state for the ON CONFLICT standalone loop:
/// sharing `PER_ROW_PAUSE_*` let a parallel ON CONFLICT test in
/// the same binary steal a FROM/USING test's park (and vice
/// versa), observed in gate runs (#689 round 2).
#[cfg(any(test, feature = "fault-inject"))]
static ON_CONFLICT_PAUSE_AT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(u64::MAX);
#[cfg(any(test, feature = "fault-inject"))]
static ON_CONFLICT_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static ON_CONFLICT_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_on_conflict_pause_after(applied: u64) {
    ON_CONFLICT_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    ON_CONFLICT_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    ON_CONFLICT_PAUSE_AT.store(applied, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn on_conflict_pause_reached() -> bool {
    ON_CONFLICT_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_on_conflict_pause() {
    ON_CONFLICT_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub(crate) fn on_conflict_pause_checkpoint(applied: u64) {
    pause_park(
        &ON_CONFLICT_PAUSE_AT,
        &ON_CONFLICT_PAUSE_REACHED,
        &ON_CONFLICT_PAUSE_RELEASE,
        applied,
    );
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(crate) fn on_conflict_pause_checkpoint(_applied: u64) {}

/// DELETE…USING pause state (own family, #689 round 3 F5).
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_USING_PAUSE_AT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(u64::MAX);
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_USING_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static DELETE_USING_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_delete_using_pause_after(applied: u64) {
    DELETE_USING_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    DELETE_USING_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    DELETE_USING_PAUSE_AT.store(applied, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn delete_using_pause_reached() -> bool {
    DELETE_USING_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_delete_using_pause() {
    DELETE_USING_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub(crate) fn delete_using_pause_checkpoint(applied: u64) {
    pause_park(
        &DELETE_USING_PAUSE_AT,
        &DELETE_USING_PAUSE_REACHED,
        &DELETE_USING_PAUSE_RELEASE,
        applied,
    );
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(crate) fn delete_using_pause_checkpoint(_applied: u64) {}

/// Multi-table TRUNCATE pause state (own family, #689 round 3 F5).
#[cfg(any(test, feature = "fault-inject"))]
static TRUNCATE_PAUSE_AT: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(u64::MAX);
#[cfg(any(test, feature = "fault-inject"))]
static TRUNCATE_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static TRUNCATE_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_truncate_pause_after(applied: u64) {
    TRUNCATE_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    TRUNCATE_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    TRUNCATE_PAUSE_AT.store(applied, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn truncate_pause_reached() -> bool {
    TRUNCATE_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_truncate_pause() {
    TRUNCATE_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub(crate) fn truncate_pause_checkpoint(applied: u64) {
    pause_park(
        &TRUNCATE_PAUSE_AT,
        &TRUNCATE_PAUSE_REACHED,
        &TRUNCATE_PAUSE_RELEASE,
        applied,
    );
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(crate) fn truncate_pause_checkpoint(_applied: u64) {}

/// Per-row-commit statements (`UPDATE … FROM`, `DELETE … USING`,
/// #688 F5): rows applied by earlier iterations stay committed when
/// a later iteration fails, so a retryable error must not invite a
/// blind retry of the whole statement. With `applied == 0` the
/// error is unchanged; with rows applied, retry-safe variants
/// become `OutcomeUnknown` (40003). Atomicity is unchanged.
pub(crate) fn per_row_applied_failure(applied: u64, e: Error) -> Error {
    if applied > 0
        && matches!(
            e,
            Error::SchemaChanged(_)
                | Error::Cancelled(_)
                | Error::NotLeader(_)
                | Error::ReadOnlyReplica(_)
                | Error::LockNotAvailable(_)
                | Error::DeadlockDetected(_)
        )
    {
        Error::OutcomeUnknown(format!(
            "{applied} row(s) already applied by this statement before it \
             failed ({e}); check the table before retrying"
        ))
    } else {
        e
    }
}

/// Post-log batch faults surface as outcome-unknown: the batch frame
/// is durable and applied, so the statement cannot be un-committed.
pub(crate) fn batch_fault_after_log() -> Result<()> {
    batch_fault_checkpoint(BATCH_FAULT_AFTER_LOG).map_err(|e| {
        Error::OutcomeUnknown(format!(
            "atomic batch committed but was interrupted at the reply boundary ({e}); \
             the statement is durable and will be visible after restart"
        ))
    })
}

/// Expand one range into ordered chunk tasks.
pub(super) fn push_range_tasks<'a>(
    out: &mut Vec<MutationTask<'a>>,
    r: &std::ops::Range<usize>,
    rows: usize,
) {
    let mut start = r.start.min(rows);
    let end = r.end.min(rows);
    while start < end {
        let stop = (start + CHUNK_ROWS).min(end);
        out.push(MutationTask {
            kind: MutationTaskKind::Range(start..stop),
        });
        start = stop;
    }
}

/// Whether an expression can allocate a serial value. Such expressions
/// are order-sensitive: a parallel scan would allocate values in
/// nondeterministic order, so mutations containing one keep the original
/// sequential evaluation path (identical results, no surprises).
pub(super) fn expr_uses_sequence(expr: &Expr) -> bool {
    match expr {
        Expr::Default => true,
        Expr::Function { name, args, .. } => {
            matches!(name.as_str(), "nextval" | "currval" | "setval" | "lastval")
                || args.iter().any(expr_uses_sequence)
        }
        Expr::Unary { expr, .. } | Expr::Cast { expr, .. } | Expr::Extract { expr, .. } => {
            expr_uses_sequence(expr)
        }
        Expr::Binary { left, right, .. } | Expr::IsDistinctFrom { left, right, .. } => {
            expr_uses_sequence(left) || expr_uses_sequence(right)
        }
        Expr::IsNull { expr, .. } | Expr::InList { expr, .. } | Expr::Like { expr, .. } => {
            expr_uses_sequence(expr) || {
                match &**expr {
                    Expr::InList { list, .. } => list.iter().any(expr_uses_sequence),
                    Expr::Like { pattern, .. } => expr_uses_sequence(pattern),
                    _ => false,
                }
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => expr_uses_sequence(expr) || expr_uses_sequence(low) || expr_uses_sequence(high),
        Expr::Case {
            operand,
            whens,
            else_result,
            ..
        } => {
            operand.as_deref().is_some_and(expr_uses_sequence)
                || whens
                    .iter()
                    .any(|(a, b)| expr_uses_sequence(a) || expr_uses_sequence(b))
                || else_result.as_deref().is_some_and(expr_uses_sequence)
        }
        // Literals, columns and aggregates cannot allocate a serial.
        _ => false,
    }
}

/// #465: how many times a disk UPDATE/DELETE that lost a layout race
/// (seal/compress/vacuum/tier-move publish landed between its snapshot
/// and its commit recheck) is re-run inside the server before the
/// retryable `SchemaChanged` is allowed to surface. Every such fence
/// fires BEFORE the statement's marker (standalone journal / WAL
/// record), so a re-run re-snapshots the new layout and applies the
/// statement exactly once — the client never sees the race for
/// routine maintenance. The bound keeps pathological layout churn
/// finite.
pub(super) const LAYOUT_RACE_MAX_RETRIES: u32 = 16;

/// True for the pre-marker layout-fence `SchemaChanged` messages
/// raised by the UPDATE/DELETE scan, RETURNING capture and commit
/// rechecks (and the replicated apply fence that truncates the
/// raced record and reports `... layout mismatch; retry ...`).
pub(super) fn schema_changed_is_layout_race(msg: &str) -> bool {
    msg.contains("changed layout during UPDATE")
        || msg.contains("changed layout during DELETE")
        || msg.contains("changed layout during captured")
        || msg.contains("layout mismatch")
        || msg.contains("changed during UPDATE; retry")
        || msg.contains("changed during DELETE; retry")
}

/// Identity captured before the first attempt of an UPDATE/DELETE:
/// the table handle plus the logical-schema coordinates a layout-only
/// maintenance publish (seal/compress/vacuum/tier move) does NOT
/// change. A retry is only sound while all four still match — a real
/// ALTER (schema version/columns), RENAME/DROP (handle retired or
/// replaced) or TRUNCATE (layout generation bump) keeps the original
/// retryable error client-visible, as before #465.
pub(super) type LayoutRaceIdentity = (Arc<TableHandle>, u64, u64, Vec<ColumnDef>);

pub(super) fn layout_race_identity(
    engine: &crate::Engine,
    table: &str,
) -> Option<LayoutRaceIdentity> {
    engine.lookup_table(table).ok().map(|h| {
        (
            Arc::clone(&h),
            h.schema_version(),
            h.layout_generation(),
            h.schema().to_vec(),
        )
    })
}

pub(super) fn layout_race_schema_unchanged(
    engine: &crate::Engine,
    table: &str,
    before: &Option<LayoutRaceIdentity>,
) -> bool {
    let Some((handle, schema_version, layout_generation, schema)) = before else {
        return false;
    };
    engine.lookup_table(table).is_ok_and(|fresh| {
        Arc::ptr_eq(&fresh, handle)
            && !fresh.is_retired()
            && fresh.schema_version() == *schema_version
            && fresh.layout_generation() == *layout_generation
            && fresh.schema() == schema.as_slice()
    })
}

/// Disk root of an engine, if disk-backed (ALTER/RENAME journals
/// and preflights live there; mem engines have neither).
pub(super) fn engine_disk_root(engine: &crate::Engine) -> Option<std::path::PathBuf> {
    match engine.backend() {
        super::super::catalog::Backend::Disk { db } => Some(db.root().to_path_buf()),
        super::super::catalog::Backend::Mem { .. } => None,
    }
}

pub(super) fn kind_table_id(kind: &crate::repl::RecordKind) -> u64 {
    match kind {
        crate::repl::RecordKind::RenameTable { table_id, .. } => *table_id,
        _ => 0,
    }
}

// ---------------------------------------------------------------------------
// CREATE TABLE AS / TRUNCATE / views / UPDATE … FROM / DELETE … USING
// ---------------------------------------------------------------------------

/// Staging-name uniqueness for CTAS (see [`execute_create_table_as`]):
/// pid + monotonically increasing counter keeps concurrent statements
/// (and crash leftovers from earlier runs) collision-free.
pub(super) static CTAS_STAGING_COUNTER: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// EXPLAIN (text format): the access-path line for the index decision
/// shared with the executor ([`super::indexes::explain_index_decision`]
/// for a plain EXPLAIN, measured `idx_scan` movement for ANALYZE).
/// Never claims an index the executor declined to seek.
pub(super) fn explain_index_line(
    decision: &super::super::indexes::ExplainIndex,
    table: &str,
) -> Option<String> {
    match decision {
        super::super::indexes::ExplainIndex::Scan(name) => {
            Some(format!("Index Scan using {name} on {table} (ready)"))
        }
        super::super::indexes::ExplainIndex::Building(name) => {
            Some(format!("Seq Scan on {table} (index {name} building)"))
        }
        super::super::indexes::ExplainIndex::None => None,
    }
}

/// WHERE matching exactly `row` in the stored table: PRIMARY KEY
/// equality on keyed tables, null-safe full-row equality otherwise.
pub(super) fn identity_where(
    schema: &[ColumnDef],
    handle: &TableHandle,
    row: &[Value],
) -> Option<Expr> {
    let pk_indexes = handle.primary_key_indexes();
    if !pk_indexes.is_empty() {
        super::super::keyed::pk_equality_where(schema, &pk_indexes, row)
    } else {
        super::super::keyed::full_row_where(schema, row)
    }
}

/// `(rows_affected, returning rows)` of an internal UPDATE/DELETE.
pub(super) fn rows_affected_and_rows(result: QueryResult) -> Result<(u64, Vec<Vec<Value>>)> {
    Ok(match result {
        QueryResult::Command { rows_affected, .. } => (rows_affected, Vec::new()),
        QueryResult::Rows(rs) => {
            let rows = rs.rows();
            (rows.len() as u64, rows)
        }
    })
}

/// Widen a stored short to the executor's `i64` scratch
/// representation, mapping the NULL sentinel across.
pub(super) fn widen_short(x: i16) -> i64 {
    if x == SHORT_NULL {
        LONG_NULL
    } else {
        x as i64
    }
}

/// [`widen_short`] for stored ints.
pub(super) fn widen_int(x: i32) -> i64 {
    if x == INT_NULL {
        LONG_NULL
    } else {
        x as i64
    }
}

pub(super) fn parse_bool_text(t: &str) -> Option<bool> {
    match t.trim().to_ascii_lowercase().as_str() {
        "t" | "true" | "1" | "yes" | "y" | "on" => Some(true),
        "f" | "false" | "0" | "no" | "n" | "off" => Some(false),
        _ => None,
    }
}

pub(crate) fn empty_column(ty: ColumnType) -> ColumnData {
    match ty {
        ColumnType::Bool => ColumnData::Bool(Vec::new()),
        ColumnType::Short => ColumnData::Short(Vec::new()),
        ColumnType::Int => ColumnData::Int(Vec::new()),
        ColumnType::Long => ColumnData::Long(Vec::new()),
        ColumnType::Real => ColumnData::Real(Vec::new()),
        ColumnType::Float => ColumnData::Float(Vec::new()),
        ColumnType::Symbol => ColumnData::SymbolStr(Vec::new()),
        ColumnType::Timestamp => ColumnData::Timestamp(Vec::new()),
        // Tier unknown without the typmod; callers with a column
        // definition use `empty_column_for_def`. This placeholder is
        // only reached for non-schema scratch columns.
        ColumnType::Numeric => ColumnData::Numeric8(Vec::new()),
        ColumnType::Uuid => ColumnData::Uuid(Vec::new()),
    }
}

pub(super) fn push_numeric8(out: &mut Vec<i64>, def: &ColumnDef, v: &RawScalar<'_>) -> Result<()> {
    match raw_to_decimal(v)? {
        None => out.push(NUMERIC8_NULL),
        Some(d) => match d.to_fixed_coeff(def.typmod)? {
            FixedCoeff::F8(c) => out.push(c),
            FixedCoeff::F16(_) => return Err(Error::Overflow("numeric field overflow".into())),
        },
    }
    Ok(())
}

pub(super) fn push_numeric16(
    out: &mut Vec<i128>,
    def: &ColumnDef,
    v: &RawScalar<'_>,
) -> Result<()> {
    match raw_to_decimal(v)? {
        None => out.push(NUMERIC16_NULL),
        Some(d) => match d.to_fixed_coeff(def.typmod)? {
            FixedCoeff::F16(c) => out.push(c),
            FixedCoeff::F8(c) => out.push(i128::from(c)),
        },
    }
    Ok(())
}

pub(super) fn sql_type_disc(src: SqlType) -> u8 {
    match src {
        SqlType::Timestamp => 1,
        SqlType::TimestampTz => 2,
        SqlType::Date => 3,
        SqlType::Time => 4,
        _ => 0,
    }
}

/// Rough retained-size estimate for one decoded tick row (mirrors the
/// ring's per-row accounting, plus text payload).
#[cfg(feature = "server")]
pub(super) fn tick_row_estimate(values: &[crate::Value]) -> usize {
    let mut n = 64usize;
    for v in values {
        n += match v {
            crate::Value::Text(s) => s.len(),
            crate::Value::Numeric(d) => d.to_var_blob().len(),
            _ => 0,
        };
    }
    n
}

/// Conflict-update batches larger than this take the batched path
/// (one snapshot + one UPDATE scan); smaller ones keep the historic
/// per-row path so single-row upserts are byte-for-byte the old code.
pub(super) const BATCH_CONFLICT_THRESHOLD: usize = 16;

/// One batched ON CONFLICT update action: the precomputed new values
/// for its assigned columns, or `None` when the DO UPDATE WHERE did
/// not hold for the row (the row is then not touched).
pub(super) struct BatchConflictAction {
    pub(super) new_values: Option<Vec<(usize, Value)>>,
}

/// Phase-1 snapshot of live rows plus a canonical-key to row index.
pub(super) type SnapshotIndex = (
    Option<Vec<Vec<Value>>>,
    Option<std::collections::HashMap<Vec<u8>, usize>>,
);

/// Arbiter key of local row `li` under `batch` (`None` for a
/// NULL-component key on the order-encoded path, which can never
/// conflict). Fast-path encoding de-retags timestamp-family values
/// to `Timestamp`, the form proposed rows carry.
pub(super) fn batch_key_of(
    batch: &BatchConflictUpdate,
    chunk: &ChunkView<'_>,
    schema: &[ColumnDef],
    dict: &SymSnapshot,
    li: usize,
) -> Result<Option<Vec<u8>>> {
    let mut row = vec![Value::Null; schema.len()];
    for &idx in &batch.arbiter_indexes {
        let mut v = chunk_value_at(chunk, schema, idx, li, dict)?;
        if !batch.ordered {
            match v {
                Value::Date(ns) | Value::Time(ns) | Value::TimestampTz(ns) => {
                    v = Value::Timestamp(ns);
                }
                _ => {}
            }
        }
        row[idx] = v;
    }
    if batch.ordered {
        Ok(super::super::indexes::ordered_key_of(
            &row,
            &batch.arbiter_indexes,
        ))
    } else {
        Ok(Some(super::super::keyed::encode_key(
            &row,
            &batch.arbiter_indexes,
        )))
    }
}

/// Bound on the disk-overlay dirty-position set an in-block upsert
/// will materialise as keys. Past it the classification falls back
/// to the scan path, which is always correct, just O(table).
pub(super) const DISK_DIRTY_KEY_LIMIT: usize = 8192;

pub(super) fn const_timestamp(expr: &Expr, dict: &SymSnapshot, now_ns: i64) -> Option<i64> {
    let value = const_value(expr, dict, now_ns)?;
    match &value {
        Value::Timestamp(ns) => Some(*ns),
        // A DATE literal is UTC midnight, so using it as a pruning bound
        // keeps the whole matching day (never prunes it away).
        Value::Date(ns) => Some(*ns),
        Value::TimestampTz(ns) => Some(*ns),
        Value::Text(text) => parse_timestamp_ns(text).ok(),
        _ => None,
    }
}

/// `const_timestamp` re-expressed in the *designated column's*
/// storage terms. A TIMESTAMP/DATE constant compared against a
/// TIMESTAMPTZ column is read as wall time in the session zone
/// (PostgreSQL's mixed compare), and a TIMESTAMPTZ constant against
/// a TIMESTAMP column is read as its session-zone wall time; using
/// the raw ns as a partition bound would prune the partition that
/// holds the converted instant near midnight boundaries.
pub(super) fn const_timestamp_for(
    expr: &Expr,
    col_ty: SqlType,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Option<i64> {
    // A TEXT constant against a TIMESTAMPTZ column is read with
    // PostgreSQL's timestamptz input rules directly (an explicit
    // offset converts to the instant; no offset reads in the
    // session zone): the plain-timestamp parse inside
    // `const_timestamp` ignores zone designators (#603), so it
    // cannot supply this bound.
    if col_ty == SqlType::TimestampTz {
        if let Some(Value::Text(t)) = const_value(expr, dict, now_ns) {
            return parse_timestamptz_ns(&t, super::super::tz::current_zone()).ok();
        }
    }
    let ns = const_timestamp(expr, dict, now_ns)?;
    if ns == TIMESTAMP_NULL {
        return Some(ns);
    }
    let zone = super::super::tz::current_zone();
    let src = expr.ty();
    Some(match (src, col_ty) {
        (SqlType::TimestampTz, SqlType::Timestamp) => zone.utc_to_wall(ns),
        (SqlType::TimestampTz, SqlType::Date) => {
            crate::sql::value::start_of_day_ns(zone.utc_to_wall(ns))
        }
        (SqlType::Timestamp | SqlType::Date, SqlType::TimestampTz) => zone.wall_to_utc(ns),
        (SqlType::Timestamp, SqlType::Date) => crate::sql::value::start_of_day_ns(ns),
        (SqlType::Text, SqlType::TimestampTz) => zone.wall_to_utc(ns),
        _ => ns,
    })
}

pub(super) fn designated_col_ty(expr: &Expr) -> SqlType {
    match expr {
        Expr::Column { ty, .. } => *ty,
        other => other.ty(),
    }
}

/// Raise the inclusive lower bound.
pub(super) fn raise_lo(slot: &mut Option<i64>, value: i64) {
    *slot = Some(match *slot {
        None => value,
        Some(current) => current.max(value),
    });
}

/// Lower the inclusive upper bound.
pub(super) fn lower_hi(slot: &mut Option<i64>, value: i64) {
    *slot = Some(match *slot {
        None => value,
        Some(current) => current.min(value),
    });
}

pub(super) fn is_designated_column(expr: &Expr, designated_idx: usize) -> bool {
    matches!(expr, Expr::Column { idx, .. } if *idx == designated_idx)
}

/// If one side is the designated column and the other a constant
/// timestamp, return the operator normalized as `column <op> const`.
pub(super) fn normalize_cmp(
    op: &BinaryOp,
    left: &Expr,
    right: &Expr,
    designated_idx: usize,
    dict: &SymSnapshot,
    now_ns: i64,
) -> (Option<BinaryOp>, Option<i64>) {
    if is_designated_column(left, designated_idx) {
        if let Some(ts) = const_timestamp_for(right, designated_col_ty(left), dict, now_ns) {
            return (Some(*op), Some(ts));
        }
    }
    if is_designated_column(right, designated_idx) {
        if let Some(ts) = const_timestamp_for(left, designated_col_ty(right), dict, now_ns) {
            let flipped = match op {
                BinaryOp::Gt => BinaryOp::Lt,
                BinaryOp::Lt => BinaryOp::Gt,
                BinaryOp::GtEq => BinaryOp::LtEq,
                BinaryOp::LtEq => BinaryOp::GtEq,
                other => *other,
            };
            return (Some(flipped), Some(ts));
        }
    }
    (None, None)
}

// ---------------------------------------------------------------------------
// Row / entry plumbing
// ---------------------------------------------------------------------------

/// One output row during finalization (projected values + sort keys).
#[derive(Debug)]
pub(super) struct Entry {
    pub(super) values: Vec<Value>,
    pub(super) keys: Vec<Value>,
}

pub(super) fn apply_offset_limit(
    mut entries: Vec<Entry>,
    offset: usize,
    limit: Option<usize>,
) -> Vec<Entry> {
    if offset >= entries.len() {
        return Vec::new();
    }
    if offset > 0 {
        entries.drain(0..offset);
    }
    if let Some(limit) = limit {
        entries.truncate(limit);
    }
    entries
}

pub(super) fn entries_to_result_set(plan: &SelectPlan, entries: Vec<Entry>) -> Result<ResultSet> {
    let rows: Vec<Vec<Value>> = entries.into_iter().map(|e| e.values).collect();
    ResultSet::from_owned_rows(plan.output_names(), &plan.output_types(), rows)
}

// ---------------------------------------------------------------------------
// Hashable group keys
// ---------------------------------------------------------------------------

/// Hashable rendering of a [`Value`] for grouping/distinct keys.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) enum KeyVal {
    Null,
    Bool(bool),
    Long(i64),
    /// `f64::to_bits`, with `-0.0` normalized to `0.0`.
    Float(u64),
    Text(String),
    Timestamp(i64),
    /// Canonical decimal key (`Decimal::canonical_key`): equal iff
    /// the values are equal (`1.0` and `1.00` share a key).
    Numeric(String),
    /// 16-byte UUID key (GROUP BY / DISTINCT / joins).
    Uuid(crate::uuid::Uuid),
    /// Normalised interval total in nanoseconds (1 month = 30 days,
    /// 1 day = 24 hours): style-independent grouping identity that
    /// agrees with `=` (#271, #282).
    Interval(i128),
}

impl KeyVal {
    pub(super) fn of(value: &Value) -> KeyVal {
        match value {
            Value::Null => KeyVal::Null,
            Value::Bool(b) => KeyVal::Bool(*b),
            Value::Long(v) => KeyVal::Long(*v),
            Value::Float(f) => KeyVal::Float(if *f == 0.0 {
                0.0f64.to_bits()
            } else if f.is_nan() {
                // PG grouping: all NaNs are one group.
                f64::NAN.to_bits()
            } else {
                f.to_bits()
            }),
            Value::Text(s) => KeyVal::Text(s.clone()),
            Value::Timestamp(ns) => KeyVal::Timestamp(*ns),
            // Dates group/distinct by their midnight ns: two timestamps on
            // the same day cast to DATE collapse to one group.
            Value::Date(ns) | Value::Time(ns) | Value::TimestampTz(ns) => KeyVal::Timestamp(*ns),
            Value::Interval(iv) => KeyVal::Interval(iv.total_ns_pg()),
            Value::Numeric(d) => KeyVal::Numeric(d.canonical_key()),
            Value::Uuid(u) => KeyVal::Uuid(*u),
        }
    }
}

/// Group identity within (and merged across) chunk tasks.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) enum GroupKey {
    Empty,
    /// Single symbol-column group key: raw dictionary index (fast path).
    Sym(u32),
    Vals(Vec<KeyVal>),
}

// ---------------------------------------------------------------------------
// Aggregate state
// ---------------------------------------------------------------------------

/// A `first()`/`last()` candidate value plus, when the source has a
/// designated timestamp (issue #313), the `(timestamp, storage
/// sequence)` key it won on. `ord: None` is the storage-order mode
/// (no designated timestamp, or a kernel whose scan order already
/// is timestamp order).
#[derive(Clone)]
pub(super) struct FlVal {
    pub(super) ord: Option<(i64, u64)>,
    pub(super) value: Value,
}

/// Variance clamp: negative round-off becomes 0, but a NaN variance
/// (non-finite inputs) must propagate as NaN, not collapse to 0.0
/// (`f64::max` returns the non-NaN operand) — H3.
pub(super) fn clamp_var(var: f64) -> f64 {
    if var.is_finite() {
        var.max(0.0)
    } else {
        var
    }
}

pub(super) fn value_as_f64(value: &Value) -> Result<f64> {
    match value {
        Value::Long(x) => Ok(*x as f64),
        Value::Float(f) => Ok(*f),
        Value::Numeric(d) => Ok(d.to_f64()),
        _ => Err(Error::TypeError("expected a numeric value".into())),
    }
}

/// Element at rank `k` (0-based) of `xs` under `f64` order via
/// introselect. Callers guarantee no NaN (NaN has no place in
/// `partial_cmp`'s total order here).
pub(super) fn kth_f64(xs: &mut [f64], k: usize) -> f64 {
    *xs.select_nth_unstable_by(k, |a, b| {
        a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)
    })
    .1
}

/// `(element at k, element at k + 1)` of `xs` under `f64` order: one
/// introselect at `k`, then the minimum of the right partition.
pub(super) fn kth_pair_f64(xs: &mut [f64], k: usize) -> (f64, f64) {
    let (_, mid, right) = xs.select_nth_unstable_by(k, |a, b| {
        a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal)
    });
    let a = *mid;
    let b = *right
        .iter()
        .min_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal))
        .expect("right partition non-empty");
    (a, b)
}

/// Element at rank `k` (0-based) of `xs` via introselect.
pub(super) fn kth_i64(xs: &mut [i64], k: usize) -> i64 {
    *xs.select_nth_unstable_by(k, |a, b| a.cmp(b)).1
}

/// `(element at k, element at k + 1)` via one introselect at `k` plus
/// the minimum of the right partition.
pub(super) fn kth_pair_i64(xs: &mut [i64], k: usize) -> (i64, i64) {
    let (_, mid, right) = xs.select_nth_unstable_by(k, |a, b| a.cmp(b));
    let a = *mid;
    let b = *right.iter().min().expect("right partition non-empty");
    (a, b)
}

/// Midpoint of two nanosecond timestamps/dates stored as `i64`.
///
/// `y - x` overflows for values more than ~292 years apart (release builds
/// wrap), so compute the non-negative half-distance in `i128` and add it to
/// the lower value. The result is always between `x` and `y` and therefore
/// fits back into `i64`. This is shared by plain/window `MEDIAN`, `MMED` and
/// any other caller of [`median_value`].
pub(super) fn ns_midpoint(x: i64, y: i64) -> i64 {
    (i128::from(x) + (i128::from(y) - i128::from(x)) / 2) as i64
}

/// Render collected values as a PostgreSQL array literal (`{1,2,NULL}`),
/// quoting elements that contain separators/whitespace or read as NULL.
/// Temporal elements render by the planned element type `elem_ty`.
pub(super) fn format_pg_array_literal(values: &[Value], elem_ty: SqlType) -> String {
    let mut out = String::from("{");
    for (i, v) in values.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        if v.is_null() {
            out.push_str("NULL");
            continue;
        }
        let s = match (v, elem_ty) {
            (Value::Timestamp(ns) | Value::Date(ns), SqlType::Date) => format_date_ns(*ns),
            (Value::Timestamp(ns) | Value::Time(ns), SqlType::Time) => format_time_ns(*ns),
            (Value::Timestamp(ns) | Value::TimestampTz(ns), SqlType::TimestampTz) => {
                format_timestamptz_ns(*ns, super::super::tz::current_zone())
            }
            (Value::Timestamp(ns), SqlType::Timestamp) => format_timestamp_ns(*ns),
            (Value::Interval(iv), _) => super::super::tz::format_interval_pg(*iv),
            _ => v.to_text().unwrap_or_default(),
        };
        let needs_quote = s.is_empty()
            || s.eq_ignore_ascii_case("NULL")
            || s.chars()
                .any(|c| matches!(c, ',' | '{' | '}' | '"' | '\\') || c.is_whitespace());
        if needs_quote {
            out.push('"');
            for c in s.chars() {
                if c == '"' || c == '\\' {
                    out.push('\\');
                }
                out.push(c);
            }
            out.push('"');
        } else {
            out.push_str(&s);
        }
    }
    out.push('}');
    out
}

pub(super) fn internal_err(what: &str) -> Error {
    Error::TypeError(format!("internal: {what}"))
}

/// FxHash-style hasher (rotate/xor/multiply over 64-bit words). Much
/// cheaper than SipHash for the short integer/text keys hashed per row
/// in grouping; quality only needs to defend against adversarial inputs
/// within a single query's chunk-local tables, where keys come from the
/// table data itself.
#[derive(Default)]
pub(crate) struct FxHasher {
    pub(super) hash: u64,
}

pub(super) const FX_SEED: u64 = 0x517c_c1b7_2722_0a95;

impl FxHasher {
    #[inline]
    pub(super) fn add(&mut self, word: u64) {
        self.hash = (self.hash.rotate_left(5) ^ word).wrapping_mul(FX_SEED);
    }
}

impl Hasher for FxHasher {
    #[inline]
    fn finish(&self) -> u64 {
        self.hash
    }

    #[inline]
    fn write(&mut self, mut bytes: &[u8]) {
        while bytes.len() >= 8 {
            let mut buf = [0u8; 8];
            buf.copy_from_slice(&bytes[..8]);
            self.add(u64::from_le_bytes(buf));
            bytes = &bytes[8..];
        }
        if !bytes.is_empty() {
            let mut buf = [0u8; 8];
            buf[..bytes.len()].copy_from_slice(bytes);
            self.add(u64::from_le_bytes(buf));
        }
    }

    #[inline]
    fn write_u8(&mut self, n: u8) {
        self.add(u64::from(n));
    }

    #[inline]
    fn write_u32(&mut self, n: u32) {
        self.add(u64::from(n));
    }

    #[inline]
    fn write_u64(&mut self, n: u64) {
        self.add(n);
    }

    #[inline]
    fn write_usize(&mut self, n: usize) {
        self.add(n as u64);
    }

    #[inline]
    fn write_i64(&mut self, n: i64) {
        self.add(n as u64);
    }
}

pub(super) type FxBuild = BuildHasherDefault<FxHasher>;
pub(crate) type FxHashMap<K, V> = HashMap<K, V, FxBuild>;

pub(crate) fn fx_map_with_capacity<K, V>(capacity: usize) -> FxHashMap<K, V> {
    HashMap::with_capacity_and_hasher(capacity, FxBuild::default())
}

pub(super) const SINGLE_EMPTY: u32 = u32::MAX;
pub(super) const SINGLE_NULL_BIT: u32 = 1 << 31;

/// Canonical grouping word for a float key (`-0.0` folds into `0.0`,
/// matching `KeyVal::of`).
#[inline]
pub(super) fn f64_key_word(f: f64) -> u64 {
    f64_key_word_bits(f.to_bits())
}

/// Bit-level form of [`f64_key_word`] for the hot gid loop: every NaN
/// payload/sign folds to the canonical NaN bits (PostgreSQL groups all
/// NaNs together) and `-0.0` folds to `+0.0`. Pure integer ops — the
/// previous form paid a float zero compare plus (at the `RelCol`
/// boundary) a separate `is_nan` canonicalisation per element.
#[inline(always)]
pub(super) fn f64_key_word_bits(bits: u64) -> u64 {
    if is_nan_bits(bits) {
        crate::types::FLOAT_NULL_BITS
    } else if bits == 0x8000_0000_0000_0000 {
        0
    } else {
        bits
    }
}

/// Any-payload NaN test on raw bits (exponent all ones *and* a
/// non-zero mantissa — infinities have a zero mantissa).
#[inline(always)]
fn is_nan_bits(bits: u64) -> bool {
    bits & 0x7ff0_0000_0000_0000 == 0x7ff0_0000_0000_0000 && bits & 0x000f_ffff_ffff_ffff != 0
}

/// Symbol dictionary indexes that are NULL or outside the query's
/// dictionary snapshot canonicalize to the NULL group (the generic path
/// resolves missing indexes to NULL values). Resolvability is the
/// snapshot's O(1) `resolves_id` tag decode: on a tagged
/// dual snapshot arena ids carry `ARENA_TAG`, so a raw
/// `< dict_len` bound would canonicalise them to NULL — grouping
/// would alias staged and committed symbols — while a locked
/// `get_str` per row costs far more than the bound check.
/// `resolves_id` has
/// exactly `get_str(..).is_some()` semantics for every snapshot
/// kind, so dual correctness is unchanged at bound-check cost.
#[inline]
pub(super) fn canon_symbol(idx: u32, dict: &SymSnapshot) -> u32 {
    if dict.resolves_id(idx) {
        idx
    } else {
        SYMBOL_NULL
    }
}

/// Effective (merged) key for a symbol id under a possibly-dual
/// snapshot: untagged ids keep their live id, a tagged id whose text
/// also exists live maps to that live id (the plain/tagged twin
/// merge), and a tagged-only id maps to `base_len + overlay_index`
/// in the merged id space. Unresolvable and NULL ids canonicalise
/// to `SYMBOL_NULL`, exactly as the generic value path resolves a
/// missing index to NULL. Callers pass a per-statement cache keyed
/// by the raw tagged id, so the text resolution runs once per
/// distinct tagged id, never per row. The result is always
/// `< dict.len()` (or `SYMBOL_NULL`), so dense slot arrays sized by
/// the dictionary stay in bounds and plain/tagged spellings of one
/// text share one slot.
pub(super) fn effective_symbol_id(
    idx: u32,
    dict: &SymSnapshot,
    cache: &mut FxHashMap<u32, u32>,
) -> u32 {
    if idx == SYMBOL_NULL || !dict.resolves_id(idx) {
        return SYMBOL_NULL;
    }
    if !(dict.is_dual() && idx & crate::sql::catalog::ARENA_TAG != 0) {
        return idx;
    }
    if let Some(&eff) = cache.get(&idx) {
        return eff;
    }
    let eff = match dict.get_str(idx).and_then(|s| dict.resolve(s)) {
        Some(live) if live & crate::sql::catalog::ARENA_TAG == 0 => live,
        _ => match dict
            .base_len()
            .checked_add((idx & !crate::sql::catalog::ARENA_TAG) as usize)
        {
            Some(v) if v < u32::MAX as usize => v as u32,
            _ => SYMBOL_NULL,
        },
    };
    cache.insert(idx, eff);
    eff
}

/// Coefficient-sum state for typed numeric aggregates. `I` is the
/// exact same-scale integer fast path; `Dec` is the promoted exact
/// decimal path (generic-path semantics) entered on `i128` overflow
/// or when a value arrives at a different scale/dscale invariant.
#[derive(Clone)]
pub(super) enum NumSum {
    I(i128),
    Dec(Decimal),
}

/// Winning value of a typed numeric min/max.
#[derive(Clone)]
pub(super) enum NumBest {
    /// Coefficient at the accumulator's locked scale.
    Coeff(i128),
    /// Winning original decimal (preserves its exact dscale).
    Dec(Decimal),
}

/// One numeric aggregate input, normalised for the typed kernels.
pub(super) enum NumCand {
    Coeff(i128, i32),
    Dec(Decimal),
}

/// Whether `def` is `SUM(a * b)` over two plain fixed-width numeric
/// columns with a float result. The direct parted kernel folds the
/// product into the float accumulator without materialising a
/// full-length product vector; every other arithmetic shape stays on
/// the generic path.
pub(super) fn mul_pair_shape(def: &AggregateDef) -> bool {
    if def.func != AggFunc::Sum || def.ty != SqlType::Float || def.distinct {
        return false;
    }
    let plain = |e: &Expr| match e {
        Expr::Column { ty, .. } => matches!(ty, SqlType::Float | SqlType::Long),
        _ => false,
    };
    matches!(
        def.arg.as_ref(),
        Some(Expr::Binary {
            op: BinaryOp::Multiply,
            left,
            right,
            ..
        }) if plain(left) && plain(right)
    )
}

pub(super) fn merge_best_i(best: &mut Option<i64>, is_max: bool, src: Option<i64>) {
    if let Some(c) = src {
        let replace = match best {
            None => true,
            Some(cur) => {
                if is_max {
                    c > *cur
                } else {
                    c < *cur
                }
            }
        };
        if replace {
            *best = Some(c);
        }
    }
}

pub(super) fn overflow_msg(is_avg: bool) -> Error {
    if is_avg {
        Error::Overflow("avg sum overflowed".into())
    } else {
        Error::Overflow("sum overflowed".into())
    }
}

pub(super) fn count_filtered<K: Copy, F: Fn(K) -> bool>(keys: &[K], keep: F) -> u64 {
    keys.iter().filter(|&k| keep(*k)).count() as u64
}

pub(super) fn sum_long_f64_filtered<F: Fn(f64) -> bool>(
    vals: &[i64],
    keys: &[f64],
    keep: F,
) -> (i128, u64) {
    let mut sum: i128 = 0;
    let mut count: u64 = 0;
    for (&k, &v) in keys.iter().zip(vals.iter()) {
        let valid = keep(k) && v != LONG_NULL;
        sum += i128::from(v) & -i128::from(valid);
        count += u64::from(valid);
    }
    (sum, count)
}

pub(super) fn sum_long_i64_filtered<F: Fn(i64) -> bool>(
    vals: &[i64],
    keys: &[i64],
    keep: F,
) -> (i128, u64) {
    let mut sum: i128 = 0;
    let mut count: u64 = 0;
    for (&k, &v) in keys.iter().zip(vals.iter()) {
        let valid = keep(k) && v != LONG_NULL;
        sum += i128::from(v) & -i128::from(valid);
        count += u64::from(valid);
    }
    (sum, count)
}

pub(super) fn sum_long_sym_filtered(
    vals: &[i64],
    keys: &[u32],
    kind: SymConst,
    negated: bool,
) -> (i128, u64) {
    let mut sum: i128 = 0;
    let mut count: u64 = 0;
    for (&k, &v) in keys.iter().zip(vals.iter()) {
        let key_ok = match kind {
            SymConst::NullConst => false,
            SymConst::Known(r) => (k == r) != negated,
            SymConst::Unknown => negated,
        };
        let valid = k != SYMBOL_NULL && key_ok && v != LONG_NULL;
        sum += i128::from(v) & -i128::from(valid);
        count += u64::from(valid);
    }
    (sum, count)
}

pub(super) struct GidResult {
    pub(super) gids: Vec<u32>,
    pub(super) reps: Vec<usize>,
}

/// Round 4 (#226): partition identity + shared dictionary bytes for
/// [`TypedChunk::text_part`]. `key` is the `Arc` allocation address
/// of the partition's dense dictionary bytes: chunks of one
/// partition share one dense cache, hence one key; distinct
/// partitions never share it while both chunks are alive (finalize
/// holds every chunk). `dict_len` is the dense dictionary length
/// (slot `dict_len` = the NULL group).
pub(super) struct TextPart {
    pub(super) key: usize,
    pub(super) dict: std::sync::Arc<Vec<Box<[u8]>>>,
    pub(super) dict_len: usize,
}

/// Whether a chunk's symbol layout warrants slot-indexed dense
/// accumulators. Plain/interleaved symbols change nearly every row;
/// sealed CLUSTER BY chunks hold long constant-symbol runs (only a
/// handful of slots per chunk). A short prefix exposes that difference
/// directly, without a second remap pass over the whole chunk.
///
/// The threshold is prefix diversity (distinct per kept row), not a
/// fraction of the dictionary: with a Zipf-skewed 5000-slot dict a
/// 256-row prefix sees only ~70 distinct slots, so comparing it to
/// `nslots / 2` would wrongly classify every chunk as sparse and throw
/// away the dense path. A generous 1/8 diversity floor keeps plain
/// chunks dense (~0.28 observed) and clustered chunks compact (~0.01),
/// with ample margin for skew. Small dictionaries are always dense.
pub(super) fn dense_slot_path_worth_prefix(distinct: usize, rows: usize, nslots: usize) -> bool {
    nslots <= 64 || (rows > 0 && distinct.saturating_mul(8) >= rows)
}

/// Dictionary slot for a single-symbol group rep (`SYMBOL_NULL`
/// canonicalises to the trailing NULL slot `dict_len`).
pub(super) fn sym_rep_slot(rep: &GroupKey, dict_len: usize) -> Option<usize> {
    match rep {
        GroupKey::Sym(id) if *id == SYMBOL_NULL => Some(dict_len),
        GroupKey::Sym(id) if (*id as usize) < dict_len => Some(*id as usize),
        _ => None,
    }
}

pub(super) fn is_textish_key(e: &Expr) -> bool {
    matches!(
        e.ty(),
        SqlType::Text | SqlType::Symbol | SqlType::TypedText(_, _)
    ) && !matches!(
        e,
        Expr::Column {
            ty: SqlType::Symbol,
            ..
        }
    )
}

/// First/last ordering context for one aggregate chunk (issue
/// #313). `ts` is the chunk's designated-timestamp slice (aligned
/// with chunk rows) when `plan.fl_ts_idx` names one present in the
/// chunk; `seq_base` is the global storage sequence of the chunk's
/// first row. `positional` (every source in the query is known
/// time-ordered, or no ordering column applies) keeps the old
/// scan-order kernels: the candidate's `(ts, seq)` key is then
/// unnecessary because chunk order, merge order, and timestamp
/// order all agree.
#[derive(Clone, Copy)]
pub(super) struct FlOrd<'a> {
    pub(super) ts: Option<&'a [i64]>,
    pub(super) positional: bool,
    seq_base: u64,
}

impl<'a> FlOrd<'a> {
    pub(super) fn none() -> Self {
        FlOrd {
            ts: None,
            positional: true,
            seq_base: 0,
        }
    }

    pub(super) fn for_chunk(
        plan: &SelectPlan,
        chunk: &ChunkView<'a>,
        positional: bool,
        seq_base: u64,
    ) -> Self {
        let ts = plan.fl_ts_idx.and_then(|idx| chunk_ts_slice(chunk, idx));
        FlOrd {
            positional: positional || ts.is_none(),
            ts,
            seq_base,
        }
    }

    /// Ordering key for chunk row `i`, in comparison mode.
    pub(super) fn key(&self, i: usize) -> Option<(i64, u64)> {
        if self.positional {
            return None;
        }
        self.ts
            .and_then(|t| t.get(i).copied())
            .map(|ts| (ts, self.seq_base + i as u64))
    }

    /// Ts slice for the per-row comparison kernels (comparison
    /// mode only; `None` keeps their positional fast path).
    pub(super) fn kernel_ts(&self) -> Option<&'a [i64]> {
        if self.positional {
            None
        } else {
            self.ts
        }
    }
}

pub(super) fn ensure_group<'r>(
    plan: &SelectPlan,
    key: GroupKey,
    key_values: Vec<Value>,
    result: &'r mut AggChunk,
) -> &'r mut AggGroup {
    match result.groups.entry(key.clone()) {
        MapEntry::Occupied(entry) => entry.into_mut(),
        MapEntry::Vacant(entry) => {
            let states = plan.aggregates.iter().map(fresh_agg_state).collect();
            result.order.push(key);
            entry.insert(AggGroup { key_values, states })
        }
    }
}

/// One ORDER BY key cell of a [`DirectChunk`]: a materialised
/// [`Value`] for generic expressions, or a raw dictionary id for a
/// plain symbol column (no per-row string clone / dictionary lock;
/// resolved once per column in `finalize_direct_chunks`).
#[derive(Debug, Clone)]
pub(super) enum DirectKey {
    Val(Value),
    Sym(Option<u32>),
    /// Round 4 (#226): plain TEXT column kept as (partition, dense
    /// id); `None` = NULL row. Finalize builds one rank table per
    /// partition over the dense ids present, so the row sort
    /// compares u32 ranks and touches strings only where partitions
    /// meet (identical ids in different partitions still need one
    /// string compare to place them in the global rank order).
    TextDense {
        part: u32,
        id: Option<u32>,
    },
}

/// Lexicographic rank of each distinct symbol id present in one
/// ORDER BY column (rank order == text order), built once per
/// column so the row sort compares `u32` ranks instead of strings.
pub(super) enum SymRank {
    Dense(Vec<u32>),
    Map(HashMap<u32, u32>),
}

impl SymRank {
    pub(super) fn rank_of(&self, id: u32) -> Option<u32> {
        match self {
            SymRank::Dense(v) => v.get(id as usize).copied().filter(|&r| r != u32::MAX),
            SymRank::Map(m) => m.get(&id).copied(),
        }
    }

    pub(super) fn build(
        dict: &SymSnapshot,
        flat: &[DirectKey],
        nk: usize,
        col: usize,
        total: usize,
    ) -> Self {
        let dict_len = dict.len();
        let mut distinct: Vec<u32> = Vec::new();
        for row in 0..total {
            if let DirectKey::Sym(Some(id)) = flat[row * nk + col] {
                // O(1) tag decode: tagged dual ids are
                // >= 2^31 and must not be filtered by a raw bound,
                // but `resolves_id` is exact for every snapshot kind
                // without a locked `get_str` per row.
                if dict.resolves_id(id) {
                    distinct.push(id);
                }
            }
        }
        distinct.sort_unstable();
        distinct.dedup();
        // Borrowed texts for the distinct ids only: one dictionary
        // lookup per distinct id, none per row or per comparison.
        let mut texts: Vec<(&str, u32)> = Vec::with_capacity(distinct.len());
        for id in distinct {
            if let Some(s) = dict.get_str(id) {
                texts.push((s, id));
            }
        }
        texts.sort_unstable_by(|a, b| a.0.cmp(b.0));
        if !dict.is_dual() && dict_len <= 8_000_000 {
            let mut dense = vec![u32::MAX; dict_len];
            for (pos, &(_, id)) in texts.iter().enumerate() {
                dense[id as usize] = pos as u32;
            }
            SymRank::Dense(dense)
        } else {
            SymRank::Map(
                texts
                    .iter()
                    .enumerate()
                    .map(|(pos, &(_, id))| (id, pos as u32))
                    .collect(),
            )
        }
    }
}

/// Build one result column directly from an evaluated vector: one
/// match on the vector kind (not per row), sentinels mapped to NULL.
/// Falls back to per-row `Value` appends when the vector kind does
/// not match the declared output type (numeric unification cases).
/// Symbol ids -> dictionary-carrying result column: copies the
/// `u32` ids only (no per-row string allocation, no dictionary
/// locks); text resolves on demand from the snapshot arena.
/// Resolve one symbol id into owned text (`SYMBOL_NULL` -> NULL).
pub(super) fn decode_symbol_text(id: u32, dict: &SymSnapshot) -> Option<String> {
    if id == SYMBOL_NULL {
        None
    } else {
        dict.get_str(id).map(|s| s.to_string())
    }
}

pub(super) fn symbol_slice_to_column(s: &[u32], dict: &SymSnapshot) -> ResultColumn {
    ResultColumn::from_symbol_ids(
        s.iter()
            .map(|&x| if x == SYMBOL_NULL { None } else { Some(x) })
            .collect(),
        dict,
    )
}

/// Compute per-column wire OID overrides from the catalog view
/// definitions for a query's output columns (D7). The result is stored on
/// `ResultSet::column_oids` and used by the pgwire Describe builder.
pub(super) fn wire_oids_for_query(names: &[String], types: &[SqlType]) -> Vec<Option<u32>> {
    names
        .iter()
        .enumerate()
        .map(|(i, name)| {
            super::super::pg_catalog_schema::wire_oid_for_column(
                name,
                types.get(i).copied().unwrap_or(SqlType::Null),
            )
        })
        .collect()
}

/// Retained bytes buffered by a collecting aggregate state. Only the
/// value-buffering aggregates are counted here; fixed-size accumulators
/// (sum/avg/count/welford) are already covered by the per-group charge.
pub(super) fn collected_state_bytes(state: &AggState) -> u64 {
    match &state.kind {
        AggKind::Median(vals) => (vals.len() as u64).saturating_mul(COLLECTED_VALUE_BYTES),
        AggKind::Financial(super::super::financial::FinAggState::Percentile { values, .. }) => {
            (values.len() as u64).saturating_mul(COLLECTED_VALUE_BYTES)
        }
        _ => 0,
    }
}

/// Value kind of a typed order-statistic column (see
/// [`try_order_stats_direct`]).
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum OsKind {
    /// `Float`/`Real` storage, collected as `f64` (NaN = NULL).
    F64,
    /// `Long`/`Int`/`Short` storage, collected as `i64`.
    Long,
    /// `Timestamp` storage, collected as `i64` ns but finalised with
    /// timestamp semantics.
    Ts,
}

/// One collected non-NULL order-statistic input.
pub(super) enum OsVal {
    F(f64),
    I(i64),
}

/// Extract row `i` of `slice` under `kind`: `None` declines the
/// direct path (a `-0.0` float, whose position among `0.0` equals
/// is observable in the generic result, or a slice shape that does
/// not match the planned column kind); `Some(None)` is a NULL input.
pub(super) fn os_extract(slice: &ColumnSlice<'_>, i: usize, kind: OsKind) -> Option<Option<OsVal>> {
    Some(match (kind, slice) {
        (OsKind::F64, ColumnSlice::Float(v)) => match v.get(i) {
            Some(x) if !x.is_nan() => {
                if *x == 0.0 && x.is_sign_negative() {
                    return None;
                }
                Some(OsVal::F(*x))
            }
            _ => None,
        },
        (OsKind::F64, ColumnSlice::Real(v)) => match v.get(i) {
            Some(x) if !x.is_nan() => {
                let f = f64::from(*x);
                if f == 0.0 && f.is_sign_negative() {
                    return None;
                }
                Some(OsVal::F(f))
            }
            _ => None,
        },
        (OsKind::Long, ColumnSlice::Long(v)) => {
            v.get(i).filter(|x| **x != LONG_NULL).map(|x| OsVal::I(*x))
        }
        (OsKind::Long, ColumnSlice::Int(v)) => v
            .get(i)
            .filter(|x| **x != INT_NULL)
            .map(|x| OsVal::I(i64::from(*x))),
        (OsKind::Long, ColumnSlice::Short(v)) => v
            .get(i)
            .filter(|x| **x != SHORT_NULL)
            .map(|x| OsVal::I(i64::from(*x))),
        (OsKind::Ts, ColumnSlice::Timestamp(v)) => v
            .get(i)
            .filter(|x| **x != TIMESTAMP_NULL)
            .map(|x| OsVal::I(*x)),
        _ => return None,
    })
}

/// Collected inputs for [`try_order_stats_direct`]: one flat buffer
/// ungrouped, or per-dictionary-slot buffers grouped by a single
/// symbol column (groups in first-seen scan order, exactly like the
/// generic merge).
pub(super) struct OsCollector {
    grouped: bool,
    pub(super) f: Vec<f64>,
    pub(super) i: Vec<i64>,
    pub(super) gf: Vec<Vec<f64>>,
    pub(super) gi: Vec<Vec<i64>>,
    present: Vec<bool>,
    pub(super) order: Vec<u32>,
    /// Number of values collected so far, and how many of those have
    /// been charged to the statement budget. The direct order-statistic
    /// path buffers one raw scalar per input row, so without these
    /// charges a single-group median over a large table bypasses
    /// `esuyo_query_memory_limit` (review F1).
    collected: u64,
    charged: u64,
}

impl OsCollector {
    pub(super) fn new(grouped: bool, nslots: usize, kind: OsKind) -> Self {
        let mut c = OsCollector {
            grouped,
            f: Vec::new(),
            i: Vec::new(),
            gf: Vec::new(),
            gi: Vec::new(),
            present: Vec::new(),
            order: Vec::new(),
            collected: 0,
            charged: 0,
        };
        if grouped {
            c.present = vec![false; nslots];
            match kind {
                OsKind::F64 => c.gf = vec![Vec::new(); nslots],
                OsKind::Long | OsKind::Ts => c.gi = vec![Vec::new(); nslots],
            }
        }
        c
    }

    pub(super) fn mark(&mut self, slot: u32) {
        if !self.present[slot as usize] {
            self.present[slot as usize] = true;
            self.order.push(slot);
        }
    }

    /// Charge any values collected since the last call to the current
    /// statement's budget. Called at chunk boundaries while scanning so
    /// an oversized collection is rejected before it can grow unbounded.
    pub(super) fn charge_budget(&mut self) -> Result<()> {
        let new = self.collected.saturating_sub(self.charged);
        if new > 0 {
            crate::sql::mem_budget::charge(new.saturating_mul(COLLECTED_VALUE_BYTES))?;
            self.charged = self.collected;
        }
        Ok(())
    }

    pub(super) fn emit(&mut self, slot: Option<u32>, v: OsVal) {
        self.collected += 1;
        match v {
            OsVal::F(x) => {
                if self.grouped {
                    self.gf[slot.expect("grouped slot") as usize].push(x);
                } else {
                    self.f.push(x);
                }
            }
            OsVal::I(x) => {
                if self.grouped {
                    self.gi[slot.expect("grouped slot") as usize].push(x);
                } else {
                    self.i.push(x);
                }
            }
        }
    }
}

/// One group entry for [`try_order_stats_direct`]: HAVING verdict,
/// then projection/order keys evaluated over the single aggregate
/// value — the same finalisation the generic aggregate path applies.
pub(super) fn os_entry(
    plan: &SelectPlan,
    key_values: Vec<Value>,
    agg_value: Value,
    dict_ref: &SymSnapshot,
    now_ns: i64,
) -> Result<Option<Entry>> {
    let agg_values = vec![agg_value];
    if let Some(having) = &plan.having {
        let verdict = eval_group_expr(
            having,
            &plan.group_by,
            &key_values,
            &agg_values,
            dict_ref,
            now_ns,
        )?;
        if !matches!(verdict, Value::Bool(true)) {
            return Ok(None);
        }
    }
    let mut values = Vec::with_capacity(plan.projection.len());
    for item in &plan.projection {
        values.push(eval_group_expr(
            &item.expr,
            &plan.group_by,
            &key_values,
            &agg_values,
            dict_ref,
            now_ns,
        )?);
    }
    let mut keys = Vec::with_capacity(plan.order_by.len());
    for item in &plan.order_by {
        keys.push(eval_group_expr(
            &item.expr,
            &plan.group_by,
            &key_values,
            &agg_values,
            dict_ref,
            now_ns,
        )?);
    }
    Ok(Some(Entry { values, keys }))
}

/// Collect parallel per-task results with deterministic error
/// precedence: when several chunks fail, the error from the
/// earliest task in scan order wins (matching sequential-scan
/// semantics), instead of whichever rayon task finished first.
/// (Rayon's `collect::<Result<Vec<_>>>` error choice across tasks
/// is scheduling-dependent, which made multi-segment queries with
/// different per-segment errors return different errors run to run.)
pub(super) fn collect_first_error<T>(results: Vec<Result<T>>) -> Result<Vec<T>> {
    let mut out = Vec::with_capacity(results.len());
    for r in results {
        out.push(r?);
    }
    Ok(out)
}

pub(super) fn i128_to_i64_clamped(v: i128) -> i64 {
    v.clamp(i64::MIN as i128, i64::MAX as i128) as i64
}

/// LINEAR interpolation of an integer aggregate (#312): the exact
/// interpolated value truncated toward zero (`/` on `i128`
/// truncates toward zero), computed on the whole weighted sum so
/// negative results truncate toward zero rather than flooring the
/// adjustment.
pub(super) fn interp_trunc_i128(a: i128, b: i128, step: i128, total: i128) -> i128 {
    if total <= 0 {
        return a;
    }
    // Round 2 (#312 speed): hardware i64 division when the whole
    // weighted sum fits; i128 only on overflow/out-of-range.
    if let (Ok(a64), Ok(b64), Ok(s64), Ok(t64)) = (
        i64::try_from(a),
        i64::try_from(b),
        i64::try_from(step),
        i64::try_from(total),
    ) {
        if let Some(num) = a64
            .checked_mul(t64 - s64)
            .and_then(|x| b64.checked_mul(s64).and_then(|y| x.checked_add(y)))
        {
            return i128::from(num / t64);
        }
    }
    (a * (total - step) + b * step) / total
}

pub(super) fn div_round_i128(num: i128, den: i128) -> i128 {
    if den <= 0 {
        return 0;
    }
    if num >= 0 {
        (num + den / 2) / den
    } else {
        -((-num + den / 2) / den)
    }
}

/// Whether `def` over an F/I slice needs the i128 accumulation
/// (int-target Sum/Avg, or int-target Min/Max derived from floats).
pub(super) fn def_needs_i128(
    def: &AggregateDef,
    arg_ty: Option<SqlType>,
    is_float_view: bool,
) -> bool {
    match def.func {
        AggFunc::Sum => def.ty != SqlType::Float,
        AggFunc::Avg => arg_ty != Some(SqlType::Float),
        AggFunc::Min | AggFunc::Max => is_float_view && def.ty != SqlType::Float,
        _ => false,
    }
}

pub(super) enum NkCol<'a> {
    F64(&'a [f64]),
    F32(&'a [f32]),
    I64(&'a [i64]),
    I32(&'a [i32]),
    I16(&'a [i16]),
    Timestamp(&'a [i64]),
}

/// Normalise a value loaded from a *storage* slice into a
/// `RelCol::Float`: any NaN payload becomes the canonical NULL
/// pattern (stored NaN reads as NULL — accepted parity).
#[inline(always)]
pub(super) fn storage_float_to_rel(x: f64) -> f64 {
    if x.is_nan() {
        f64::NAN
    } else {
        x
    }
}

/// Decode one row of a text-var offset-pair slice (issue #226):
/// `None` for an out-of-range row, a NULL span, or a corrupt record
/// (mirrors [`var_decimal_at`]'s best-effort contract; strict
/// validation lives in the partition mmap check and verify-data).
pub(crate) fn text_var_at(offsets: &[u64], blob: &[u8], i: usize) -> Option<String> {
    let lo = *offsets.get(i)?;
    let hi = *offsets.get(i + 1)?;
    let span = blob.get(lo as usize..hi as usize)?;
    crate::types::text_var_decode_at(span, blob).ok().flatten()
}

/// Decode one row of a variable numeric offset-pair slice (design §5.4).
pub(crate) fn var_decimal_at(offsets: &[u64], blob: &[u8], i: usize) -> Option<Decimal> {
    let lo = *offsets.get(i)?;
    let hi = *offsets.get(i + 1)?;
    if lo == hi {
        return None;
    }
    Decimal::from_var_blob(blob.get(lo as usize..hi as usize)?).ok()
}

pub(super) fn name_eq(a: &str, b: &str) -> bool {
    a == b || a.eq_ignore_ascii_case(b)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyMode {
    I64,
    F64,
    BoolK,
    SymRaw,
    Str,
    Uuid,
    IntervalK,
}

pub(super) fn key_mode_for_cols(l: &RelCol, r: &RelCol) -> KeyMode {
    match (l, r) {
        (RelCol::Symbol(_), RelCol::Symbol(_)) => KeyMode::SymRaw,
        (RelCol::Bool(_), RelCol::Bool(_)) => KeyMode::BoolK,
        (RelCol::Float(_), _) | (_, RelCol::Float(_)) => KeyMode::F64,
        (RelCol::Uuid(_), RelCol::Uuid(_)) => KeyMode::Uuid,
        (RelCol::Interval(_), RelCol::Interval(_)) => KeyMode::IntervalK,
        (RelCol::Long(_), RelCol::Long(_))
        | (RelCol::Timestamp(_), RelCol::Timestamp(_))
        | (RelCol::Long(_), RelCol::Timestamp(_))
        | (RelCol::Timestamp(_), RelCol::Long(_)) => KeyMode::I64,
        _ => KeyMode::Str,
    }
}

pub(super) fn key_mode_for_tys(l: SqlType, r: SqlType) -> KeyMode {
    let numeric = |t: SqlType| t == SqlType::Long || t == SqlType::Timestamp || t == SqlType::Null;
    if l == SqlType::Float || r == SqlType::Float {
        KeyMode::F64
    } else if l == SqlType::Bool && r == SqlType::Bool {
        KeyMode::BoolK
    } else if l == SqlType::Uuid && r == SqlType::Uuid {
        KeyMode::Uuid
    } else if l == SqlType::Interval && r == SqlType::Interval {
        KeyMode::IntervalK
    } else if (l == SqlType::Symbol || l == SqlType::Text || matches!(l, SqlType::TypedText(_, _)))
        && (r == SqlType::Symbol || r == SqlType::Text || matches!(r, SqlType::TypedText(_, _)))
    {
        KeyMode::Str
    } else if numeric(l) && numeric(r) {
        KeyMode::I64
    } else {
        KeyMode::Str
    }
}

/// Per-row keys for one side's key expressions.
pub(super) fn extract_side_keys(
    rel: &Relation,
    exprs: &[Expr],
    modes: &[KeyMode],
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Vec<Option<Vec<JoinKey>>>> {
    check_token(cancel)?;
    let mut per_col: Vec<Vec<Option<JoinKey>>> = Vec::with_capacity(exprs.len());
    for (expr, &mode) in exprs.iter().zip(modes.iter()) {
        per_col.push(extract_col_keys(rel, expr, mode, dict, now_ns, cancel)?);
    }
    let mut rows: Vec<Option<Vec<JoinKey>>> = Vec::with_capacity(rel.len);
    for i in 0..rel.len {
        if i & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        let mut key: Vec<JoinKey> = Vec::with_capacity(per_col.len());
        let mut ok = true;
        for col in &per_col {
            match col.get(i).and_then(|o| o.as_ref()) {
                Some(k) => key.push(k.clone()),
                None => {
                    ok = false;
                    break;
                }
            }
        }
        rows.push(if ok { Some(key) } else { None });
    }
    Ok(rows)
}

// ---------------------------------------------------------------------------
// Streaming join pipeline
// ---------------------------------------------------------------------------
//
// Covers the common shape
//   scan(probe side, chunked) ⋈ build side (materialised once)
//     → [residual / WHERE] → [project / aggregate / group by]
// where the probe side is a base table scanned partition-by-partition
// in CHUNK_ROWS tasks (rayon, exactly like the single-table path), the
// build side is materialised once (with column pruning and pushed
// predicates) and indexed once, and each probe chunk is joined per
// chunk: probe rows are matched against the build index producing
// `(probe_row, build_row)` u32 index pairs, residual conjuncts are
// evaluated over a chunk-local gathered temp schema, and only the
// columns actually referenced are gathered (typed, chunk-local) into
// a combined chunk fed to the existing typed/generic aggregate kernels
// or the row projector, whose per-chunk partials merge as today.
// Memory is therefore bounded by chunk size plus the build side —
// never by the full join output (tracked by
// `ExecStats::materialised_join_rows`, which stays zero here).
//
// Eligibility (anything else falls back to the materialised executor
// in `execute_source` / `execute_join`, which remains fully tested):
// binary INNER/LEFT join with at least one equi conjunct whose key
// expressions are plain columns on both sides with typed key modes,
// and a base-table probe side (for LEFT JOIN the preserved left side
// must be the table; for INNER the larger table probes, the smaller
// builds). Cross joins, non-equi-only `ON`, non-column key exprs and
// derived/CTE/join probe sides use the materialised path.

pub(super) const NO_BUILD_ROW: u32 = u32::MAX;

#[derive(Clone, Copy)]
pub(super) enum SideSrc {
    Probe(usize),
    Build(usize),
}

pub(super) struct StreamKey {
    pub(super) probe_leaf: usize,
    pub(super) build_pos: usize,
    pub(super) probe_ty: SqlType,
    pub(super) mode: KeyMode,
}

/// Fx-style hash of a string key (consistent across symbol/text sides).
pub(super) fn stream_hash_bytes(s: &str) -> u64 {
    let mut h = FxHasher::default();
    h.write(s.as_bytes());
    h.add(s.len() as u64);
    h.finish()
}

pub(super) fn stream_hash_raw(bytes: &[u8]) -> u64 {
    let mut h = FxHasher::default();
    h.write(bytes);
    h.add(bytes.len() as u64);
    h.finish()
}

pub(super) fn stream_combine(words: &[u64]) -> u64 {
    let mut h = FxHasher::default();
    for &w in words {
        h.add(w);
    }
    h.finish()
}

#[derive(Clone, Copy)]
pub(super) struct BuildSlot {
    pub(super) hash: u64,
    pub(super) head: i32,
    pub(super) tail: i32,
}

#[inline]
pub(super) fn build_slot_index(hash: u64, mask: usize) -> usize {
    let mut x = hash ^ (hash >> 29);
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 32;
    (x as usize) & mask
}

/// One key group of the WINDOW JOIN sweep: right rows sorted by
/// `(time, storage order)` plus the group's left rows sorted by
/// `(time, left index)`.
pub(super) struct WGroup {
    pub(super) rows: Vec<usize>,
    pub(super) times: Vec<i64>,
    pub(super) lefts: Vec<(usize, i64)>,
}

/// Bare left-side column expressions outside aggregates in the
/// projection / HAVING / ORDER BY (the synthetic group keys for
/// [`eval_group_expr`]). Bare right-side columns are an error here
/// (the planner rejects them first).
pub(super) fn collect_bare_left_columns(plan: &SelectPlan, lwidth: usize) -> Result<Vec<Expr>> {
    let mut out: Vec<Expr> = Vec::new();
    let mut stack: Vec<&Expr> = Vec::new();
    for item in &plan.projection {
        stack.push(&item.expr);
    }
    if let Some(h) = &plan.having {
        stack.push(h);
    }
    for item in &plan.order_by {
        stack.push(&item.expr);
    }
    while let Some(e) = stack.pop() {
        match e {
            Expr::Column { idx, name, .. } => {
                if *idx >= lwidth {
                    return Err(Error::Unsupported(format!(
                        "WINDOW JOIN: right-side column {name:?} may only appear inside an aggregate"
                    )));
                }
                if !out.iter().any(|c| c == e) {
                    out.push(e.clone());
                }
            }
            Expr::Literal(_) | Expr::Default | Expr::Aggregate { .. } | Expr::Window { .. } => {}
            Expr::Unary { expr, .. } => stack.push(expr),
            Expr::Binary { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::IsNull { expr, .. } => stack.push(expr),
            Expr::InList { expr, list, .. } => {
                stack.push(expr);
                for x in list {
                    stack.push(x);
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            Expr::Like { expr, pattern, .. } => {
                stack.push(expr);
                stack.push(pattern);
            }
            Expr::Case {
                operand,
                whens,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    stack.push(op);
                }
                for (cond, res) in whens {
                    stack.push(cond);
                    stack.push(res);
                }
                if let Some(x) = else_result {
                    stack.push(x);
                }
            }
            Expr::Cast { expr, .. } => stack.push(expr),
            Expr::Function { args, .. } => {
                for a in args {
                    stack.push(a);
                }
            }
            Expr::Extract { expr, .. } => stack.push(expr),
            Expr::IsDistinctFrom { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::ScalarSubquery { .. } | Expr::Exists { .. } => {}
            Expr::InSubquery { expr, .. } => stack.push(expr),
            Expr::AnyAllSubquery { expr, .. } => stack.push(expr),
            Expr::StrictNull { args, body, .. } => {
                for a in args {
                    stack.push(a);
                }
                stack.push(body);
            }
        }
    }
    Ok(out)
}

/// [`entries_to_result_set`] with parallel chunked column building for
/// large results (chunk columns are merged in order; identical
/// output to the serial builder).
pub(super) fn entries_to_result_set_par(
    plan: &SelectPlan,
    mut entries: Vec<Entry>,
) -> Result<ResultSet> {
    if entries.len() < 8192 {
        return entries_to_result_set(plan, entries);
    }
    let types = plan.output_types();
    let chunk = (entries.len() / 64).max(8192);
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let chunk_cols: Vec<Vec<ResultColumn>> = entries
        .par_chunks_mut(chunk)
        .map(|chunk_entries| -> Result<Vec<ResultColumn>> {
            let _ctx_guard = stmt_ctx.enter();
            let mut columns: Vec<ResultColumn> = types
                .iter()
                .map(|ty| ResultColumn::empty_for_type(*ty))
                .collect();
            for column in &mut columns {
                column.reserve(chunk_entries.len());
            }
            for entry in chunk_entries.iter_mut() {
                let row = std::mem::take(&mut entry.values);
                if row.len() != columns.len() {
                    return Err(Error::TypeError(format!(
                        "result row has {} values but {} columns were declared",
                        row.len(),
                        columns.len()
                    )));
                }
                for (column, value) in columns.iter_mut().zip(row) {
                    column.append_value(value)?;
                }
            }
            Ok(columns)
        })
        .collect::<Result<Vec<_>>>()?;
    let mut columns: Vec<ResultColumn> = types
        .iter()
        .map(|ty| ResultColumn::empty_for_type(*ty))
        .collect();
    for column in &mut columns {
        column.reserve(entries.len());
    }
    for chunk in chunk_cols {
        for (dst, src) in columns.iter_mut().zip(chunk) {
            merge_result_column(dst, src)?;
        }
    }
    Ok(ResultSet {
        column_names: plan.output_names(),
        columns,
        column_oids: wire_oids_for_query(&plan.output_names(), &types),
        column_types: types,
    })
}

/// Default `WITH RECURSIVE` iteration cap (one iteration = one
/// evaluation of the recursive term over the working table).
/// PostgreSQL imposes no cap; ours bounds runaway recursion (a
/// `UNION ALL` cycle or a forgotten termination condition) with a
/// clean 54001 instead of an endless loop. Override with the
/// `ESUYO_MAX_RECURSIVE_ITERATIONS` environment variable.
const DEFAULT_MAX_RECURSIVE_ITERATIONS: usize = 100_000;

/// Accumulated-row cap for one recursive CTE evaluation.
pub(super) const MAX_RECURSIVE_ROWS: usize = 10_000_000;

pub(super) fn max_recursive_iterations() -> usize {
    std::env::var("ESUYO_MAX_RECURSIVE_ITERATIONS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|n| *n >= 1)
        .unwrap_or(DEFAULT_MAX_RECURSIVE_ITERATIONS)
}
