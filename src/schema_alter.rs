//! ALTER TABLE disk build / publish, RENAME and REPAIR
//! (design §§4.3–4.8, 5.2, tasks B4/B5).
//!
//! Disk ALTER rewrites each partition into a new generation
//! ([`crate::partition`] `gen-*` dirs + `CURRENT` flip) so the
//! pre-ALTER generation stays readable until the flip. The build
//! itself runs WITHOUT `commit_lock` (INSERTs keep flowing/data
//! priority: new rows append to the live generation beyond the
//! snapshot row count `R0`): unchanged columns are hardlinked
//! (shared inode — live appends extend the tmp file for free),
//! added/copied/retyped columns are materialised for `[0, R0)`.
//! Publish (under `commit_lock`, plus `repl_write_lock` via the
//! apply layer) flushes+drops writers, delta-copies `[R0, R1)` for
//! the materialised columns, writes the `.alter-complete` marker,
//! renames tmp → generation, flips `CURRENT`, then rewrites
//! `.schema`/`.attrs` (in that order per partition, partitions in
//! ascending date order so discovery — first readable `.schema` —
//! sees the new schema as soon as any prefix has flipped).
//!
//! Idempotence (replay/recovery, §5.2) is per-partition, keyed on
//! that partition's `.schema` `#version`: already-final partitions
//! redo only `.attrs`; expected-version partitions build+publish;
//! a flipped generation carrying `.alter-complete` with a pending
//! `.schema` redoes the schema/attrs writes. The durable marker
//! for a standalone ALTER is a framed journal record in
//! `<root>/.tx/alter-<txid>` (payload = kind byte + encoded kind
//! 14/15); replicated modes use the WAL/Raft record itself.
//!
//! `.layout` hook (see the DELETE design notes): the descriptor
//! epoch bump must ride the single generation-flip path — here
//! that is the `flip_current` call site in
//! [`publish_partition`] (plus the flip writer it should become).
//! Not implemented (the delete design notes is a separate design); the hook
//! point is that one call.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;

use crate::attributes::{self, GroupIndex};
use crate::database::Database;
use crate::decimal::{Decimal, FixedCoeff};
use crate::error::{Error, Result};
use crate::partition::{
    flip_current, journal_append_record, next_generation_name, resolve_storage_dir,
    sync_dir_best_effort,
};
use crate::repl::record::{decode_payload, encode_payload, kind_byte_of, AlterOp, RecordKind};
use crate::sql::catalog::{Backend, MemColumn, MemSymbols, MemTable, SymSnapshot, TableHandle};
use crate::sql::exec::{empty_column_for_def, push_typed, RawScalar};
use crate::sql::expr::{eval_expr, ChunkCol, ChunkView};
use crate::sql::value::decimal_to_i64_round;
use crate::types::{
    checked_int, checked_long, checked_short, format_schema, format_schema_with_header,
    parse_schema_text, read_schema_file_full, stable_table_id, write_schema_file_with_header,
    ColumnData, ColumnDef, ColumnDefault, ColumnSlice, ColumnType, Date, ParsedSchema, FLOAT_NULL,
    INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL, REAL_NULL, SHORT_NULL, SYMBOL_NULL,
    TIMESTAMP_NULL,
};

/// Rows streamed per chunk in builds/conversions (§4.3 uses 64k).
const CHUNK_ROWS: usize = 65_536;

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
fn alter_prebuild_pause_hook() {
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
fn alter_prebuild_pause_hook() {}

/// Deterministic pause inside ALTER publish, after the
/// `.alter-complete` marker is durable and before the tmp→gen
/// rename/flip (the post-commit crash window). Armed only by the
/// `ESUYO_ALTER_PUBLISH_PAUSE_FILE` environment variable and only
/// in test/fault-inject builds: while the named file exists the
/// hook blocks (10-minute cap); deleting it releases the publish.
/// Production binaries compile this to a no-op.
#[cfg(any(test, feature = "fault-inject"))]
fn alter_publish_pause_hook() {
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
fn alter_publish_pause_hook() {}

fn fault_checkpoint(point: u32) -> Result<()> {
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
fn alter_publish_pause_after_gate(table: &str) {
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
fn alter_publish_pause_after_gate(_table: &str) {}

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

// ---------------------------------------------------------------------------
// Spec + execution context (planner engine, dictionary snapshot, interner)
// ---------------------------------------------------------------------------

/// One ALTER to build/publish at the fs level (design §5.1 kind 14
/// payload, plus the journal twin used standalone).
pub(crate) struct AlterSpec {
    pub txid: u64,
    pub table: String,
    pub expected_version: u64,
    pub final_schema: Vec<ColumnDef>,
    pub final_cluster_by: Option<String>,
    pub ops: Vec<AlterOp>,
    /// Explicit target schema version when this spec does not
    /// describe a single WAL ALTER step (startup stale-tier repair
    /// rolls a lagging partition forward over several versions at
    /// once). `None` keeps the usual `expected_version + 1`.
    pub target_version: Option<u64>,
}

impl AlterSpec {
    fn final_version(&self) -> u64 {
        self.target_version.unwrap_or(self.expected_version + 1)
    }
}

/// File a staged ALTER build writes into its tmp generation (and
/// which travels with the rename into the published generation):
/// the new symbols the build materialised, in provisional-id order,
/// so a crash-replay can flush exactly those ids after the flip.
pub(crate) const ALTER_SYMBOLS_FILE: &str = ".alter-symbols";

/// State of a staged (detached) disk interner: `base` is the live
/// dictionary length when the build started; `pending[i]` is the
/// symbol provisionally assigned id `base + i`. Nothing here touches
/// the live dictionary until [`Interner::flush_staged`] runs at
/// publish time (after the raft/WAL entry has committed), in the
/// same order on every node, so a leader killed during the prebuild
/// leaves no dictionary entry behind.
pub(crate) struct StagedInternState {
    base: usize,
    pending: Vec<String>,
    by_symbol: HashMap<String, u32>,
}

/// Symbol interning for values a build materialises (symbol
/// defaults, USING outputs): the disk dictionary when the engine
/// is disk-backed, the mem dictionary otherwise. Replicated disk
/// backends use the staged variant (see [`StagedInternState`]);
/// standalone engines keep the live variants unchanged.
pub(crate) enum Interner<'a> {
    Db(&'a Database),
    Mem(Arc<MemSymbols>),
    StagedDb {
        db: &'a Database,
        state: std::sync::Arc<std::sync::Mutex<StagedInternState>>,
    },
}

impl<'a> Interner<'a> {
    /// A staged interner over `db` with provisional base `base`
    /// (the live dictionary length at build start).
    fn staged(db: &'a Database, base: usize) -> Self {
        Interner::StagedDb {
            db,
            state: Arc::new(std::sync::Mutex::new(StagedInternState {
                base,
                pending: Vec::new(),
                by_symbol: HashMap::new(),
            })),
        }
    }

    pub fn intern(&self, symbol: &str) -> Result<u32> {
        match self {
            Interner::Db(db) => db.intern_symbol(symbol),
            Interner::Mem(mem) => mem.intern(symbol),
            Interner::StagedDb { db, state } => {
                if symbol.contains('\0') {
                    return Err(Error::InvalidSymbol(symbol.to_string()));
                }
                if let Some(existing) = db.resolve_symbol(symbol) {
                    return Ok(existing);
                }
                let mut st = state.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(&existing) = st.by_symbol.get(symbol) {
                    return Ok(existing);
                }
                let idx = u32::try_from(st.base + st.pending.len()).map_err(|_| {
                    Error::InvalidSymbol("symbol dictionary exceeds u32 indexes".to_string())
                })?;
                st.by_symbol.insert(symbol.to_string(), idx);
                st.pending.push(symbol.to_string());
                Ok(idx)
            }
        }
    }

    /// `(base, pending symbols in provisional order)` for a staged
    /// interner; `None` for the live variants.
    fn staged_snapshot(&self) -> Option<(usize, Vec<String>)> {
        match self {
            Interner::StagedDb { state, .. } => {
                let st = state.lock().unwrap_or_else(|p| p.into_inner());
                Some((st.base, st.pending.clone()))
            }
            _ => None,
        }
    }

    /// Merge symbols restored from a build marker file (tmp reuse /
    /// crash replay) into the staged state. Every symbol's id is
    /// verified against the marker's own base: a symbol already
    /// staged here or already live in the dictionary must sit
    /// exactly at `base + i`, and a symbol appended here must land
    /// exactly there too. Any mismatch is a hard `CorruptLog`,
    /// never a silent remap. Markers from different partitions or
    /// generations may legitimately carry different bases (a node
    /// killed mid-publish holds a mix); each marker is checked
    /// against its own base, so a base difference alone is not an
    /// error when every id still matches its marker.
    fn restore_staged(&self, base: usize, symbols: &[String]) -> Result<()> {
        let Interner::StagedDb { db, state } = self else {
            return Ok(());
        };
        let mut st = state.lock().unwrap_or_else(|p| p.into_inner());
        // A fresh staged state adopts the marker's base so appends
        // land on their provisional ids. When some marker symbols
        // are already live (an earlier attempt flushed them), the
        // current base already accounts for them and is kept.
        if st.pending.is_empty()
            && st.by_symbol.is_empty()
            && symbols.iter().all(|s| db.resolve_symbol(s).is_none())
        {
            st.base = base;
        }
        for (i, symbol) in symbols.iter().enumerate() {
            let want = u32::try_from(base + i)
                .map_err(|_| Error::CorruptLog("staged ALTER symbols base overflow".to_string()))?;
            if let Some(&existing) = st.by_symbol.get(symbol) {
                if existing != want {
                    return Err(Error::CorruptLog(format!(
                        "staged ALTER symbol {symbol:?} staged at {existing}, marker \
                         base {base} puts it at {want} (dictionary diverged)"
                    )));
                }
                continue;
            }
            if let Some(existing) = db.resolve_symbol(symbol) {
                if existing != want {
                    return Err(Error::CorruptLog(format!(
                        "staged ALTER symbol {symbol:?} interned at {existing}, marker \
                         base {base} puts it at {want} (dictionary diverged)"
                    )));
                }
                continue;
            }
            let got = u32::try_from(st.base + st.pending.len())
                .map_err(|_| Error::CorruptLog("staged ALTER symbols base overflow".to_string()))?;
            if got != want {
                return Err(Error::CorruptLog(format!(
                    "staged ALTER symbol {symbol:?} would be staged at {got}, marker \
                     base {base} puts it at {want} (staged base {} with {} pending)",
                    st.base,
                    st.pending.len()
                )));
            }
            st.by_symbol.insert(symbol.clone(), want);
            st.pending.push(symbol.clone());
        }
        Ok(())
    }

    /// Intern every staged symbol into the live dictionary, in
    /// provisional order, verifying each lands on its provisional
    /// id. Idempotent: a symbol flushed by an earlier (crashed)
    /// attempt resolves to the same id. No-op for live interners.
    pub fn flush_staged(&self) -> Result<()> {
        let Interner::StagedDb { db, state } = self else {
            return Ok(());
        };
        let (base, pending) = {
            let st = state.lock().unwrap_or_else(|p| p.into_inner());
            (st.base, st.pending.clone())
        };
        for (i, symbol) in pending.iter().enumerate() {
            let expected = u32::try_from(base + i)
                .map_err(|_| Error::CorruptLog("staged ALTER symbols base overflow".to_string()))?;
            let got = db.intern_symbol(symbol)?;
            if got != expected {
                return Err(Error::CorruptLog(format!(
                    "staged ALTER symbol {symbol:?} interned at {got}, expected \
                     provisional id {expected} (dictionary diverged before publish)"
                )));
            }
        }
        // The flush must be DURABLE before the publish that carries
        // these symbols is allowed to complete (handle swap, then
        // the superseded-generation sweep, then the apply returning
        // so `applied_seq` advances past this ALTER). Interning only
        // appends to the dictionary `BufWriter`: without this flush
        // a node killed after applying this ALTER but before any
        // later dictionary flush (next publish's writer flush or an
        // INSERT commit) restarts with a dictionary file that lacks
        // the symbol, while its schema files already carry the new
        // version — the ALTER record is never replayed again, so
        // the symbol is lost and the NEXT alter's provisional base
        // is short by one (silent divergence). `flush` fsyncs the
        // `sym` file and is a no-op when nothing new was interned.
        db.flush_symbols()?;
        Ok(())
    }
}

/// Parse an `.alter-symbols` marker. Current form: a `base=<n> v2`
/// header line followed by length-prefixed entries (`u32` LE byte
/// length + raw bytes, the same encoding as the v2 dictionary file),
/// so staged symbols may contain newlines (issue #214). The legacy
/// form (`base=<n>` line, then one symbol per line) is still read.
/// A missing file parses as `None`.
fn read_alter_symbols_marker(path: &Path) -> Result<Option<(usize, Vec<String>)>> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(Error::Io(e)),
    };
    let split = bytes
        .iter()
        .position(|&b| b == b'\n')
        .unwrap_or(bytes.len());
    let first = String::from_utf8_lossy(&bytes[..split]).into_owned();
    let (base_text, v2) = match first.strip_prefix("base=") {
        Some(rest) => {
            let rest = rest.trim();
            match rest.strip_suffix(" v2") {
                Some(digits) => (digits.trim(), true),
                None => (rest, false),
            }
        }
        None => ("", false),
    };
    let base: usize = base_text.parse().map_err(|_| {
        Error::CorruptLog(format!(
            "bad staged ALTER symbols marker {}: first line {first:?}",
            path.display()
        ))
    })?;
    let body = &bytes[split.min(bytes.len())..];
    let body = body.strip_prefix(b"\n").unwrap_or(body);
    if !v2 {
        let text = String::from_utf8(body.to_vec()).map_err(|e| {
            Error::CorruptLog(format!(
                "bad staged ALTER symbols marker {}: {e}",
                path.display()
            ))
        })?;
        return Ok(Some((base, text.lines().map(str::to_string).collect())));
    }
    let mut symbols = Vec::new();
    let mut offset = 0usize;
    while offset < body.len() {
        if body.len() - offset < 4 {
            return Err(Error::CorruptLog(format!(
                "bad staged ALTER symbols marker {}: torn entry length",
                path.display()
            )));
        }
        let len = u32::from_le_bytes(body[offset..offset + 4].try_into().unwrap()) as usize;
        offset += 4;
        if len > body.len() - offset {
            return Err(Error::CorruptLog(format!(
                "bad staged ALTER symbols marker {}: torn entry payload",
                path.display()
            )));
        }
        let symbol = std::str::from_utf8(&body[offset..offset + len]).map_err(|e| {
            Error::CorruptLog(format!(
                "bad staged ALTER symbols marker {}: {e}",
                path.display()
            ))
        })?;
        symbols.push(symbol.to_string());
        offset += len;
    }
    Ok(Some((base, symbols)))
}

/// Write the ctx's staged pending list as `<dir>/.alter-symbols`
/// (fsynced). No-op for live interners.
fn write_alter_symbols_marker(dir: &Path, interner: &Interner) -> Result<()> {
    let Some((base, pending)) = interner.staged_snapshot() else {
        return Ok(());
    };
    let mut bytes = format!("base={base} v2\n").into_bytes();
    for symbol in &pending {
        let len = u32::try_from(symbol.len()).map_err(|_| {
            Error::InvalidSymbol("symbol dictionary exceeds u32 indexes".to_string())
        })?;
        bytes.extend_from_slice(&len.to_le_bytes());
        bytes.extend_from_slice(symbol.as_bytes());
    }
    let mut f = File::create(dir.join(ALTER_SYMBOLS_FILE))?;
    f.write_all(&bytes)?;
    f.sync_all()?;
    Ok(())
}

/// Flush a published generation's staged-symbol marker into the
/// live dictionary (crash replay of a flipped partition whose
/// publish died before the flush). The marker is replayed through
/// a FRESH staged interner, independent of the caller's ctx: live
/// generations of different partitions can carry markers from
/// different ALTERs with different bases, and each marker's ids
/// are verified against its own base. The marker is then also
/// merged into the caller's ctx (id-verified by `restore_staged`)
/// so a publish that continues with fresh builds in the same run
/// keeps assigning provisional ids after the flushed ones.
/// No-op for mem engines or when the generation carries no marker.
fn flush_alter_symbols_from_gen(ctx: &AlterCtx, live_dir: &Path) -> Result<()> {
    let Some((base, symbols)) = read_alter_symbols_marker(&live_dir.join(ALTER_SYMBOLS_FILE))?
    else {
        return Ok(());
    };
    let db = match &ctx.interner {
        Interner::Db(db) | Interner::StagedDb { db, .. } => *db,
        Interner::Mem(_) => return Ok(()),
    };
    let fresh = Interner::staged(db, db.symbol_count());
    fresh.restore_staged(base, &symbols)?;
    fresh.flush_staged()?;
    ctx.interner.restore_staged(base, &symbols)?;
    Ok(())
}

/// Re-flush the staged symbols recorded in `table`'s CURRENT live
/// generations, before a new ALTER's provisional base is taken.
///
/// This is the recovery path for a node that applied the previous
/// ALTER (schema files flipped, `applied_seq` past its record) but
/// lost the flushed symbols before they reached the `sym` file —
/// a kill between the in-memory flush and any later dictionary
/// flush, on a binary whose staged flush did not fsync. The
/// previous ALTER's record is never replayed again in that state,
/// and its marker still sits in the live generation (the sweep
/// that deletes it runs only inside the NEXT publish), so flushing
/// it here, in log order before the next ALTER builds, restores
/// the dictionary length every node's provisional ids were baked
/// against. A fresh ctx per partition keeps each marker's base
/// verification independent; a marker whose symbols are already
/// interned at their provisional ids resolves as a no-op, and a
/// genuine base mismatch still fails loudly (`CorruptLog` from
/// `flush_staged`) rather than remapping. The staged interner is
/// constructed explicitly (not via `AlterCtx::for_engine`, whose
/// live variant on standalone engines would make the flush a
/// no-op): standalone builds write no marker, so this is inert
/// there, and a marker found in a live generation is by
/// construction a staged build's record. No-op for mem engines.
fn flush_live_generation_alter_symbols(engine: &crate::Engine, table: &str) -> Result<()> {
    let Backend::Disk { db } = engine.backend() else {
        return Ok(());
    };
    for (_, part_root) in scan_partitions(db.root(), table) {
        let ctx = AlterCtx {
            planner: engine,
            dict: engine.symbol_snapshot(),
            interner: Interner::staged(db, db.symbol_count()),
        };
        flush_alter_symbols_from_gen(&ctx, &resolve_storage_dir(&part_root))?;
    }
    Ok(())
}

/// Everything a build needs beyond the spec: an engine to plan
/// USING expressions against (subqueries are rejected at plan
/// time, so any engine works), a dictionary snapshot for
/// evaluating them, and the interner for produced symbols.
pub(crate) struct AlterCtx<'a> {
    pub planner: &'a crate::Engine,
    pub dict: Arc<SymSnapshot>,
    pub interner: Interner<'a>,
}

impl<'a> AlterCtx<'a> {
    /// Context over a live engine (apply/pre-build paths).
    /// Replicated disk engines stage new-symbol interning (nothing
    /// reaches the live dictionary until publish flushes it, after
    /// the entry committed — see [`StagedInternState`]); standalone
    /// engines keep live interning exactly as before.
    pub fn for_engine(engine: &'a crate::Engine) -> AlterCtx<'a> {
        let interner = match engine.backend() {
            Backend::Disk { db } => {
                if engine.replication().is_some() {
                    Interner::staged(db, db.symbol_count())
                } else {
                    Interner::Db(db)
                }
            }
            Backend::Mem { symbols } => Interner::Mem(Arc::clone(symbols)),
        };
        AlterCtx {
            planner: engine,
            dict: engine.symbol_snapshot(),
            interner,
        }
    }

    /// Filesystem-only context (journal recovery under
    /// `Database::recover_all`): the planner is a scratch
    /// in-memory engine (USING validation there rejects
    /// subqueries before ever touching it) and the dictionary
    /// snapshot is built from the on-disk dictionary.
    pub fn for_database(db: &'a Database, planner: &'a crate::Engine) -> AlterCtx<'a> {
        AlterCtx {
            planner,
            dict: Arc::new(SymSnapshot::from_list(db.symbols())),
            interner: Interner::Db(db),
        }
    }
}

// ---------------------------------------------------------------------------
// Column classification (shared by disk build and mem transform)
// ---------------------------------------------------------------------------

/// Per-final-column data action, derived from the old schema and
/// the op list by column id (design §4.3 step 3).
#[derive(Debug, Clone)]
enum ColAction {
    /// Values untouched: hardlink (disk) / clone (mem).
    Link { old_idx: usize },
    /// New column: materialise its default (or NULL sentinel).
    Fill { default: Option<ColumnDefault> },
    /// New column whose values come from a per-row expression
    /// (volatile DEFAULT or GENERATED ALWAYS AS (...) STORED).
    FillEval,
    /// COPY COLUMN: materialise the source column's values.
    Copy { src_old_idx: usize },
    /// Retyped (implicit matrix or USING expression).
    Convert {
        old_idx: usize,
        using_sql: Option<String>,
    },
}

fn classify(old: &[ColumnDef], final_schema: &[ColumnDef], ops: &[AlterOp]) -> Vec<ColAction> {
    let mut retype: HashMap<u32, Option<String>> = HashMap::new();
    let mut copy_src: HashMap<u32, u32> = HashMap::new();
    let mut fill_eval: HashSet<u32> = HashSet::new();
    for op in ops {
        match op {
            AlterOp::RetypeColumn { id, using_sql } => {
                retype.insert(*id, using_sql.clone());
            }
            AlterOp::CopyColumn { dst_id, src_id } => {
                copy_src.insert(*dst_id, *src_id);
            }
            AlterOp::AddColumnExprDefault { id, .. } | AlterOp::AddColumnGenerated { id, .. } => {
                fill_eval.insert(*id);
            }
            _ => {}
        }
    }
    final_schema
        .iter()
        .map(|f| {
            if let Some(old_idx) = old.iter().position(|c| c.id == f.id) {
                if let Some(using_sql) = retype.get(&f.id) {
                    if using_sql.is_none()
                        && old[old_idx].ty == f.ty
                        && old[old_idx].typmod == f.typmod
                    {
                        // Identity retype: no rewrite (design §4.4).
                        // The typmod is part of identity: a
                        // numeric tier change (same type, new
                        // typmod) changes the on-disk width and
                        // must convert, never hardlink.
                        ColAction::Link { old_idx }
                    } else {
                        ColAction::Convert {
                            old_idx,
                            using_sql: using_sql.clone(),
                        }
                    }
                } else if old[old_idx].ty != f.ty || old[old_idx].typmod != f.typmod {
                    ColAction::Convert {
                        old_idx,
                        using_sql: None,
                    }
                } else {
                    ColAction::Link { old_idx }
                }
            } else if let Some(src_id) = copy_src.get(&f.id) {
                match old.iter().position(|c| c.id == *src_id) {
                    Some(src_old_idx) => ColAction::Copy { src_old_idx },
                    None => ColAction::Fill { default: None },
                }
            } else if fill_eval.contains(&f.id) {
                ColAction::FillEval
            } else {
                ColAction::Fill {
                    default: f.default.clone(),
                }
            }
        })
        .collect()
}

/// True when no partition file bytes need rewriting: every final
/// column is a same-name `Link`. A RENAME COLUMN changes the physical
/// file name (column files are named by column), so it needs a new
/// generation build that hardlinks under the final name — treating it
/// as metadata-only would leave reads pointed at a missing file
/// (design §4.3 step 3: "renamed/reord. -> hardlink (new name)").
///
/// A DROP COLUMN (an old column id absent from the final schema)
/// needs more care than this predicate (#192, #200): on a
/// *compressed* live generation the dropped column's `.compression`
/// manifest line and encoded container would survive a
/// metadata-only publish, so the manifest would list more columns
/// than the new `.schema` and every reader/recovery/`verify-data`
/// would refuse the tree. On a *raw* live generation nothing reads
/// the dropped column's orphaned file back — readers iterate the
/// schema's columns — so DROP is the O(1) metadata-only edit it was
/// before #192, independent of row count. Round 1 forced the
/// rebuild for every DROP and regressed uncompressed tables (#200);
/// the per-partition discriminator is
/// [`partition_live_gen_names_dropped`], consulted at both decision
/// points ([`publish_partition`] under the commit lock, and
/// `leader_prebuild_alter` per partition) — never here.
fn is_metadata_only(actions: &[ColAction], old: &[ColumnDef], final_schema: &[ColumnDef]) -> bool {
    if !actions.iter().all(|a| matches!(a, ColAction::Link { .. })) {
        return false;
    }
    !old.iter().any(|c| {
        final_schema
            .iter()
            .find(|f| f.id == c.id)
            .is_some_and(|f| f.name != c.name)
    })
}

/// Column ids present in `old` but absent from `final_schema` (the
/// DROP COLUMN set of one ALTER, per basis schema).
fn dropped_column_ids(old: &[ColumnDef], final_schema: &[ColumnDef]) -> Vec<u32> {
    old.iter()
        .filter(|c| !final_schema.iter().any(|f| f.id == c.id))
        .map(|c| c.id)
        .collect()
}

/// Whether `part_root`'s live generation carries state that names a
/// dropped column and is validated against the schema on read, so a
/// metadata-only DROP would strand it (#192):
///
/// - a `.compression` manifest: it lists one line per basis-schema
///   column id (including the dropped one) and `CompressionPlan::load`
///   hard-errors on a count/id mismatch against the new `.schema`;
/// - a root `.layout` with `codec_crc != 0`: that descriptor is only
///   ever written for a compressed generation (it fences the
///   manifest + containers), so the same manifest state is present
///   even if the manifest file itself were the torn write.
///
/// Everything else that mentions columns survives a metadata-only
/// DROP unchanged, as it did before #192: the dropped column's raw
/// file (and its `<col>.gidx` sidecar, loaded only for surviving
/// grouped columns named in `.attrs`) becomes an unreferenced
/// orphan; `<cluster>.parted` and the `.layout` body/parted CRCs
/// describe the untouched survivor body (the clustering column
/// itself cannot be dropped — plan-time refusal); `.attrs`/`.cluster`
/// are rewritten by both publish paths; a live tombstone binds
/// generation + layout descriptor, both unchanged; and a live
/// UPDATE patch on the dropped column is refused before either
/// decision point (`validate_alter_against_updated`).
///
/// This is an O(1) stat/parse of two small files, evaluated per
/// partition. At publish time it runs under `commit_lock` +
/// publish gate, and COMPRESS publishes under the same commit lock
/// (its `publish_lock`), so no COMPRESS can land between this check
/// and the `.schema` write; a COMPRESS that published earlier in
/// the window (after the leader prebuild check) is seen here and
/// forces exactly this partition onto the rebuild path.
fn partition_live_gen_names_dropped(
    part_root: &Path,
    old: &[ColumnDef],
    final_schema: &[ColumnDef],
) -> bool {
    if dropped_column_ids(old, final_schema).is_empty() {
        return false;
    }
    let storage = resolve_storage_dir(part_root);
    if crate::compression::generation_is_compressed(&storage) {
        return true;
    }
    matches!(
        crate::partition::LayoutDesc::read_from(part_root),
        Ok(Some(desc)) if desc.codec_crc != 0
    )
}

fn op_ids(ops: &[AlterOp], pick: fn(&AlterOp) -> Option<u32>) -> HashSet<u32> {
    ops.iter().filter_map(pick).collect()
}

fn set_sorted_ids(ops: &[AlterOp]) -> HashSet<u32> {
    op_ids(ops, |op| match op {
        AlterOp::SetSortedCol { id } => Some(*id),
        _ => None,
    })
}

fn clear_sorted_ids(ops: &[AlterOp]) -> HashSet<u32> {
    op_ids(ops, |op| match op {
        AlterOp::ClearSortedCol { id } => Some(*id),
        _ => None,
    })
}

fn set_grouped_ids(ops: &[AlterOp]) -> HashSet<u32> {
    op_ids(ops, |op| match op {
        AlterOp::SetGrouped { id } => Some(*id),
        _ => None,
    })
}

fn clear_grouped_ids(ops: &[AlterOp]) -> HashSet<u32> {
    op_ids(ops, |op| match op {
        AlterOp::ClearGrouped { id } => Some(*id),
        _ => None,
    })
}

/// USING expressions planned once per ALTER (per basis schema):
/// final column id → planned expression.
fn build_using_plans(
    planner: &crate::Engine,
    old_schema: &[ColumnDef],
    ops: &[AlterOp],
) -> Result<HashMap<u32, crate::sql::expr::Expr>> {
    let mut plans = HashMap::new();
    for op in ops {
        if let AlterOp::RetypeColumn {
            id,
            using_sql: Some(text),
        } = op
        {
            let expr = crate::sql::plan::plan_alter_using_sql(planner, old_schema, text)?;
            plans.insert(*id, expr);
        }
    }
    Ok(plans)
}

/// whether a fill expression is constant for
/// the whole ALTER statement — no column references, no aggregates,
/// windows or subqueries, and no per-row volatile functions. The
/// statement-stable volatiles `now()` / `statement_timestamp()` read
/// the chunk `now_ns`, so they are constant here; `random()`,
/// `clock_timestamp()`, `nextval()`, … are not. Statement-constant
/// fills (the common `DEFAULT TIMESTAMP '...'` into a timestamptz
/// column that deliberately keeps as an expression default so
/// the *inserting* session's zone applies to future rows) evaluate
/// ONCE with the ALTER statement's zone/now and repeat the bytes —
/// pristine main's `Fill` shape — instead of re-reading every old
/// column and re-evaluating per chunk. GENERATED expressions over
/// columns return false and keep the per-row path.
fn fill_expr_statement_constant(expr: &crate::sql::expr::Expr) -> bool {
    use crate::sql::expr::Expr;
    if !crate::sql::constraints::distinct_column_exprs(expr).is_empty() {
        return false;
    }
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Function { name, args, .. } => {
                if crate::sql::plan::is_volatile_function(name)
                    && !matches!(
                        name.to_ascii_lowercase().as_str(),
                        "now" | "statement_timestamp"
                    )
                {
                    return false;
                }
                stack.extend(args.iter());
            }
            Expr::Literal(_) | Expr::Default => {}
            Expr::Column { .. }
            | Expr::Aggregate { .. }
            | Expr::Window { .. }
            | Expr::ScalarSubquery { .. }
            | Expr::InSubquery { .. }
            | Expr::AnyAllSubquery { .. }
            | Expr::Exists { .. } => return false,
            Expr::Unary { expr, .. }
            | Expr::IsNull { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::Extract { expr, .. } => stack.push(expr),
            Expr::Binary { left, right, .. } | Expr::IsDistinctFrom { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::InList { expr, list, .. } => {
                stack.push(expr);
                stack.extend(list.iter());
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
                for (cond, val) in whens {
                    stack.push(cond);
                    stack.push(val);
                }
                if let Some(els) = else_result {
                    stack.push(els);
                }
            }
            Expr::StrictNull { args, body, .. } => {
                for a in args {
                    stack.push(a);
                }
                stack.push(body);
            }
        }
    }
    true
}

/// leader-resolved literal text for a statement-constant
/// temporal ADD COLUMN fill (see [`fill_expr_statement_constant`]).
/// The ALTER op ships this text instead of the original expression,
/// so a follower replaying the record materialises the SAME stored
/// ns the leader filled — follower apply runs on threads whose
/// session zone/now differ from the leader's, and re-evaluating
/// `TIMESTAMP '...'` / `now()` there produced different instants
/// (measured: leader 16:00Z vs follower 12:00Z for a New York
/// fill). The schema default for FUTURE inserts keeps the original
/// expression text (registered separately in plan.rs), so per-session
/// zone semantics for later inserts are unchanged. Returns `None`
/// for non-temporal defs, non-constant fills, evaluation errors and
/// out-of-range instants — callers keep the original expression.
pub(crate) fn resolved_temporal_fill_literal(
    def: &ColumnDef,
    expr_text: &str,
    planner: &crate::Engine,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Option<String> {
    if def.ty != ColumnType::Timestamp {
        return None;
    }
    let planned = crate::sql::constraints::plan_default_expr(planner, expr_text).ok()?;
    if !fill_expr_statement_constant(&planned) {
        return None;
    }
    let chunk = ChunkView {
        base_row: 0,
        deleted: None,
        slices: Vec::new(),
        len: 1,
        dict,
        now_ns,
    };
    let vec = eval_expr(&planned, &chunk).ok()?;
    let v = vec.get_value(0, dict);
    let raw = RawScalar::from_value_typed(&v, planned.ty());
    let mut col = empty_column_for_def(def);
    push_typed(&mut col, def, &raw).ok()?;
    let ColumnData::Timestamp(vals) = col else {
        return None;
    };
    let ns = vals[0];
    if ns == crate::types::TIMESTAMP_NULL {
        return Some("NULL".to_string());
    }
    // Only in-range years round-trip through the text renderers.
    crate::sql::value::date_of_timestamp_ns(ns).ok()?;
    if def.is_timestamptz() {
        Some(format!(
            "TIMESTAMPTZ '{}+00'",
            crate::sql::value::format_timestamp_ns_precision(ns, 9)
        ))
    } else if def.is_date() {
        Some(format!("DATE '{}'", crate::sql::value::format_date_ns(ns)))
    } else if def.is_time() {
        let tod =
            crate::sql::value::format_timestamp_ns_precision(ns.rem_euclid(86_400_000_000_000), 9);
        let time = tod.split(' ').nth(1)?;
        Some(format!("TIME '{time}'"))
    } else {
        Some(format!(
            "TIMESTAMP '{}'",
            crate::sql::value::format_timestamp_ns_precision(ns, 9)
        ))
    }
}

/// Per-row fill expressions for ADD COLUMN with a volatile DEFAULT or
/// a GENERATED ALWAYS AS (...) STORED clause, planned once per ALTER
/// over the pre-ALTER schema.
fn build_fill_plans(
    planner: &crate::Engine,
    old_schema: &[ColumnDef],
    ops: &[AlterOp],
) -> Result<HashMap<u32, crate::sql::expr::Expr>> {
    let mut plans = HashMap::new();
    for op in ops {
        match op {
            AlterOp::AddColumnExprDefault { id, expr } => {
                plans.insert(
                    *id,
                    crate::sql::constraints::plan_default_expr(planner, expr)?,
                );
            }
            AlterOp::AddColumnGenerated { id, expr } => {
                let ast = crate::sql::plan::parse_alter_using_text(expr)?;
                plans.insert(
                    *id,
                    crate::sql::plan::plan_generated_expr(planner, old_schema, &ast)?,
                );
            }
            _ => {}
        }
    }
    Ok(plans)
}

// ---------------------------------------------------------------------------
// Typed chunk readers + scalar conversion (implicit matrix, §4.4)
// ---------------------------------------------------------------------------

/// One owned typed chunk read from a column file range. Fixed-tier
/// numeric columns materialise as raw coefficients at the column
/// scale; the variable tier (precision > 38 or unconstrained) has
/// no fixed width and is rejected by `require_fixed_width` before
/// any chunk is read (task N6).
enum TypedChunk {
    Bool(Vec<u8>),
    Short(Vec<i16>),
    Int(Vec<i32>),
    Long(Vec<i64>),
    Real(Vec<f32>),
    Float(Vec<f64>),
    Symbol(Vec<u32>),
    Timestamp(Vec<i64>),
    Numeric8 {
        coeff: Vec<i64>,
        scale: i32,
    },
    Numeric16 {
        coeff: Vec<i128>,
        scale: i32,
    },
    /// Variable-tier numeric source: owned exact decimals for the
    /// range plus the `(offsets, blob)` pair backing `as_slice()`
    /// (task N7). The pair slices are relative to this chunk only,
    /// so USING expressions over a variable source decode correctly.
    NumericVar {
        values: Vec<Option<Decimal>>,
        offsets: Vec<u64>,
        blob: Vec<u8>,
    },
    /// Text-var source (declared TEXT/VARCHAR/... columns, issue
    /// #226): owned strings for the range plus the tagged
    /// `(offsets, blob)` pair backing `as_slice()`.
    TextVar {
        values: Vec<Option<String>>,
        offsets: Vec<u64>,
        blob: Vec<u8>,
    },
    /// UUID values (`UUID_NULL` marks NULL).
    Uuid(Vec<crate::uuid::Uuid>),
}

/// Fixed width of a column ALTER may materialise values for: the
/// variable numeric tier fails via `require_fixed_width` (never a
/// width of 0, so callers can never divide by it); fixed-tier
/// numeric columns materialise at their 8/16-byte widths.
fn require_materialisable_width(def: &ColumnDef) -> Result<usize> {
    def.require_fixed_width()
}

/// Whether `def` is a 16-byte-tier numeric column (precision >= 19).
fn numeric_is_f16(def: &ColumnDef) -> bool {
    matches!(def.precision(), Some(p) if p >= 19)
}

impl TypedChunk {
    fn len(&self) -> usize {
        match self {
            TypedChunk::Bool(v) => v.len(),
            TypedChunk::Short(v) => v.len(),
            TypedChunk::Int(v) => v.len(),
            TypedChunk::Long(v) => v.len(),
            TypedChunk::Real(v) => v.len(),
            TypedChunk::Float(v) => v.len(),
            TypedChunk::Symbol(v) => v.len(),
            TypedChunk::Timestamp(v) => v.len(),
            TypedChunk::Numeric8 { coeff, .. } => coeff.len(),
            TypedChunk::Numeric16 { coeff, .. } => coeff.len(),
            TypedChunk::NumericVar { values, .. } => values.len(),
            TypedChunk::TextVar { values, .. } => values.len(),
            TypedChunk::Uuid(v) => v.len(),
        }
    }

    fn as_slice(&self) -> ColumnSlice<'_> {
        match self {
            TypedChunk::Bool(v) => ColumnSlice::Bool(v),
            TypedChunk::Short(v) => ColumnSlice::Short(v),
            TypedChunk::Int(v) => ColumnSlice::Int(v),
            TypedChunk::Long(v) => ColumnSlice::Long(v),
            TypedChunk::Real(v) => ColumnSlice::Real(v),
            TypedChunk::Float(v) => ColumnSlice::Float(v),
            TypedChunk::Symbol(v) => ColumnSlice::Symbol(v),
            TypedChunk::Timestamp(v) => ColumnSlice::Timestamp(v),
            TypedChunk::Numeric8 { coeff, scale } => ColumnSlice::Numeric8 {
                coeff,
                scale: *scale,
            },
            TypedChunk::Numeric16 { coeff, scale } => ColumnSlice::Numeric16 {
                coeff,
                scale: *scale,
            },
            TypedChunk::NumericVar { offsets, blob, .. } => {
                ColumnSlice::NumericVar { offsets, blob }
            }
            TypedChunk::TextVar { offsets, blob, .. } => ColumnSlice::TextVar {
                offsets,
                blob,
                dense: None,
            },
            TypedChunk::Uuid(v) => ColumnSlice::Uuid(v),
        }
    }

    /// `n` NULL sentinels (missing-file fill).
    fn filled(def: &ColumnDef, n: usize) -> Result<TypedChunk> {
        if def.is_text_var_column() {
            return Ok(TypedChunk::TextVar {
                values: vec![None; n],
                offsets: vec![0u64; n + 1],
                blob: Vec::new(),
            });
        }
        if def.is_variable_numeric() {
            return Ok(TypedChunk::NumericVar {
                values: vec![None; n],
                offsets: vec![0u64; n + 1],
                blob: Vec::new(),
            });
        }
        Ok(match def.ty {
            ColumnType::Bool => TypedChunk::Bool(vec![0; n]),
            ColumnType::Short => TypedChunk::Short(vec![SHORT_NULL; n]),
            ColumnType::Int => TypedChunk::Int(vec![INT_NULL; n]),
            ColumnType::Long => TypedChunk::Long(vec![LONG_NULL; n]),
            ColumnType::Real => TypedChunk::Real(vec![REAL_NULL; n]),
            ColumnType::Float => TypedChunk::Float(vec![FLOAT_NULL; n]),
            ColumnType::Symbol => TypedChunk::Symbol(vec![SYMBOL_NULL; n]),
            ColumnType::Timestamp => TypedChunk::Timestamp(vec![TIMESTAMP_NULL; n]),
            ColumnType::Numeric => {
                let scale = i32::from(def.scale());
                if numeric_is_f16(def) {
                    TypedChunk::Numeric16 {
                        coeff: vec![NUMERIC16_NULL; n],
                        scale,
                    }
                } else {
                    TypedChunk::Numeric8 {
                        coeff: vec![NUMERIC8_NULL; n],
                        scale,
                    }
                }
            }
            ColumnType::Uuid => TypedChunk::Uuid(vec![crate::types::UUID_NULL; n]),
        })
    }
}

/// Read `[start, start+count)` rows of a column file as a typed
/// chunk. A short/missing tail pads with NULL sentinels (torn or
/// partially-written column files must never panic a build), a
/// missing file reads as all-NULL.
fn read_typed_range(
    path: &Path,
    def: &ColumnDef,
    start: usize,
    count: usize,
) -> Result<TypedChunk> {
    // Variable-tier numeric is an (offsets, blob) file pair (task N7):
    // decode the requested row range into owned decimals so it can be
    // a retype source (or a USING input) like any other column.
    if def.is_text_var_column() {
        return read_text_var_range(path, start, count);
    }
    if def.is_variable_numeric() {
        return read_var_range(path, start, count);
    }
    // Fixed-tier numeric reads its 8/16-byte coefficients; a stray
    // variable tier never reaches the width-0 division below.
    let width = require_materialisable_width(def)?;
    if count == 0 {
        return TypedChunk::filled(def, 0);
    }
    let mut bytes = vec![0u8; count * width];
    let mut got = 0usize;
    if let Ok(mut f) = File::open(path) {
        if f.seek(SeekFrom::Start((start * width) as u64)).is_ok() {
            got = f.read(&mut bytes).unwrap_or(0);
        }
    }
    let rows = got / width;
    let mut tc = match def.ty {
        ColumnType::Bool => TypedChunk::Bool(bytes[..rows].to_vec()),
        ColumnType::Short => TypedChunk::Short(
            bytes[..rows * 2]
                .as_chunks::<2>()
                .0
                .iter()
                .map(|c| i16::from_le_bytes(*c))
                .collect(),
        ),
        ColumnType::Int => TypedChunk::Int(
            bytes[..rows * 4]
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| i32::from_le_bytes(*c))
                .collect(),
        ),
        ColumnType::Long => TypedChunk::Long(
            bytes[..rows * 8]
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| i64::from_le_bytes(*c))
                .collect(),
        ),
        ColumnType::Real => TypedChunk::Real(
            bytes[..rows * 4]
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| f32::from_bits(u32::from_le_bytes(*c)))
                .collect(),
        ),
        ColumnType::Float => TypedChunk::Float(
            bytes[..rows * 8]
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| f64::from_bits(u64::from_le_bytes(*c)))
                .collect(),
        ),
        ColumnType::Symbol => TypedChunk::Symbol(
            bytes[..rows * 4]
                .as_chunks::<4>()
                .0
                .iter()
                .map(|c| u32::from_le_bytes(*c))
                .collect(),
        ),
        ColumnType::Timestamp => TypedChunk::Timestamp(
            bytes[..rows * 8]
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| i64::from_le_bytes(*c))
                .collect(),
        ),
        ColumnType::Numeric => {
            let scale = i32::from(def.scale());
            if numeric_is_f16(def) {
                TypedChunk::Numeric16 {
                    coeff: bytes[..rows * 16]
                        .as_chunks::<16>()
                        .0
                        .iter()
                        .map(|c| i128::from_le_bytes(*c))
                        .collect(),
                    scale,
                }
            } else {
                TypedChunk::Numeric8 {
                    coeff: bytes[..rows * 8]
                        .as_chunks::<8>()
                        .0
                        .iter()
                        .map(|c| i64::from_le_bytes(*c))
                        .collect(),
                    scale,
                }
            }
        }
        ColumnType::Uuid => TypedChunk::Uuid(
            bytes[..rows * 16]
                .as_chunks::<16>()
                .0
                .iter()
                .map(|c| crate::uuid::Uuid::from_bytes(*c))
                .collect(),
        ),
    };
    if rows < count {
        let pad = count - rows;
        match &mut tc {
            TypedChunk::Bool(v) => v.extend(std::iter::repeat_n(0, pad)),
            TypedChunk::Short(v) => v.extend(std::iter::repeat_n(SHORT_NULL, pad)),
            TypedChunk::Int(v) => v.extend(std::iter::repeat_n(INT_NULL, pad)),
            TypedChunk::Long(v) => v.extend(std::iter::repeat_n(LONG_NULL, pad)),
            TypedChunk::Real(v) => v.extend(std::iter::repeat_n(REAL_NULL, pad)),
            TypedChunk::Float(v) => v.extend(std::iter::repeat_n(FLOAT_NULL, pad)),
            TypedChunk::Symbol(v) => v.extend(std::iter::repeat_n(SYMBOL_NULL, pad)),
            TypedChunk::Timestamp(v) => v.extend(std::iter::repeat_n(TIMESTAMP_NULL, pad)),
            TypedChunk::Numeric8 { coeff, .. } => {
                coeff.extend(std::iter::repeat_n(NUMERIC8_NULL, pad))
            }
            TypedChunk::Numeric16 { coeff, .. } => {
                coeff.extend(std::iter::repeat_n(NUMERIC16_NULL, pad))
            }
            // Variable source ranges are padded inside `read_var_range`.
            TypedChunk::NumericVar { .. } | TypedChunk::TextVar { .. } => {
                unreachable!("variable range read")
            }
            TypedChunk::Uuid(v) => v.extend(std::iter::repeat_n(crate::types::UUID_NULL, pad)),
        }
    }
    Ok(tc)
}

/// Read `[start, start+count)` rows of a variable numeric (offsets,
/// blob) pair into a [`TypedChunk::NumericVar`]. Short/torn pairs pad
/// with NULLs rather than panicking (the same contract as
/// `read_typed_range`); a malformed record is a hard error so a
/// retype can never silently turn corrupt data into NULL.
fn read_var_range(path: &Path, start: usize, count: usize) -> Result<TypedChunk> {
    let blob_path = PathBuf::from(crate::types::var_blob_file_name(&path.to_string_lossy()));
    let offsets = match fs::read(path) {
        Ok(v) => v,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(Error::Io(e)),
    };
    let blob = match fs::read(&blob_path) {
        Ok(v) => v,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(Error::Io(e)),
    };
    if offsets.len() % 8 != 0 {
        return Err(Error::CorruptColumnFile(format!(
            "{}: numeric-var offsets length {} is not a multiple of 8",
            path.display(),
            offsets.len()
        )));
    }
    let at = |row: usize| -> Option<u64> {
        let lo = row.checked_mul(8)?;
        let slice = offsets.get(lo..lo + 8)?;
        Some(u64::from_le_bytes(slice.try_into().expect("8-byte offset")))
    };
    let mut values = Vec::with_capacity(count);
    let mut rel = vec![0u64; count + 1];
    let mut rel_blob = Vec::new();
    for i in 0..count {
        let row = start + i;
        match (at(row), at(row + 1)) {
            (Some(lo), Some(hi)) => {
                if hi < lo || hi as usize > blob.len() || lo as usize > blob.len() {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: numeric-var span {lo}..{hi} for row {row} exceeds blob length {}",
                        path.display(),
                        blob.len()
                    )));
                }
                let lo = lo as usize;
                let hi = hi as usize;
                if lo == hi {
                    values.push(None);
                } else {
                    values.push(Some(Decimal::from_var_blob(&blob[lo..hi])?));
                    rel_blob.extend_from_slice(&blob[lo..hi]);
                }
                rel[i + 1] = rel_blob.len() as u64;
            }
            _ => {
                // Short tail: pad with NULL, as the fixed-width path does.
                values.push(None);
                rel[i + 1] = rel_blob.len() as u64;
            }
        }
    }
    Ok(TypedChunk::NumericVar {
        values,
        offsets: rel,
        blob: rel_blob,
    })
}

/// Read `[start, start+count)` rows of a text-var (offsets, blob)
/// pair into a [`TypedChunk::TextVar`] (issue #226). Mirrors
/// `read_var_range`: short/torn pairs pad with NULLs; a malformed
/// record (bad tag / invalid UTF-8) is a hard error.
fn read_text_var_range(path: &Path, start: usize, count: usize) -> Result<TypedChunk> {
    let blob_path = PathBuf::from(crate::types::var_blob_file_name(&path.to_string_lossy()));
    let offsets = match fs::read(path) {
        Ok(v) => v,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(Error::Io(e)),
    };
    let blob = match fs::read(&blob_path) {
        Ok(v) => v,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => return Err(Error::Io(e)),
    };
    if offsets.len() % 8 != 0 {
        return Err(Error::CorruptColumnFile(format!(
            "{}: text-var offsets length {} is not a multiple of 8",
            path.display(),
            offsets.len()
        )));
    }
    // Parsed offsets for exact-literal reference checks (#280):
    // a reference in range must name exactly one whole literal
    // record of the source pair, never an interior 0x01 byte.
    let parsed_offsets: Vec<u64> = offsets
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| u64::from_le_bytes(*c))
        .collect();
    let at = |row: usize| -> Option<u64> {
        let lo = row.checked_mul(8)?;
        let slice = offsets.get(lo..lo + 8)?;
        Some(u64::from_le_bytes(slice.try_into().expect("8-byte offset")))
    };
    let mut values = Vec::with_capacity(count);
    let mut rel = vec![0u64; count + 1];
    let mut rel_blob = Vec::new();
    for i in 0..count {
        let row = start + i;
        match (at(row), at(row + 1)) {
            (Some(lo), Some(hi)) => {
                if hi < lo || hi as usize > blob.len() || lo as usize > blob.len() {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: text-var span {lo}..{hi} for row {row} exceeds blob length {}",
                        path.display(),
                        blob.len()
                    )));
                }
                let lo = lo as usize;
                let hi = hi as usize;
                values.push(crate::types::text_var_decode_at(&blob[lo..hi], &blob)?);
                if lo != hi {
                    // Expand a dictionary reference (round 2, #226) to
                    // its literal target span: the rebased blob has
                    // different absolute offsets than the source blob.
                    match crate::types::text_var_ref_parts(&blob[lo..hi]) {
                        Some((target, len)) => {
                            if !crate::types::text_var_ref_exact_literal_at(
                                &parsed_offsets,
                                &blob,
                                target,
                                len,
                            ) {
                                return Err(Error::CorruptColumnFile(format!(
                                    "{}: text-var reference for row {row} does not \
                                     point at an exact literal record",
                                    path.display()
                                )));
                            }
                            let t = target as usize;
                            let lit = blob.get(t..t + 1 + len as usize).ok_or_else(|| {
                                Error::CorruptColumnFile(format!(
                                    "{}: text-var reference for row {row} out of blob",
                                    path.display()
                                ))
                            })?;
                            rel_blob.extend_from_slice(lit);
                        }
                        None => rel_blob.extend_from_slice(&blob[lo..hi]),
                    }
                }
                rel[i + 1] = rel_blob.len() as u64;
            }
            _ => {
                values.push(None);
                rel[i + 1] = rel_blob.len() as u64;
            }
        }
    }
    Ok(TypedChunk::TextVar {
        values,
        offsets: rel,
        blob: rel_blob,
    })
}

/// Append text-var records for `values` to the pair at `path`
/// starting at row `start` (issue #226; mirror of `append_var_pair`).
fn append_text_var_pair(path: &Path, start: usize, values: &[Option<String>]) -> Result<()> {
    let blob_path = PathBuf::from(crate::types::var_blob_file_name(&path.to_string_lossy()));
    let offsets = fs::read(path)?;
    let at = start
        .checked_mul(8)
        .and_then(|lo| offsets.get(lo..lo + 8))
        .ok_or_else(|| {
            Error::CorruptColumnFile(format!(
                "{}: text-var offsets has no entry for row {start}",
                path.display()
            ))
        })?;
    let mut len = u64::from_le_bytes(at.try_into().expect("8-byte offset"));
    let mut blob = OpenOptions::new().append(true).open(&blob_path)?;
    let mut off = OpenOptions::new().append(true).open(path)?;
    let mut record: Vec<u8> = Vec::new();
    for value in values {
        if value.is_some() {
            record.clear();
            crate::types::text_var_encode(value.as_deref(), &mut record);
            blob.write_all(&record)?;
            len += record.len() as u64;
        }
        off.write_all(&len.to_le_bytes())?;
    }
    blob.sync_all()?;
    off.sync_all()?;
    Ok(())
}

/// Write a text-var pair of `rows` rows all holding `value`
/// (`None` = all NULL) at `path` (issue #226).
fn write_filled_text_var_pair(path: &Path, rows: usize, value: Option<&str>) -> Result<()> {
    let blob_path = PathBuf::from(crate::types::var_blob_file_name(&path.to_string_lossy()));
    let mut offsets: Vec<u8> = Vec::with_capacity((rows + 1) * 8);
    let mut blob_bytes: Vec<u8> = Vec::new();
    offsets.extend_from_slice(&0u64.to_le_bytes());
    for _ in 0..rows {
        crate::types::text_var_encode(value, &mut blob_bytes);
        offsets.extend_from_slice(&(blob_bytes.len() as u64).to_le_bytes());
    }
    let mut f = File::create(path)?;
    f.write_all(&offsets)?;
    f.sync_all()?;
    let mut bf = File::create(&blob_path)?;
    bf.write_all(&blob_bytes)?;
    bf.sync_all()?;
    Ok(())
}

/// Apply a variable-tier numeric target's typmod: constrained
/// columns round half away from zero and range-check (PG rules),
/// unconstrained columns keep the exact value (including specials).
fn decimal_for_var_target(def: &ColumnDef, d: Decimal) -> Result<Decimal> {
    if let Some(p) = def.precision() {
        if d.is_special() {
            return Err(Error::Overflow("numeric field overflow".into()));
        }
        d.apply_precision_scale(Some(p), def.scale())
    } else {
        Ok(d)
    }
}

/// Write a fresh variable numeric pair (`path` offsets, `path~var`
/// blob) holding exactly `values`. NULL rows produce zero-length
/// spans (design §5.4).
fn write_var_pair(path: &Path, values: &[Option<Decimal>]) -> Result<()> {
    let blob_path = PathBuf::from(crate::types::var_blob_file_name(&path.to_string_lossy()));
    let mut off = File::create(path)?;
    let mut blob = File::create(&blob_path)?;
    let mut len = 0u64;
    off.write_all(&len.to_le_bytes())?;
    for value in values {
        if let Some(d) = value {
            let record = d.to_var_blob();
            blob.write_all(&record)?;
            len += record.len() as u64;
        }
        off.write_all(&len.to_le_bytes())?;
    }
    blob.sync_all()?;
    off.sync_all()?;
    Ok(())
}

/// Append `values` to an existing variable numeric pair. `start` is
/// the number of rows already encoded (offsets has `start + 1`
/// entries); the blob prefix length is read from that last offset.
fn append_var_pair(path: &Path, start: usize, values: &[Option<Decimal>]) -> Result<()> {
    let blob_path = PathBuf::from(crate::types::var_blob_file_name(&path.to_string_lossy()));
    let offsets = fs::read(path)?;
    let at = start
        .checked_mul(8)
        .and_then(|lo| offsets.get(lo..lo + 8))
        .ok_or_else(|| {
            Error::CorruptColumnFile(format!(
                "{}: numeric-var offsets has no entry for row {start}",
                path.display()
            ))
        })?;
    let mut len = u64::from_le_bytes(at.try_into().expect("8-byte offset"));
    let mut blob = OpenOptions::new().append(true).open(&blob_path)?;
    let mut off = OpenOptions::new().append(true).open(path)?;
    for value in values {
        if let Some(d) = value {
            let record = d.to_var_blob();
            blob.write_all(&record)?;
            len += record.len() as u64;
        }
        off.write_all(&len.to_le_bytes())?;
    }
    blob.sync_all()?;
    off.sync_all()?;
    Ok(())
}

/// One scalar value lifted out of a typed chunk / mem column.
/// Storage sentinels in these payloads mean SQL NULL (they were
/// read back from a column file / mem vector), never genuine
/// minimum values: conversions below pass them through as the
/// target type's NULL sentinel, while a genuine value equal to the
/// target's minimum (e.g. `-32768` read from a `Long` column and
/// converted to `Short`) is a `22003` overflow via `checked_*`.
enum Scalar {
    Bool(u8),
    Short(i16),
    Int(i32),
    Long(i64),
    Real(f32),
    Float(f64),
    /// Payload kept for diagnostics (`scalar_kind`); implicit
    /// conversions never consume symbol values.
    #[allow(dead_code)]
    Symbol(u32),
    /// Text-var string value (issue #226; `None` = SQL NULL).
    /// Implicit conversions treat it like a symbol value (USING
    /// required), exactly as dictionary-stored text did.
    #[allow(dead_code)]
    Text(Option<String>),
    Timestamp(i64),
    /// Exact-decimal value (`None` = NULL sentinel coefficient).
    Numeric(Option<Decimal>),
    /// UUID value (the all-zero UUID is the NULL sentinel).
    Uuid(crate::uuid::Uuid),
}

fn scalar_at(tc: &TypedChunk, i: usize) -> Scalar {
    match tc {
        TypedChunk::Bool(v) => Scalar::Bool(v.get(i).copied().unwrap_or(crate::types::BOOL_NULL)),
        TypedChunk::Short(v) => Scalar::Short(v.get(i).copied().unwrap_or(SHORT_NULL)),
        TypedChunk::Int(v) => Scalar::Int(v.get(i).copied().unwrap_or(INT_NULL)),
        TypedChunk::Long(v) => Scalar::Long(v.get(i).copied().unwrap_or(LONG_NULL)),
        TypedChunk::Real(v) => Scalar::Real(v.get(i).copied().unwrap_or(REAL_NULL)),
        TypedChunk::Float(v) => Scalar::Float(v.get(i).copied().unwrap_or(FLOAT_NULL)),
        TypedChunk::Symbol(v) => Scalar::Symbol(v.get(i).copied().unwrap_or(SYMBOL_NULL)),
        TypedChunk::Timestamp(v) => Scalar::Timestamp(v.get(i).copied().unwrap_or(TIMESTAMP_NULL)),
        TypedChunk::Numeric8 { coeff, scale } => Scalar::Numeric(
            coeff
                .get(i)
                .and_then(|&x| (x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale))),
        ),
        TypedChunk::Numeric16 { coeff, scale } => Scalar::Numeric(
            coeff
                .get(i)
                .and_then(|&x| (x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale))),
        ),
        TypedChunk::NumericVar { values, .. } => Scalar::Numeric(values.get(i).cloned().flatten()),
        TypedChunk::TextVar { values, .. } => {
            Scalar::Text(values.get(i).cloned().unwrap_or_default())
        }
        TypedChunk::Uuid(v) => Scalar::Uuid(v.get(i).copied().unwrap_or(crate::types::UUID_NULL)),
    }
}

fn scalar_at_mem(mc: &MemColumn, i: usize) -> Scalar {
    match mc {
        MemColumn::Bool(v) => Scalar::Bool(v.get(i).copied().unwrap_or(crate::types::BOOL_NULL)),
        MemColumn::Short(v) => Scalar::Short(v.get(i).copied().unwrap_or(SHORT_NULL)),
        MemColumn::Int(v) => Scalar::Int(v.get(i).copied().unwrap_or(INT_NULL)),
        MemColumn::Long(v) => Scalar::Long(v.get(i).copied().unwrap_or(LONG_NULL)),
        MemColumn::Real(v) => Scalar::Real(v.get(i).copied().unwrap_or(REAL_NULL)),
        MemColumn::Float(v) => Scalar::Float(v.get(i).copied().unwrap_or(FLOAT_NULL)),
        MemColumn::Symbol(v) => Scalar::Symbol(v.get(i).copied().unwrap_or(SYMBOL_NULL)),
        MemColumn::Timestamp(v) => Scalar::Timestamp(v.get(i).copied().unwrap_or(TIMESTAMP_NULL)),
        MemColumn::Numeric8 { coeff, scale } => Scalar::Numeric(
            coeff
                .get(i)
                .and_then(|&x| (x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale))),
        ),
        MemColumn::Numeric16 { coeff, scale } => Scalar::Numeric(
            coeff
                .get(i)
                .and_then(|&x| (x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale))),
        ),
        MemColumn::NumericVar { values, .. } => Scalar::Numeric(values.get(i).cloned().flatten()),
        MemColumn::Uuid(v) => Scalar::Uuid(v.get(i).copied().unwrap_or(crate::types::UUID_NULL)),
    }
}

fn type_err(msg: String) -> Error {
    Error::TypeError(msg)
}

/// Float/real → smallint implicit conversion: rounds half to even
/// (as `CAST` does), NaN→NULL sentinel, and a
/// range check on the rounded value — the type minimum itself
/// (`-32768.0`, the NULL sentinel) and anything beyond the maximum
/// is `22003`, never a silent NULL or wrap.
fn round_checked_short(f: f64) -> Result<i16> {
    if f.is_nan() {
        return Ok(SHORT_NULL);
    }
    // Round half to even, as `CAST`, PostgreSQL and kdb+ do.
    let t = f.round_ties_even();
    if t <= -32_768.0 || t >= 32_768.0 {
        return Err(Error::Overflow("smallint out of range".to_string()));
    }
    Ok(t as i16)
}

/// [`round_checked_short`] for `Int` targets.
fn round_checked_int(f: f64) -> Result<i32> {
    if f.is_nan() {
        return Ok(INT_NULL);
    }
    // Round half to even, as `CAST`, PostgreSQL and kdb+ do.
    let t = f.round_ties_even();
    if t <= -2_147_483_648.0 || t >= 2_147_483_648.0 {
        return Err(Error::Overflow("integer out of range".to_string()));
    }
    Ok(t as i32)
}

/// [`round_checked_short`] for `Long` targets: the truncated value
/// must not be the `LONG_NULL` sentinel nor beyond `i64::MAX`
/// (no saturating cast — overflow is `22003`).
fn round_checked_long(f: f64) -> Result<i64> {
    if f.is_nan() {
        return Ok(LONG_NULL);
    }
    // Round half to even, as `CAST`, PostgreSQL and kdb+ do.
    let t = f.round_ties_even();
    if t <= -9_223_372_036_854_775_808.0 || t >= 9_223_372_036_854_775_808.0 {
        return Err(Error::Overflow("bigint out of range".to_string()));
    }
    Ok(t as i64)
}

/// Exact-decimal view of one scalar for a NUMERIC target
/// (`None` = SQL NULL): NULL sentinels stay NULL, integers widen
/// exactly, real/double go through the shortest round-trip decimal
/// text (PG float->numeric, decision D12), bool/symbol/timestamp
/// sources require USING (the §4.4 implicit matrix).
fn scalar_to_decimal_opt(s: &Scalar) -> Result<Option<Decimal>> {
    Ok(match s {
        Scalar::Bool(_)
        | Scalar::Symbol(_)
        | Scalar::Text(_)
        | Scalar::Timestamp(_)
        | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to NUMERIC from {} requires USING",
                scalar_kind(s)
            )))
        }
        Scalar::Short(n) => (*n != SHORT_NULL).then(|| Decimal::from_i64(i64::from(*n))),
        Scalar::Int(n) => (*n != INT_NULL).then(|| Decimal::from_i64(i64::from(*n))),
        Scalar::Long(n) => (*n != LONG_NULL).then(|| Decimal::from_i64(*n)),
        Scalar::Real(f) => (!f.is_nan()).then(|| Decimal::from_f64(f64::from(*f))),
        Scalar::Float(f) => (!f.is_nan()).then(|| Decimal::from_f64(*f)),
        Scalar::Numeric(d) => d.clone(),
    })
}

/// Implicit-matrix conversion of one scalar to bool (§4.4):
/// NULL→false (ALTER's implicit matrix), integer→bool 0=false else true,
/// float/real→bool likewise (NaN→false).
fn scalar_to_bool(s: &Scalar) -> Result<u8> {
    Ok(match s {
        Scalar::Bool(b) => u8::from(crate::types::bool_from_stored(*b).unwrap_or(false)),
        Scalar::Short(n) => u8::from(*n != SHORT_NULL && *n != 0),
        Scalar::Int(n) => u8::from(*n != INT_NULL && *n != 0),
        Scalar::Long(n) => u8::from(*n != LONG_NULL && *n != 0),
        Scalar::Real(f) => u8::from(!f.is_nan() && *f != 0.0),
        Scalar::Float(f) => u8::from(!f.is_nan() && *f != 0.0),
        Scalar::Symbol(_)
        | Scalar::Text(_)
        | Scalar::Timestamp(_)
        | Scalar::Numeric(_)
        | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to BOOLEAN from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To smallint: NULL stays NULL; genuine values are range-checked
/// (`checked_short` rejects the minimum and out-of-range `22003`).
fn scalar_to_short(s: &Scalar) -> Result<i16> {
    Ok(match s {
        Scalar::Bool(b) => checked_short(i64::from(*b))?,
        Scalar::Short(n) => *n,
        Scalar::Int(n) => {
            if *n == INT_NULL {
                SHORT_NULL
            } else {
                checked_short(i64::from(*n))?
            }
        }
        Scalar::Long(n) => {
            if *n == LONG_NULL {
                SHORT_NULL
            } else {
                checked_short(*n)?
            }
        }
        Scalar::Real(f) => round_checked_short(f64::from(*f))?,
        Scalar::Float(f) => round_checked_short(*f)?,
        Scalar::Numeric(None) => SHORT_NULL,
        Scalar::Numeric(Some(d)) => checked_short(decimal_to_i64_round(d)?)?,
        Scalar::Symbol(_) | Scalar::Text(_) | Scalar::Timestamp(_) | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to SMALLINT from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To integer: [`scalar_to_short`] at 4-byte width.
fn scalar_to_int(s: &Scalar) -> Result<i32> {
    Ok(match s {
        Scalar::Bool(b) => checked_int(i64::from(*b))?,
        Scalar::Short(n) => {
            if *n == SHORT_NULL {
                INT_NULL
            } else {
                checked_int(i64::from(*n))?
            }
        }
        Scalar::Int(n) => *n,
        Scalar::Long(n) => {
            if *n == LONG_NULL {
                INT_NULL
            } else {
                checked_int(*n)?
            }
        }
        Scalar::Real(f) => round_checked_int(f64::from(*f))?,
        Scalar::Float(f) => round_checked_int(*f)?,
        Scalar::Numeric(None) => INT_NULL,
        Scalar::Numeric(Some(d)) => checked_int(decimal_to_i64_round(d)?)?,
        Scalar::Symbol(_) | Scalar::Text(_) | Scalar::Timestamp(_) | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to INTEGER from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To long: float/real round half to even with a range check
/// (NaN→NULL; the minimum and overflow are `22003`, never a silent
/// NULL from a saturating cast), bool 0/1, integer widening,
/// timestamp/long identity bits.
fn scalar_to_long(s: &Scalar) -> Result<i64> {
    Ok(match s {
        Scalar::Bool(b) => i64::from(*b),
        Scalar::Short(n) => {
            if *n == SHORT_NULL {
                LONG_NULL
            } else {
                i64::from(*n)
            }
        }
        Scalar::Int(n) => {
            if *n == INT_NULL {
                LONG_NULL
            } else {
                i64::from(*n)
            }
        }
        Scalar::Long(n) => *n,
        Scalar::Real(f) => round_checked_long(f64::from(*f))?,
        Scalar::Float(f) => round_checked_long(*f)?,
        Scalar::Numeric(None) => LONG_NULL,
        Scalar::Numeric(Some(d)) => checked_long(decimal_to_i64_round(d)?)?,
        Scalar::Timestamp(n) => *n,
        Scalar::Symbol(_) | Scalar::Text(_) | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to LONG from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To real: integer→float `as f32` (NULL→NaN null), float→real
/// `as f32` mirroring `push_typed` (NaN→NULL), bool 0.0/1.0.
fn scalar_to_real(s: &Scalar) -> Result<f32> {
    Ok(match s {
        Scalar::Bool(b) => f32::from(*b),
        Scalar::Short(n) => {
            if *n == SHORT_NULL {
                REAL_NULL
            } else {
                *n as f32
            }
        }
        Scalar::Int(n) => {
            if *n == INT_NULL {
                REAL_NULL
            } else {
                *n as f32
            }
        }
        Scalar::Long(n) => {
            if *n == LONG_NULL {
                REAL_NULL
            } else {
                *n as f32
            }
        }
        Scalar::Real(f) => *f,
        Scalar::Float(f) => {
            if f.is_nan() {
                REAL_NULL
            } else {
                *f as f32
            }
        }
        Scalar::Numeric(None) => REAL_NULL,
        Scalar::Numeric(Some(d)) => {
            let f = d.to_f64() as f32;
            if f.is_nan() {
                REAL_NULL
            } else {
                f
            }
        }
        Scalar::Symbol(_) | Scalar::Text(_) | Scalar::Timestamp(_) | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to REAL from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To float: integer→float `as f64` (NULL→NaN null), real widening
/// to f64, bool 0.0/1.0.
fn scalar_to_float(s: &Scalar) -> Result<f64> {
    Ok(match s {
        Scalar::Bool(b) => f64::from(*b),
        Scalar::Short(n) => {
            if *n == SHORT_NULL {
                FLOAT_NULL
            } else {
                f64::from(*n)
            }
        }
        Scalar::Int(n) => {
            if *n == INT_NULL {
                FLOAT_NULL
            } else {
                f64::from(*n)
            }
        }
        Scalar::Long(n) => {
            if *n == LONG_NULL {
                FLOAT_NULL
            } else {
                *n as f64
            }
        }
        Scalar::Real(f) => {
            if f.is_nan() {
                FLOAT_NULL
            } else {
                f64::from(*f)
            }
        }
        Scalar::Float(f) => *f,
        Scalar::Numeric(None) => FLOAT_NULL,
        Scalar::Numeric(Some(d)) => d.to_f64(),
        Scalar::Symbol(_) | Scalar::Text(_) | Scalar::Timestamp(_) | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to DOUBLE from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To timestamp: long↔timestamp identity bits only.
fn scalar_to_timestamp(s: &Scalar) -> Result<i64> {
    Ok(match s {
        Scalar::Long(n) => *n,
        Scalar::Timestamp(n) => *n,
        Scalar::Bool(_)
        | Scalar::Short(_)
        | Scalar::Int(_)
        | Scalar::Real(_)
        | Scalar::Float(_)
        | Scalar::Numeric(_)
        | Scalar::Symbol(_)
        | Scalar::Text(_)
        | Scalar::Uuid(_) => {
            return Err(type_err(format!(
                "implicit conversion to TIMESTAMP from {} requires USING",
                scalar_kind(s)
            )))
        }
    })
}

/// To UUID: only a UUID source converts implicitly; every other
/// scalar requires an explicit `USING` expression (v1 restriction).
fn scalar_to_uuid(s: &Scalar) -> Result<crate::uuid::Uuid> {
    match s {
        Scalar::Uuid(u) => Ok(*u),
        other => Err(type_err(format!(
            "implicit conversion to UUID from {} requires USING",
            scalar_kind(other)
        ))),
    }
}

fn scalar_kind(s: &Scalar) -> &'static str {
    match s {
        Scalar::Bool(_) => "BOOLEAN",
        Scalar::Short(_) => "SMALLINT",
        Scalar::Int(_) => "INTEGER",
        Scalar::Long(_) => "LONG",
        Scalar::Real(_) => "REAL",
        Scalar::Float(_) => "DOUBLE",
        Scalar::Symbol(_) => "SYMBOL",
        Scalar::Text(_) => "TEXT",
        Scalar::Timestamp(_) => "TIMESTAMP",
        Scalar::Numeric(_) => "NUMERIC",
        Scalar::Uuid(_) => "UUID",
    }
}

/// Append one implicit-converted scalar's file bytes.
fn emit_scalar(def: &ColumnDef, s: &Scalar, out: &mut Vec<u8>) -> Result<()> {
    match def.ty {
        ColumnType::Bool => out.push(scalar_to_bool(s)?),
        ColumnType::Short => out.extend_from_slice(&scalar_to_short(s)?.to_le_bytes()),
        ColumnType::Int => out.extend_from_slice(&scalar_to_int(s)?.to_le_bytes()),
        ColumnType::Long => out.extend_from_slice(&scalar_to_long(s)?.to_le_bytes()),
        ColumnType::Real => out.extend_from_slice(&scalar_to_real(s)?.to_bits().to_le_bytes()),
        ColumnType::Float => out.extend_from_slice(&scalar_to_float(s)?.to_bits().to_le_bytes()),
        ColumnType::Timestamp => out.extend_from_slice(&scalar_to_timestamp(s)?.to_le_bytes()),
        ColumnType::Symbol => {
            return Err(type_err(
                "implicit conversion to SYMBOL requires USING".to_string(),
            ))
        }
        ColumnType::Numeric => match scalar_to_decimal_opt(s)? {
            None => out.extend_from_slice(&null_bytes(def)?),
            Some(d) => match d.to_fixed_coeff(def.typmod)? {
                FixedCoeff::F8(c) => out.extend_from_slice(&c.to_le_bytes()),
                FixedCoeff::F16(c) => out.extend_from_slice(&c.to_le_bytes()),
            },
        },
        ColumnType::Uuid => out.extend_from_slice(scalar_to_uuid(s)?.as_bytes()),
    }
    Ok(())
}

/// Materialise converted scalars as a mem column (implicit path).
fn mem_column_from_scalars(def: &ColumnDef, scalars: &[Scalar]) -> Result<MemColumn> {
    Ok(match def.ty {
        ColumnType::Bool => MemColumn::Bool(
            scalars
                .iter()
                .map(scalar_to_bool)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Short => MemColumn::Short(
            scalars
                .iter()
                .map(scalar_to_short)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Int => MemColumn::Int(
            scalars
                .iter()
                .map(scalar_to_int)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Long => MemColumn::Long(
            scalars
                .iter()
                .map(scalar_to_long)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Real => MemColumn::Real(
            scalars
                .iter()
                .map(scalar_to_real)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Float => MemColumn::Float(
            scalars
                .iter()
                .map(scalar_to_float)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Timestamp => MemColumn::Timestamp(
            scalars
                .iter()
                .map(scalar_to_timestamp)
                .collect::<Result<Vec<_>>>()?,
        ),
        ColumnType::Symbol => {
            return Err(type_err(
                "implicit conversion to SYMBOL requires USING".to_string(),
            ))
        }
        ColumnType::Numeric if def.is_variable_numeric() => {
            // Task N7: a rewrite INTO the variable tier keeps each
            // exact decimal (typmod rounded/checked) and owns the
            // lazily-built offset/blob pair, like an ingested column.
            let values = scalars
                .iter()
                .map(|sc| {
                    scalar_to_decimal_opt(sc)?
                        .map(|d| decimal_for_var_target(def, d))
                        .transpose()
                })
                .collect::<Result<Vec<_>>>()?;
            MemColumn::NumericVar {
                values,
                pair: std::sync::OnceLock::new(),
            }
        }
        ColumnType::Numeric => {
            let scale = i32::from(def.scale());
            if numeric_is_f16(def) {
                let mut coeff = Vec::with_capacity(scalars.len());
                for sc in scalars {
                    coeff.push(match scalar_to_decimal_opt(sc)? {
                        None => NUMERIC16_NULL,
                        Some(d) => match d.to_fixed_coeff(def.typmod)? {
                            FixedCoeff::F16(c) => c,
                            FixedCoeff::F8(c) => i128::from(c),
                        },
                    });
                }
                MemColumn::Numeric16 { coeff, scale }
            } else {
                let mut coeff = Vec::with_capacity(scalars.len());
                for sc in scalars {
                    coeff.push(match scalar_to_decimal_opt(sc)? {
                        None => NUMERIC8_NULL,
                        Some(d) => match d.to_fixed_coeff(def.typmod)? {
                            FixedCoeff::F8(c) => c,
                            FixedCoeff::F16(_) => {
                                return Err(Error::Overflow("numeric field overflow".to_string()))
                            }
                        },
                    });
                }
                MemColumn::Numeric8 { coeff, scale }
            }
        }
        ColumnType::Uuid => MemColumn::Uuid(
            scalars
                .iter()
                .map(scalar_to_uuid)
                .collect::<Result<Vec<_>>>()?,
        ),
    })
}

/// NULL-sentinel bytes of one value of `def`'s type.
fn null_bytes(def: &ColumnDef) -> Result<Vec<u8>> {
    Ok(match def.ty {
        ColumnType::Bool => vec![crate::types::BOOL_NULL],
        ColumnType::Short => SHORT_NULL.to_le_bytes().to_vec(),
        ColumnType::Int => INT_NULL.to_le_bytes().to_vec(),
        ColumnType::Long => LONG_NULL.to_le_bytes().to_vec(),
        ColumnType::Real => REAL_NULL.to_bits().to_le_bytes().to_vec(),
        ColumnType::Float => FLOAT_NULL.to_bits().to_le_bytes().to_vec(),
        ColumnType::Symbol => SYMBOL_NULL.to_le_bytes().to_vec(),
        ColumnType::Timestamp => TIMESTAMP_NULL.to_le_bytes().to_vec(),
        ColumnType::Numeric => {
            if numeric_is_f16(def) {
                NUMERIC16_NULL.to_le_bytes().to_vec()
            } else {
                NUMERIC8_NULL.to_le_bytes().to_vec()
            }
        }
        ColumnType::Uuid => vec![0u8; 16],
    })
}

/// Materialise an all-NULL variable numeric pair of `rows` values:
/// `rows + 1` zero offsets (every span is zero-length = NULL) plus an
/// empty blob. Used when an ALTER needs a fresh variable column and
/// when a missing source pair falls back to NULLs.
fn write_empty_var_pair(path: &Path, rows: usize) -> Result<()> {
    let mut f = File::create(path)?;
    let offsets = vec![0u8; (rows.saturating_add(1)).saturating_mul(8)];
    f.write_all(&offsets)?;
    f.sync_all()?;
    let blob = PathBuf::from(crate::types::var_blob_file_name(&path.to_string_lossy()));
    File::create(&blob)?.sync_all()?;
    Ok(())
}

/// File bytes of one default value (interning symbol defaults).
/// A default whose type does not match the column, or that equals
/// the type's NULL sentinel (a genuine minimum value, `22003`
/// never a silent NULL — design §5.1), is an error; `validate_schema`
/// already rejects these on the planner path, and this keeps
/// hand-built WAL schemas honest too. NaN real/float defaults keep
/// their accepted fills-as-NULL behaviour (see `validate_schema`).
fn default_row_bytes(
    def: &ColumnDef,
    default: &Option<ColumnDefault>,
    interner: &Interner,
) -> Result<Vec<u8>> {
    let Some(d) = default else {
        return null_bytes(def);
    };
    require_materialisable_width(def)?;
    if d.ty() != def.ty {
        return Err(type_err(format!(
            "default for column {:?} has type {}, expected {}",
            def.name,
            d.ty().as_str(),
            def.ty.as_str()
        )));
    }
    match d {
        ColumnDefault::Short(n) if *n == SHORT_NULL => {
            return Err(Error::Overflow("smallint out of range".to_string()));
        }
        ColumnDefault::Short(_) => {}
        ColumnDefault::Int(n) if *n == INT_NULL => {
            return Err(Error::Overflow("integer out of range".to_string()));
        }
        ColumnDefault::Int(_) => {}
        ColumnDefault::Long(n) if *n == LONG_NULL => {
            return Err(Error::Overflow("bigint out of range".to_string()));
        }
        ColumnDefault::Long(_) => {}
        ColumnDefault::Uuid(u) if u.is_null() => {
            return Err(Error::Overflow(
                "uuid all-zero value is reserved for NULL".to_string(),
            ));
        }
        ColumnDefault::Bool(_)
        | ColumnDefault::Real(_)
        | ColumnDefault::Float(_)
        | ColumnDefault::Symbol(_)
        | ColumnDefault::Numeric(_)
        | ColumnDefault::Timestamp(_)
        | ColumnDefault::Uuid(_) => {}
        ColumnDefault::NextVal(_) => {
            // Serial ADD COLUMN / generation fill is rejected in v1
            // (design §10.7); a serial default is never materialised here.
            return Err(Error::Unsupported(
                "ADD COLUMN with a serial default is not supported".to_string(),
            ));
        }
    }
    Ok(match d {
        ColumnDefault::Bool(b) => vec![u8::from(*b)],
        ColumnDefault::Short(n) => n.to_le_bytes().to_vec(),
        ColumnDefault::Int(n) => n.to_le_bytes().to_vec(),
        ColumnDefault::Long(n) => n.to_le_bytes().to_vec(),
        ColumnDefault::Real(f) => f.to_bits().to_le_bytes().to_vec(),
        ColumnDefault::Float(f) => f.to_bits().to_le_bytes().to_vec(),
        ColumnDefault::Symbol(s) => interner.intern(s)?.to_le_bytes().to_vec(),
        ColumnDefault::Timestamp(n) => n.to_le_bytes().to_vec(),
        ColumnDefault::Numeric(d) => match d.to_fixed_coeff(def.typmod)? {
            FixedCoeff::F8(c) => c.to_le_bytes().to_vec(),
            FixedCoeff::F16(c) => c.to_le_bytes().to_vec(),
        },
        ColumnDefault::Uuid(u) => u.as_bytes().to_vec(),
        ColumnDefault::NextVal(_) => {
            return Err(Error::Unsupported(
                "ADD COLUMN with a serial default is not supported".to_string(),
            ));
        }
    })
}

fn write_repeated(file: &mut File, row: &[u8], count: usize) -> Result<()> {
    if count == 0 || row.is_empty() {
        return Ok(());
    }
    let target = (CHUNK_ROWS * row.len()).min(1 << 20).max(row.len());
    let mut block = Vec::with_capacity(target);
    while block.len() < target {
        block.extend_from_slice(row);
    }
    let mut remaining = count;
    while remaining > 0 {
        let n = remaining.min(block.len() / row.len());
        file.write_all(&block[..n * row.len()])?;
        remaining -= n;
    }
    Ok(())
}

/// Serialise one converted `ColumnData` chunk to file bytes,
/// interning `SymbolStr` values (USING outputs).
fn column_data_to_bytes(col: &ColumnData, interner: &Interner) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    match col {
        ColumnData::Bool(v) => out.extend_from_slice(v),
        ColumnData::Short(v) => {
            for n in v {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        ColumnData::Int(v) => {
            for n in v {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        ColumnData::Long(v) => {
            for n in v {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        ColumnData::Real(v) => {
            for f in v {
                out.extend_from_slice(&f.to_bits().to_le_bytes());
            }
        }
        ColumnData::Float(v) => {
            for f in v {
                out.extend_from_slice(&f.to_bits().to_le_bytes());
            }
        }
        ColumnData::Timestamp(v) => {
            for n in v {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        ColumnData::Symbol(v) => {
            for idx in v {
                out.extend_from_slice(&idx.to_le_bytes());
            }
        }
        ColumnData::SymbolStr(v) => {
            for s in v {
                let idx = match s {
                    Some(s) => interner.intern(s)?,
                    None => SYMBOL_NULL,
                };
                out.extend_from_slice(&idx.to_le_bytes());
            }
        }
        ColumnData::Numeric8(v) => {
            for n in v {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        ColumnData::Numeric16(v) => {
            for n in v {
                out.extend_from_slice(&n.to_le_bytes());
            }
        }
        ColumnData::NumericVar(_) => {
            // Variable targets are materialised by `write_var_pair` /
            // `append_var_pair` at the build level (task N7); a single
            // output byte stream cannot carry an (offsets, blob) pair.
            // Refuse here rather than silently write offsets only.
            return Err(Error::Unsupported(
                "numeric-var pair reached the single-stream ALTER writer".into(),
            ));
        }
        ColumnData::Uuid(v) => {
            for u in v {
                out.extend_from_slice(u.as_bytes());
            }
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Filesystem helpers
// ---------------------------------------------------------------------------

/// Partition roots of `table` across every tier holding a date,
/// ascending by date (the single tier-aware partition iterator used by
/// build/publish/recovery — N1).
fn scan_partitions(root: &Path, table: &str) -> Vec<(Date, PathBuf)> {
    crate::tiering::live_table_partition_dirs_on_disk(root, table)
}

/// Row count of a storage dir: min over the schema files present
/// (a missing file contributes nothing here — builds treat it as
/// implicit repair; a fully absent partition reads 0). Widths come
/// from the definitions via `require_fixed_width`, so a
/// variable-tier numeric column fails cleanly with `Unsupported`
/// instead of dividing by a width of 0; fixed-tier numeric widths
/// still derive a row count for byte-preserving (hardlink) paths,
/// while materialising paths reject numeric via
/// [`require_materialisable_width`].
fn rows_in_storage(dir: &Path, schema: &[ColumnDef]) -> Result<usize> {
    // R1: a compressed generation reports its manifest rows (its
    // encoded columns have no raw file to measure).
    if let Ok(Some(plan)) = crate::partition::CompressionPlan::load(dir, schema) {
        return Ok(plan.rows_usize());
    }
    let mut min = usize::MAX;
    for def in schema {
        // Missing or empty files need no width: an absent column
        // (e.g. a freshly ADDed NUMERIC column) contributes nothing,
        // and an empty file reads as 0 rows even for a variable-tier
        // numeric column, so a never-populated partition can be
        // ALTERed without requiring fixed-width storage for it.
        if let Ok(meta) = fs::metadata(dir.join(&def.name)) {
            if meta.len() == 0 {
                min = 0;
                continue;
            }
            if def.is_var_blob_storage() {
                // Offsets hold `rows + 1` u64 entries, not `rows ×
                // width`. Dividing by a fixed width here made ALTER of
                // an unrelated column fail on any table with a
                // variable numeric column.
                if !meta.len().is_multiple_of(8) {
                    return Err(crate::Error::CorruptColumnFile(format!(
                        "{}: numeric-var offsets length {} is not a multiple of 8",
                        dir.join(&def.name).display(),
                        meta.len()
                    )));
                }
                min = min.min((meta.len() / 8).saturating_sub(1) as usize);
            } else {
                let width = def.require_fixed_width()? as u64;
                min = min.min((meta.len() / width) as usize);
            }
        }
    }
    Ok(if min == usize::MAX { 0 } else { min })
}

/// Name of the generation `CURRENT` points at (`""` for a legacy
/// root-resident partition).
fn current_gen_name(part_root: &Path) -> String {
    match fs::read_to_string(part_root.join(crate::partition::CURRENT_FILE)) {
        Ok(text) => {
            let name = text.trim();
            if crate::partition::is_generation_name(name) {
                name.to_string()
            } else {
                String::new()
            }
        }
        Err(_) => String::new(),
    }
}

fn alter_tmp_dir(part_root: &Path, txid: u64) -> PathBuf {
    part_root.join(format!(".alter-tmp-{txid}"))
}

/// Hardlink (falling back to a copy where hardlinks are refused,
/// e.g. some Windows configurations) `src` → `dst`.
fn link_or_copy(src: &Path, dst: &Path) -> Result<()> {
    match fs::hard_link(src, dst) {
        Ok(()) => Ok(()),
        Err(_) => {
            fs::copy(src, dst)?;
            Ok(())
        }
    }
}

/// Read the symbol values of a finished column file (SET GROUPED
/// `.gidx` builds).
fn read_symbol_values(path: &Path, rows: usize) -> Result<Vec<u32>> {
    let def = ColumnDef {
        name: "sym".to_string(),
        ty: ColumnType::Symbol,
        id: 0,
        default: None,
        typmod: -1,
    };
    match read_typed_range(path, &def, 0, rows)? {
        TypedChunk::Symbol(v) => Ok(v),
        TypedChunk::Bool(_)
        | TypedChunk::Short(_)
        | TypedChunk::Int(_)
        | TypedChunk::Long(_)
        | TypedChunk::Real(_)
        | TypedChunk::Float(_)
        | TypedChunk::Timestamp(_)
        | TypedChunk::Numeric8 { .. }
        | TypedChunk::Numeric16 { .. }
        | TypedChunk::NumericVar { .. }
        | TypedChunk::TextVar { .. }
        | TypedChunk::Uuid(_) => Err(Error::TypeError("expected symbol-typed read".to_string())),
    }
}

/// Atomically (temp+rename+fsync) write `<root>/<table>.cluster`
/// for `cluster`, or remove it when `None` (design §4.3 step 5).
fn write_cluster_config(root: &Path, table: &str, cluster: Option<&str>) -> Result<()> {
    let path = root.join(format!("{table}.cluster"));
    match cluster {
        None => {
            let _ = fs::remove_file(&path);
            // F5: strict — clearing CLUSTER BY decides the config
            // a reopen restores.
            crate::partition::sync_dir(root)?;
            Ok(())
        }
        Some(col) => {
            let tmp = root.join(format!("{table}.cluster.alter-tmp"));
            {
                let mut f = File::create(&tmp)?;
                f.write_all(format!("{col}\n").as_bytes())?;
                f.sync_all()?;
            }
            fs::rename(&tmp, &path)?;
            crate::partition::sync_dir(root)?;
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// `.attrs` recomputation (design §4.3.1)
// ---------------------------------------------------------------------------

/// Final sorted/grouped flag maps (keyed by final column name) and
/// the `.attrs` cluster line for one partition being published
/// from `basis_schema` to `final_schema`. Lines are carried by
/// column id; SET/DROP ops override; the cluster line survives
/// only when the cluster column id is unchanged AND its values
/// are untouched (Link) — otherwise the body stays physically
/// clustered but unindexed until resealed, and the new `.cluster`
/// config line appears at the next seal (§4.3.1).
fn compute_attrs(
    part_root: &Path,
    basis_schema: &[ColumnDef],
    final_schema: &[ColumnDef],
    ops: &[AlterOp],
    actions: &[ColAction],
    final_cluster_by: Option<&str>,
) -> (
    BTreeMap<String, bool>,
    BTreeMap<String, bool>,
    Option<String>,
) {
    let id_of = |schema: &[ColumnDef], name: &str| -> Option<u32> {
        schema
            .iter()
            .find(|c| c.name.eq_ignore_ascii_case(name))
            .map(|c| c.id)
    };
    let basis_sorted: HashMap<u32, bool> = attributes::read_attrs(part_root)
        .unwrap_or_default()
        .iter()
        .filter_map(|(name, v)| id_of(basis_schema, name).map(|id| (id, *v)))
        .collect();
    let basis_grouped: HashMap<u32, bool> = attributes::read_grouped(part_root)
        .unwrap_or_default()
        .iter()
        .filter_map(|(name, v)| id_of(basis_schema, name).map(|id| (id, *v)))
        .collect();
    let set_s = set_sorted_ids(ops);
    let clear_s = clear_sorted_ids(ops);
    let set_g = set_grouped_ids(ops);
    let clear_g = clear_grouped_ids(ops);

    let mut sorted = BTreeMap::new();
    let mut grouped = BTreeMap::new();
    for f in final_schema {
        if clear_s.contains(&f.id) {
            sorted.insert(f.name.clone(), false);
        } else if set_s.contains(&f.id) {
            sorted.insert(f.name.clone(), true);
        } else if let Some(v) = basis_sorted.get(&f.id) {
            sorted.insert(f.name.clone(), *v);
        }
        if clear_g.contains(&f.id) {
            grouped.insert(f.name.clone(), false);
        } else if set_g.contains(&f.id) {
            grouped.insert(f.name.clone(), true);
        } else if let Some(v) = basis_grouped.get(&f.id) {
            grouped.insert(f.name.clone(), *v);
        }
    }

    let basis_cluster_name = attributes::read_cluster(part_root);
    let basis_cluster_id = basis_cluster_name
        .as_deref()
        .and_then(|n| id_of(basis_schema, n));
    let final_cluster_id = final_cluster_by.and_then(|n| id_of(final_schema, n));
    let cluster_line = match (basis_cluster_id, final_cluster_id, final_cluster_by) {
        (Some(b), Some(f), Some(name)) if b == f => {
            let untouched = final_schema
                .iter()
                .position(|c| c.id == f)
                .is_some_and(|idx| matches!(actions.get(idx), Some(ColAction::Link { .. })));
            if untouched {
                Some(name.to_string())
            } else {
                None
            }
        }
        _ => None,
    };
    (sorted, grouped, cluster_line)
}

fn write_attrs_for(
    part_root: &Path,
    basis_schema: &[ColumnDef],
    final_schema: &[ColumnDef],
    ops: &[AlterOp],
    actions: &[ColAction],
    final_cluster_by: Option<&str>,
) -> Result<()> {
    let (sorted, grouped, cluster) = compute_attrs(
        part_root,
        basis_schema,
        final_schema,
        ops,
        actions,
        final_cluster_by,
    );
    attributes::write_attrs_atomic_full(part_root, &sorted, &grouped, cluster.as_deref())
}

// ---------------------------------------------------------------------------
// Disk build (unlocked) + publish (locked)
// ---------------------------------------------------------------------------

/// A built (but unpublished) tmp generation for one partition.
struct BuiltPartition {
    rows0: usize,
    /// Live generation the build snapshot was taken against
    /// (recorded for diagnostics; reuse validity is decided
    /// inside `build_partition` against the marker).
    #[allow(dead_code)]
    live_gen: String,
    linked: Vec<bool>,
    /// True when the build's end-of-build syncs of the linked
    /// column files + sidecars completed (fresh builds set it
    /// directly; reuse reads the marker's `linked_synced=1` line,
    /// appended only after those syncs returned). Publish may
    /// skip its re-sync of those files when no rows were appended
    /// since the build snapshot (#402): the bytes are already
    /// durable, and re-syncing them under the commit guard is
    /// pure latency under disk saturation.
    linked_synced: bool,
    tmp: PathBuf,
}

/// Parse a `.alter-built` marker (`rows0=`/`gen=`/`linked=` lines,
/// plus the optional `linked_synced=1` completion line).
fn parse_built_marker(text: &str) -> Option<(usize, String, Vec<bool>, bool)> {
    let (mut rows0, mut gen, mut linked, mut linked_synced) = (None, None, None, false);
    for line in text.lines() {
        if let Some(v) = line.strip_prefix("rows0=") {
            rows0 = v.trim().parse().ok();
        } else if let Some(v) = line.strip_prefix("gen=") {
            gen = Some(v.trim().to_string());
        } else if let Some(v) = line.strip_prefix("linked=") {
            linked = Some(
                v.trim()
                    .split(',')
                    .filter(|s| !s.is_empty())
                    .map(|s| s.trim() == "1")
                    .collect(),
            );
        } else if line.trim() == "linked_synced=1" {
            linked_synced = true;
        }
    }
    Some((rows0?, gen?, linked?, linked_synced))
}

/// Fsync one file and, under test/fault-inject sync recording,
/// note it (the publish-path sync count is the #402 regression
/// signal: under disk saturation every sync under the commit
/// guard costs a journal commit).
fn sync_recorded(path: &Path) -> Result<()> {
    OpenOptions::new().write(true).open(path)?.sync_all()?;
    crate::table::record_synced_file(path);
    Ok(())
}

/// Append the converted/copied/filled bytes for rows
/// `[start, start+count)` of one final column to `out`.
/// `live_dir` is the CURRENT live generation; the basis (old)
/// schema names the source files there.
fn append_converted_range(
    ctx: &AlterCtx,
    out: &mut File,
    action: &ColAction,
    final_def: &ColumnDef,
    old_schema: &[ColumnDef],
    live_dir: &Path,
    start: usize,
    count: usize,
    using_plans: &HashMap<u32, crate::sql::expr::Expr>,
    fill_plans: &HashMap<u32, crate::sql::expr::Expr>,
) -> Result<()> {
    // Zero-row vacuous materialisation: with no rows to convert,
    // no value bytes are produced — in particular a fixed-tier
    // NUMERIC target (whose materialisation is otherwise
    // unsupported) needs no NULL-sentinel bytes for an empty range.
    if count == 0 {
        return Ok(());
    }
    match action {
        ColAction::Fill { default } => {
            let row = default_row_bytes(final_def, default, &ctx.interner)?;
            write_repeated(out, &row, count)
        }
        ColAction::FillEval => {
            let expr = fill_plans.get(&final_def.id).ok_or_else(|| {
                Error::TypeError(format!(
                    "missing fill expression for column {:?}",
                    final_def.name
                ))
            })?;
            // statement-constant fill — evaluate once under
            // this statement's zone/now and repeat the row bytes,
            // exactly the per-row path's value for every row.
            if !final_def.is_variable_numeric() && fill_expr_statement_constant(expr) {
                let now_ns = crate::sql::exec::wall_now_ns();
                let chunk = ChunkView {
                    base_row: 0,
                    deleted: None,
                    slices: Vec::new(),
                    len: 1,
                    dict: &ctx.dict,
                    now_ns,
                };
                let vec = eval_expr(expr, &chunk)?;
                let v = vec.get_value(0, &ctx.dict);
                let raw = RawScalar::from_value_typed(&v, expr.ty());
                let mut col = empty_column_for_def(final_def);
                push_typed(&mut col, final_def, &raw)?;
                let row = column_data_to_bytes(&col, &ctx.interner)?;
                return write_repeated(out, &row, count);
            }
            let now_ns = crate::sql::exec::wall_now_ns();
            let src_ty = expr.ty();
            let mut pos = start;
            let end = start + count;
            while pos < end {
                let n = CHUNK_ROWS.min(end - pos);
                let mut chunks: Vec<TypedChunk> = Vec::with_capacity(old_schema.len());
                for c in old_schema {
                    chunks.push(read_typed_range(&live_dir.join(&c.name), c, pos, n)?);
                }
                let slices: Vec<Option<ChunkCol<'_>>> = chunks
                    .iter()
                    .map(|tc| Some(ChunkCol::Storage(tc.as_slice())))
                    .collect();
                let chunk = ChunkView {
                    base_row: 0,
                    deleted: None,
                    slices,
                    len: n,
                    dict: &ctx.dict,
                    now_ns,
                };
                let vec = eval_expr(expr, &chunk)?;
                let mut col = empty_column_for_def(final_def);
                for i in 0..n {
                    let v = vec.get_value(i, &ctx.dict);
                    let raw = RawScalar::from_value_typed(&v, src_ty);
                    push_typed(&mut col, final_def, &raw)?;
                }

                let bytes = column_data_to_bytes(&col, &ctx.interner)?;
                out.write_all(&bytes)?;
                pos += n;
            }
            Ok(())
        }
        ColAction::Link { .. } => {
            // Only reached for a delta whose hardlink fell back to a
            // NULL fill at build time (missing source file): the
            // delta rows are NULLs of the final type.
            write_repeated(out, &null_bytes(final_def)?, count)
        }
        ColAction::Copy { src_old_idx } => {
            let src_def = &old_schema[*src_old_idx];
            // Raw byte copy is only sound when source and COPY
            // destination share type and typmod (the planner
            // guarantees this; hand-built WAL schemas might not).
            // The width comes from `require_fixed_width`, so a
            // variable-tier source fails cleanly instead of
            // dividing by a width of 0 below.
            if src_def.ty != final_def.ty || src_def.typmod != final_def.typmod {
                return Err(type_err(format!(
                    "implicit conversion from {} to {} requires USING",
                    src_def.ty.as_str(),
                    final_def.ty.as_str()
                )));
            }
            let width = src_def.require_fixed_width()?;
            let path = live_dir.join(&src_def.name);
            if !path.exists() {
                return write_repeated(out, &null_bytes(final_def)?, count);
            }
            let mut f = File::open(&path)?;
            f.seek(SeekFrom::Start((start * width) as u64))?;
            let mut buf = vec![0u8; count * width];
            let mut got = 0usize;
            while got < buf.len() {
                match f.read(&mut buf[got..]) {
                    Ok(0) => break,
                    Ok(n) => got += n,
                    Err(e) => return Err(Error::Io(e)),
                }
            }
            out.write_all(&buf[..got])?;
            let missing = (count * width).saturating_sub(got) / width;
            if missing > 0 {
                write_repeated(out, &null_bytes(final_def)?, missing)?;
            }
            Ok(())
        }
        ColAction::Convert { old_idx, using_sql } => {
            let old_def = &old_schema[*old_idx];
            let src_path = live_dir.join(&old_def.name);
            if let Some(expr) = using_sql
                .as_ref()
                .and_then(|_| using_plans.get(&final_def.id))
            {
                // USING: evaluate chunk-wise over the old generation.
                let src_ty = expr.ty();
                let mut pos = start;
                let end = start + count;
                while pos < end {
                    let n = CHUNK_ROWS.min(end - pos);
                    // Missing files still pad with NULL sentinels
                    // inside `read_typed_range`; conversion errors
                    // propagate instead of being masked as a fill.
                    let mut chunks: Vec<TypedChunk> = Vec::with_capacity(old_schema.len());
                    for c in old_schema {
                        chunks.push(read_typed_range(&live_dir.join(&c.name), c, pos, n)?);
                    }
                    let slices: Vec<Option<ChunkCol<'_>>> = chunks
                        .iter()
                        .map(|tc| Some(ChunkCol::Storage(tc.as_slice())))
                        .collect();
                    let chunk = ChunkView {
                        // Rewrites see every physical row: positions must not move, and
                        // tombstones are carried by the DELETE pointer, not applied here.
                        base_row: 0,
                        deleted: None,
                        slices,
                        len: n,
                        dict: &ctx.dict,
                        now_ns: 0,
                    };
                    let vec = eval_expr(expr, &chunk)?;
                    let mut col = empty_column_for_def(final_def);
                    for i in 0..n {
                        let v = vec.get_value(i, &ctx.dict);
                        let raw = RawScalar::from_value_typed(&v, src_ty);
                        push_typed(&mut col, final_def, &raw)?;
                    }
                    let bytes = column_data_to_bytes(&col, &ctx.interner)?;
                    out.write_all(&bytes)?;
                    pos += n;
                }
                Ok(())
            } else {
                // Implicit matrix conversion. The destination
                // width is required up front so a variable-tier
                // target fails cleanly even for an empty range.
                let out_width = require_materialisable_width(final_def)?;
                if !src_path.exists() {
                    return write_repeated(out, &null_bytes(final_def)?, count);
                }
                let mut pos = start;
                let end = start + count;
                while pos < end {
                    let n = CHUNK_ROWS.min(end - pos);
                    let tc = read_typed_range(&src_path, old_def, pos, n)?;
                    debug_assert_eq!(tc.len(), n);
                    let mut bytes = Vec::with_capacity(n * out_width);
                    for i in 0..n {
                        let s = scalar_at(&tc, i);
                        emit_scalar(final_def, &s, &mut bytes)?;
                    }
                    out.write_all(&bytes)?;
                    pos += n;
                }
                Ok(())
            }
        }
    }
}

/// Materialise a variable-tier numeric target's values for rows
/// `[start, start+count)` (task N7). Shared by the initial generation
/// build and the post-snapshot delta copy so both apply exactly the
/// §8.4 cast matrix (including USING and PG typmod rounding) rather
/// than silently NULL-filling rewritten rows.
fn variable_values_for_range(
    ctx: &AlterCtx,
    action: &ColAction,
    final_def: &ColumnDef,
    old_schema: &[ColumnDef],
    live_dir: &Path,
    start: usize,
    count: usize,
    using_plans: &HashMap<u32, crate::sql::expr::Expr>,
    fill_plans: &HashMap<u32, crate::sql::expr::Expr>,
) -> Result<Vec<Option<Decimal>>> {
    if count == 0 {
        return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(count);
    match action {
        ColAction::FillEval => {
            let expr = fill_plans.get(&final_def.id).ok_or_else(|| {
                Error::TypeError(format!(
                    "missing fill expression for column {:?}",
                    final_def.name
                ))
            })?;
            // statement-constant fill — evaluate once and
            // repeat the value (see `append_converted_range`).
            if fill_expr_statement_constant(expr) {
                let now_ns = crate::sql::exec::wall_now_ns();
                let chunk = ChunkView {
                    base_row: 0,
                    deleted: None,
                    slices: Vec::new(),
                    len: 1,
                    dict: &ctx.dict,
                    now_ns,
                };
                let vec = eval_expr(expr, &chunk)?;
                let v = vec.get_value(0, &ctx.dict);
                let raw = RawScalar::from_value_typed(&v, expr.ty());
                let mut col = ColumnData::NumericVar(Vec::new());
                push_typed(&mut col, final_def, &raw)?;
                let ColumnData::NumericVar(values) = col else {
                    unreachable!("variable target builds a NumericVar column")
                };
                let value = values.into_iter().next().unwrap_or(None);
                out.extend(std::iter::repeat_n(value, count));
            } else {
                let now_ns = crate::sql::exec::wall_now_ns();
                let src_ty = expr.ty();
                let mut pos = start;
                let end = start + count;
                while pos < end {
                    let n = CHUNK_ROWS.min(end - pos);
                    let mut chunks: Vec<TypedChunk> = Vec::with_capacity(old_schema.len());
                    for c in old_schema {
                        chunks.push(read_typed_range(&live_dir.join(&c.name), c, pos, n)?);
                    }
                    let slices: Vec<Option<ChunkCol<'_>>> = chunks
                        .iter()
                        .map(|tc| Some(ChunkCol::Storage(tc.as_slice())))
                        .collect();
                    let chunk = ChunkView {
                        base_row: 0,
                        deleted: None,
                        slices,
                        len: n,
                        dict: &ctx.dict,
                        now_ns,
                    };
                    let vec = eval_expr(expr, &chunk)?;
                    let mut col = ColumnData::NumericVar(Vec::new());
                    for i in 0..n {
                        let v = vec.get_value(i, &ctx.dict);
                        let raw = RawScalar::from_value_typed(&v, src_ty);
                        push_typed(&mut col, final_def, &raw)?;
                    }
                    let ColumnData::NumericVar(values) = col else {
                        unreachable!("variable target builds a NumericVar column")
                    };
                    out.extend(values);
                    pos += n;
                }
            }
        }
        ColAction::Fill { default } => {
            let value = match default {
                None => None,
                Some(ColumnDefault::Numeric(d)) => {
                    Some(decimal_for_var_target(final_def, d.clone())?)
                }
                Some(other) => {
                    return Err(type_err(format!(
                        "default for column {:?} has type {}, expected NUMERIC",
                        final_def.name,
                        other.ty().as_str()
                    )))
                }
            };
            out.extend(std::iter::repeat_n(value, count));
        }
        ColAction::Link { old_idx }
        | ColAction::Copy {
            src_old_idx: old_idx,
        } => {
            let src_def = &old_schema[*old_idx];
            if src_def.ty != ColumnType::Numeric || src_def.typmod != final_def.typmod {
                return Err(type_err(format!(
                    "implicit conversion from {} to {} requires USING",
                    src_def.ty.as_str(),
                    final_def.ty.as_str()
                )));
            }
            let tc = read_typed_range(&live_dir.join(&src_def.name), src_def, start, count)?;
            for i in 0..count {
                let d = scalar_to_decimal_opt(&scalar_at(&tc, i))?;
                out.push(
                    d.map(|d| decimal_for_var_target(final_def, d))
                        .transpose()?,
                );
            }
        }
        ColAction::Convert { old_idx, using_sql } => {
            if let Some(expr) = using_sql
                .as_ref()
                .and_then(|_| using_plans.get(&final_def.id))
            {
                let src_ty = expr.ty();
                let mut pos = start;
                let end = start + count;
                while pos < end {
                    let n = CHUNK_ROWS.min(end - pos);
                    let mut chunks: Vec<TypedChunk> = Vec::with_capacity(old_schema.len());
                    for c in old_schema {
                        chunks.push(read_typed_range(&live_dir.join(&c.name), c, pos, n)?);
                    }
                    let slices: Vec<Option<ChunkCol<'_>>> = chunks
                        .iter()
                        .map(|tc| Some(ChunkCol::Storage(tc.as_slice())))
                        .collect();
                    let chunk = ChunkView {
                        // Rewrites see every physical row: tombstones are
                        // carried by the DELETE pointer, not applied here.
                        base_row: 0,
                        deleted: None,
                        slices,
                        len: n,
                        dict: &ctx.dict,
                        now_ns: 0,
                    };
                    let vec = eval_expr(expr, &chunk)?;
                    let mut col = ColumnData::NumericVar(Vec::new());
                    for i in 0..n {
                        let v = vec.get_value(i, &ctx.dict);
                        let raw = RawScalar::from_value_typed(&v, src_ty);
                        push_typed(&mut col, final_def, &raw)?;
                    }
                    let ColumnData::NumericVar(values) = col else {
                        unreachable!("variable target builds a NumericVar column")
                    };
                    out.extend(values);
                    pos += n;
                }
            } else {
                let old_def = &old_schema[*old_idx];
                let path = live_dir.join(&old_def.name);
                let mut pos = start;
                let end = start + count;
                while pos < end {
                    let n = CHUNK_ROWS.min(end - pos);
                    let tc = read_typed_range(&path, old_def, pos, n)?;
                    for i in 0..n {
                        let d = scalar_to_decimal_opt(&scalar_at(&tc, i))?;
                        out.push(
                            d.map(|d| decimal_for_var_target(final_def, d))
                                .transpose()?,
                        );
                    }
                    pos += n;
                }
            }
        }
    }
    Ok(out)
}

/// Build (or reuse) the `.alter-tmp-<txid>` generation for one
/// partition at snapshot rows `R0` = rows present in the live
/// generation right now. Reuse requires a `.alter-built` marker
/// whose live generation still matches `CURRENT` and whose final
/// schema text matches — anything else discards and rebuilds.
/// Runs WITHOUT `commit_lock`: live appends only grow the files
/// being prefix-read (fixed-width rows), and hardlinked columns
/// track those appends by construction.
fn build_partition(
    ctx: &AlterCtx,
    spec: &AlterSpec,
    table_id: u64,
    basis_schema: &[ColumnDef],
    final_schema: &[ColumnDef],
    actions: &[ColAction],
    using_plans: &HashMap<u32, crate::sql::expr::Expr>,
    fill_plans: &HashMap<u32, crate::sql::expr::Expr>,
    part_root: &Path,
    date: Date,
    handle: Option<&TableHandle>,
) -> Result<BuiltPartition> {
    if let Some(h) = handle {
        // Flush buffered writers so the snapshot row count and the
        // prefix bytes are the durable ones. Brief writers-lock
        // hold only; INSERTs are not blocked behind the build.
        h.flush_disk_date(date)?;
    }
    // Compressed source: materialise a decoded raw mirror and build
    // from it (Link actions hardlink raw files; an encoded column
    // has none, and a missing source would fill NULLs — data loss).
    // The ALTER output generation is raw; re-compression is a later
    // sweep. `live_gen`/`live_rows` still describe the real live
    // generation (rows via the manifest, R1).
    let live_dir_real = resolve_storage_dir(part_root);
    let decoded_mirror: Option<PathBuf> =
        if crate::compression::generation_is_compressed(&live_dir_real) {
            let mirror = part_root.join(format!(".alter-decoded-{}", spec.txid));
            crate::compression::materialize_decoded_generation(
                &live_dir_real,
                part_root,
                basis_schema,
                &mirror,
            )?;
            Some(mirror)
        } else {
            None
        };
    let live_dir = decoded_mirror
        .clone()
        .unwrap_or_else(|| live_dir_real.clone());
    let live_gen = current_gen_name(part_root);
    let live_rows = rows_in_storage(&live_dir, basis_schema)?;
    let tmp = alter_tmp_dir(part_root, spec.txid);
    let final_text = format_schema_with_header(final_schema, table_id, spec.final_version());

    if tmp.is_dir() {
        let reusable = (|| -> Option<BuiltPartition> {
            let marker = fs::read_to_string(tmp.join(".alter-built")).ok()?;
            let schema_ok = fs::read_to_string(tmp.join(".alter-schema")).ok()? == final_text;
            let (rows0, gen, linked, linked_synced) = parse_built_marker(&marker)?;
            if schema_ok
                && gen == live_gen
                && rows0 <= live_rows
                && linked.len() == final_schema.len()
            {
                Some(BuiltPartition {
                    rows0,
                    live_gen: gen,
                    linked,
                    linked_synced,
                    tmp: tmp.clone(),
                })
            } else {
                None
            }
        })();
        if let Some(built) = reusable {
            if let Some(mirror) = &decoded_mirror {
                let _ = fs::remove_dir_all(mirror);
            }
            // Restore the staged symbols this tmp was baked with, so
            // publish flushes exactly the provisional ids in its files.
            if let Some((base, symbols)) = read_alter_symbols_marker(&tmp.join(ALTER_SYMBOLS_FILE))?
            {
                ctx.interner.restore_staged(base, &symbols)?;
            }
            fault_checkpoint(ALTER_FAULT_MID_BUILD)?;
            return Ok(built);
        }
        let _ = fs::remove_dir_all(&tmp);
    }
    fs::create_dir_all(&tmp)?;
    let rows0 = live_rows;
    let mut linked = vec![false; final_schema.len()];
    for (i, (fdef, action)) in final_schema.iter().zip(actions).enumerate() {
        let dst = tmp.join(&fdef.name);
        if fdef.is_var_blob_storage() {
            // A variable column is a file pair. A `Link` hardlinks both
            // files (and stays delta-shared via the inode); every other
            // action materialises the §8.4 cast result into a fresh
            // (offsets, blob) pair (task N7). Text-var columns
            // (issue #226) support Link and constant Fill here;
            // rewrites INTO text storage are gated Unsupported.
            if fdef.is_text_var_column() {
                match action {
                    ColAction::Link { old_idx } => {
                        let src = live_dir.join(&basis_schema[*old_idx].name);
                        if src.exists() {
                            link_or_copy(&src, &dst)?;
                            let src_blob = PathBuf::from(crate::types::var_blob_file_name(
                                &src.to_string_lossy(),
                            ));
                            let dst_blob = PathBuf::from(crate::types::var_blob_file_name(
                                &dst.to_string_lossy(),
                            ));
                            if src_blob.exists() {
                                link_or_copy(&src_blob, &dst_blob)?;
                            }
                            linked[i] = true;
                        } else {
                            write_empty_var_pair(&dst, rows0)?;
                        }
                    }
                    ColAction::Fill { default } => {
                        let value: Option<String> = match default {
                            None => None,
                            Some(ColumnDefault::Symbol(s)) => Some(s.clone()),
                            Some(other) => {
                                return Err(type_err(format!(
                                    "default for column {:?} has type {}, expected TEXT",
                                    fdef.name,
                                    other.ty().as_str()
                                )));
                            }
                        };
                        write_filled_text_var_pair(&dst, rows0, value.as_deref())?;
                    }
                    _ => {
                        return Err(Error::Unsupported(format!(
                            "ALTER rewrite into TEXT/VARCHAR storage for column {:?} \
                             is not supported yet (only unchanged columns and \
                             constant-default ADD COLUMN are)",
                            fdef.name
                        )));
                    }
                }
                continue;
            }
            match action {
                ColAction::Link { old_idx } => {
                    let src = live_dir.join(&basis_schema[*old_idx].name);
                    if src.exists() {
                        link_or_copy(&src, &dst)?;
                        let src_blob =
                            PathBuf::from(crate::types::var_blob_file_name(&src.to_string_lossy()));
                        let dst_blob =
                            PathBuf::from(crate::types::var_blob_file_name(&dst.to_string_lossy()));
                        if src_blob.exists() {
                            link_or_copy(&src_blob, &dst_blob)?;
                        }
                        linked[i] = true;
                    } else {
                        write_empty_var_pair(&dst, rows0)?;
                    }
                }
                _ => {
                    let values = variable_values_for_range(
                        ctx,
                        action,
                        fdef,
                        basis_schema,
                        &live_dir,
                        0,
                        rows0,
                        using_plans,
                        fill_plans,
                    )?;
                    write_var_pair(&dst, &values)?;
                }
            }
            continue;
        }
        match action {
            ColAction::Link { old_idx } => {
                let src = live_dir.join(&basis_schema[*old_idx].name);
                if src.exists() {
                    link_or_copy(&src, &dst)?;
                    linked[i] = true;
                } else {
                    let mut f = File::create(&dst)?;
                    // Zero rows: no NULL bytes to write (and none
                    // exist for NUMERIC); the empty file is the
                    // correct materialisation.
                    if rows0 > 0 {
                        write_repeated(&mut f, &null_bytes(fdef)?, rows0)?;
                    }
                    f.sync_all()?;
                }
            }
            _ => {
                let mut f = File::create(&dst)?;
                append_converted_range(
                    ctx,
                    &mut f,
                    action,
                    fdef,
                    basis_schema,
                    &live_dir,
                    0,
                    rows0,
                    using_plans,
                    fill_plans,
                )?;
                f.sync_all()?;
            }
        }
    }
    // `.gidx` hardlinks for value-identical columns whose grouped
    // flag survives (final grouped state read back through the
    // ops: SET GROUPED rebuilds below, CLEAR omits).
    let clear_g = clear_grouped_ids(&spec.ops);
    let basis_grouped_ids: HashSet<u32> = attributes::read_grouped(part_root)
        .unwrap_or_default()
        .iter()
        .filter_map(|(name, v)| {
            if *v {
                basis_schema
                    .iter()
                    .find(|c| c.name.eq_ignore_ascii_case(name))
                    .map(|c| c.id)
            } else {
                None
            }
        })
        .collect();
    for (fdef, action) in final_schema.iter().zip(actions) {
        let ColAction::Link { old_idx } = action else {
            continue;
        };
        if !basis_grouped_ids.contains(&fdef.id) || clear_g.contains(&fdef.id) {
            continue;
        }
        let old_gidx = GroupIndex::file_path(&live_dir, &basis_schema[*old_idx].name);
        if old_gidx.exists() {
            let _ = link_or_copy(&old_gidx, &GroupIndex::file_path(&tmp, &fdef.name));
        }
    }
    // SET GROUPED: build + persist the grouped index for the
    // snapshot rows (delta rows rebuild it again at publish).
    for id in set_grouped_ids(&spec.ops) {
        if let Some(idx) = final_schema.iter().position(|c| c.id == id) {
            let fdef = &final_schema[idx];
            if fdef.ty == ColumnType::Symbol {
                let symbols = read_symbol_values(&tmp.join(&fdef.name), rows0)?;
                GroupIndex::build(&symbols)?.save(&tmp, &fdef.name)?;
            }
        }
    }
    // `.parted` hardlink iff the cluster column id is unchanged
    // and its values are untouched (Link) — §4.3.1.
    {
        let basis_cluster = attributes::read_cluster(part_root);
        let final_cluster = spec.final_cluster_by.as_deref();
        let basis_id = basis_cluster.as_deref().and_then(|n| {
            basis_schema
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(n))
                .map(|c| c.id)
        });
        let final_id = final_cluster.and_then(|n| {
            final_schema
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(n))
                .map(|c| c.id)
        });
        if let (Some(b), Some(f), Some(fname), Some(bname)) =
            (basis_id, final_id, final_cluster, basis_cluster.as_deref())
        {
            if b == f {
                let untouched = final_schema
                    .iter()
                    .position(|c| c.id == f)
                    .is_some_and(|idx| matches!(actions.get(idx), Some(ColAction::Link { .. })));
                if untouched {
                    let src = live_dir.join(format!("{bname}.parted"));
                    if src.exists() {
                        let _ = link_or_copy(&src, &tmp.join(format!("{fname}.parted")));
                    }
                }
            }
        }
    }
    // Reuse markers + fsyncs (files already synced above; the
    // marker write itself + tmp dir entry must be durable before
    // any WAL/journal marker may reference this build).
    {
        let mut f = File::create(tmp.join(".alter-schema"))?;
        f.write_all(final_text.as_bytes())?;
        f.sync_all()?;
        let linked_str = linked
            .iter()
            .map(|l| if *l { "1" } else { "0" })
            .collect::<Vec<_>>()
            .join(",");
        let mut m = File::create(tmp.join(".alter-built"))?;
        m.write_all(format!("rows0={rows0}\ngen={live_gen}\nlinked={linked_str}\n").as_bytes())?;
        m.sync_all()?;
        // Staged symbols baked into this tmp (replicated builds):
        // persisted beside the reuse markers so tmp reuse and
        // crash replay flush the same provisional ids.
        write_alter_symbols_marker(&tmp, &ctx.interner)?;
    }
    // Durability (fix 3), paid HERE while unlocked: fsync every
    // hardlinked column file (shared inode — its contents may
    // exist only as page-cache appends) and every `.gidx` /
    // `.parted` sidecar created in the tmp generation.
    // Materialised columns were fsynced right after their final
    // write above. Publish re-syncs the linked files + sidecars
    // to flush the small append tail since this sync, keeping
    // the bulk writeback out of the commit-lock window (fix 4).
    for (i, fdef) in final_schema.iter().enumerate() {
        if linked[i] {
            let path = tmp.join(&fdef.name);
            if path.exists() {
                sync_recorded(&path)?;
            }
        }
    }
    if let Ok(rd) = fs::read_dir(&tmp) {
        for entry in rd.flatten() {
            let path = entry.path();
            let is_sidecar = path
                .extension()
                .is_some_and(|e| e == "gidx" || e == "parted");
            if is_sidecar && path.is_file() {
                sync_recorded(&path)?;
            }
        }
    }
    // Record that the linked-file syncs above completed, so a
    // later publish (possibly after a crash, reusing this tmp)
    // may skip re-syncing them when no rows were appended since
    // the snapshot (#402). Appending to the marker and fsyncing
    // it makes the claim durable only together with the syncs:
    // a crash before this point leaves the marker without the
    // line and publish re-syncs conservatively.
    {
        let mut m = OpenOptions::new()
            .append(true)
            .open(tmp.join(".alter-built"))?;
        m.write_all(b"linked_synced=1\n")?;
        m.sync_all()?;
    }
    // F5: strict — the generation must be durable before the
    // publish flip (strict CURRENT sync) points readers at it.
    crate::partition::sync_dir(&tmp)?;
    crate::partition::sync_dir(part_root)?;
    if let Some(mirror) = &decoded_mirror {
        let _ = fs::remove_dir_all(mirror);
    }
    fault_checkpoint(ALTER_FAULT_MID_BUILD)?;
    Ok(BuiltPartition {
        rows0,
        live_gen,
        linked,
        linked_synced: true,
        tmp,
    })
}

/// Publish one partition (caller holds `commit_lock` +
/// `repl_write_lock` on the engine path; recovery is
/// single-threaded). Idempotent per §5.2: already-final
/// partitions redo only `.attrs`; expected-version partitions
/// delta-copy + flip + schema/attrs; a flipped gen with a
/// pending `.schema` (`.alter-complete` marker) redoes the
/// schema/attrs writes.
fn publish_partition(
    ctx: &AlterCtx,
    spec: &AlterSpec,
    table_id: u64,
    part_root: &Path,
    date: Date,
    handle: Option<&TableHandle>,
) -> Result<()> {
    // Writer guard (#264) for the whole per-partition publish:
    // the build reads the live files, so an append on any handle
    // either completes before the build reads them or waits until
    // after the flip + schema writes. (The engine path already
    // holds commit + publish gate; this guard is what a stale or
    // replication handle — neither of which takes those — shares
    // with appends.)
    let _writer_entry = crate::partition::writer_guard_entry(part_root);
    let _writer_guard = _writer_entry.mutex.lock();
    // #331 decision 5 (ALTER replay safety): a staging-only
    // partition (`.seg-*`/`.copy-tmp-*`/`.alter-tmp-*` entries, no
    // usable `.schema`) is skipped, never read and never removed —
    // its `.schema` is written at COPY commit from the then-current
    // table schema, and dead-transaction staging is the #303 boot
    // recovery's job. Reading the missing `.schema` here is what
    // poisoned WAL/Raft replay when an ALTER record met an
    // in-flight segment COPY. Only this ALTER's own tmp dir (built
    // by the leader prebuild for this publish) is discarded.
    let own_tmp = alter_tmp_dir(part_root, spec.txid);
    let own_tmp_name = own_tmp
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    if !part_root.join(".schema").is_file()
        && crate::partition::partition_has_staging_entries_excluding(part_root, Some(&own_tmp_name))
    {
        eprintln!(
            "[esuyo] skipping ALTER publish for staging-only partition {} (pending COPY recovery; left untouched)",
            part_root.display()
        );
        if own_tmp.exists() {
            let _ = fs::remove_dir_all(&own_tmp);
        }
        return Ok(());
    }
    // Schema-less with no foreign staging: this publish's own tmp
    // is dead weight (the partition is removed by the provably-
    // empty skip below or fails loudly) — drop it first so the
    // staging scan inside that check sees the partition as it is.
    if !part_root.join(".schema").is_file() && own_tmp.exists() {
        let _ = fs::remove_dir_all(&own_tmp);
    }
    // #307 defensive ALTER apply: a provably empty schema-less
    // partition (the old empty-date SEAL skeleton: `CURRENT` +
    // zero-length column files, layout pinning 0 body rows) is
    // skipped and removed instead of failing the read below — that
    // failure poisoned the node in WAL mode and bricked the data
    // dir on replay. A schema-less partition holding data falls
    // through to the loud read error.
    if crate::partition::schema_less_partition_is_provably_empty(part_root) {
        eprintln!(
            "[esuyo] skipping ALTER publish for provably empty schema-less partition {} (removed)",
            part_root.display()
        );
        let _ = fs::remove_dir_all(part_root);
        if let Some(parent) = part_root.parent() {
            let _ = crate::partition::sync_dir(parent);
        }
        return Ok(());
    }
    let parsed: ParsedSchema = read_schema_file_full(&part_root.join(".schema"))?;
    let table_id = parsed.table_id.unwrap_or(table_id);
    let final_version = spec.final_version();

    if parsed.version == final_version && parsed.columns == spec.final_schema {
        // Crash replay of a publish that died before its staged
        // flush: the live generation's marker named the symbols its
        // files reference — flush them before anything reads them.
        flush_alter_symbols_from_gen(ctx, &resolve_storage_dir(part_root))?;
        let actions = classify(&parsed.columns, &spec.final_schema, &spec.ops);
        write_attrs_for(
            part_root,
            &parsed.columns,
            &spec.final_schema,
            &spec.ops,
            &actions,
            spec.final_cluster_by.as_deref(),
        )?;
        // Idempotent-complete replay: a crash may have left this
        // partition at final schema before the tombstone pointer was
        // rebound; finish it from this ALTER's live-gen marker.
        carry_forward_alter_tombstones(part_root, spec.txid)?;
        carry_forward_alter_updated(part_root, spec.txid)?;
        return Ok(());
    }

    // Flipped-but-schema-pending detection: the live generation
    // carries this txid's `.alter-complete` marker (which also
    // embeds the basis schema, so `.attrs` names still resolve
    // after a crash between the flip and the `.schema` write —
    // rebuilding from the flipped generation would read final
    // file names against basis names and corrupt renames).
    let live_dir = resolve_storage_dir(part_root);
    let complete_marker = fs::read_to_string(live_dir.join(".alter-complete")).ok();
    // The marker's txid alone does not prove this generation was
    // built for THIS alter: a previous alter's `.alter-complete`
    // rides along in its generation forever, so the same txid
    // must never be recycled for a different alter (real WAL
    // txids are unique). Require every final-schema column file
    // to be present in the live generation (a gen built by
    // `build_partition` always carries all of them); a stale
    // marker from an earlier alter whose generation lacks a
    // newly added column then falls through to the normal
    // build+publish path instead of stranding the column.
    let flipped_pending = complete_marker.as_deref().is_some_and(|t| {
        t.lines().any(|l| {
            l.strip_prefix("txid=")
                .is_some_and(|v| v.trim().parse::<u64>().ok() == Some(spec.txid))
        })
    }) && spec
        .final_schema
        .iter()
        .all(|c| live_dir.join(&c.name).exists());
    if flipped_pending {
        // Same staged-flush replay as the already-final branch: the
        // flipped generation's files may reference symbols the live
        // dictionary does not have yet.
        flush_alter_symbols_from_gen(ctx, &live_dir)?;
        write_schema_file_with_header(
            &part_root.join(".schema"),
            &spec.final_schema,
            table_id,
            final_version,
        )?;
        let basis = complete_marker
            .as_deref()
            .and_then(|t| t.split_once("basis---\n"))
            .and_then(|(_, text)| parse_schema_text(text).ok())
            .unwrap_or_else(|| parsed.columns.clone());
        let actions = classify(&basis, &spec.final_schema, &spec.ops);
        write_attrs_for(
            part_root,
            &basis,
            &spec.final_schema,
            &spec.ops,
            &actions,
            spec.final_cluster_by.as_deref(),
        )?;
        // The live generation carries THIS ALTER's marker (with the
        // pre-flip tombstone decision), so finish the carry-forward
        // even when the crash happened after the flip.
        carry_forward_alter_tombstones(part_root, spec.txid)?;
        carry_forward_alter_updated(part_root, spec.txid)?;
        fault_checkpoint(ALTER_FAULT_MID_SCHEMA)?;
        return Ok(());
    }
    if parsed.version != spec.expected_version {
        return Err(Error::CorruptLog(format!(
            "ALTER partition {} is at schema version {} (expected {} or final {})",
            part_root.display(),
            parsed.version,
            spec.expected_version,
            final_version
        )));
    }

    // Basis = this partition's own pre-ALTER schema.
    let basis = parsed.columns.clone();
    let actions = classify(&basis, &spec.final_schema, &spec.ops);
    let using_plans = build_using_plans(ctx.planner, &basis, &spec.ops)?;
    let fill_plans = build_fill_plans(ctx.planner, &basis, &spec.ops)?;

    // UPDATE §4.6: refuse shape changes over live sparse patches
    // (unchanged columns carry forward below).
    validate_alter_against_updated(
        ctx.planner,
        part_root,
        &basis,
        &spec.final_schema,
        &spec.ops,
    )?;

    // Per-partition DROP discriminator (#192/#200): a DROP is
    // metadata-only on this partition unless its live generation
    // names the dropped column in schema-validated state (a
    // compressed manifest / codec-fenced layout). Decided here,
    // per partition, under the caller's commit lock + publish
    // gate — the same lock COMPRESS publishes under — so a
    // COMPRESS that landed after the leader prebuild check is
    // honoured (rebuild) and none can land before the `.schema`
    // write below.
    if is_metadata_only(&actions, &basis, &spec.final_schema)
        && !partition_live_gen_names_dropped(part_root, &basis, &spec.final_schema)
    {
        // Metadata-only ALTER (§4.3): no generation build; the
        // commit is the `.schema` rewrite (atomic per partition),
        // plus `.attrs`. SET GROUPED materialises `.gidx` into the
        // live generation first so a crash before the schema write
        // simply rebuilds it on roll-forward.
        let storage = resolve_storage_dir(part_root);
        let rows = rows_in_storage(&storage, &spec.final_schema)?;
        for id in set_grouped_ids(&spec.ops) {
            if let Some(fdef) = spec.final_schema.iter().find(|c| c.id == id) {
                if fdef.ty == ColumnType::Symbol && storage.join(&fdef.name).exists() {
                    let symbols = read_symbol_values(&storage.join(&fdef.name), rows)?;
                    GroupIndex::build(&symbols)?.save(&storage, &fdef.name)?;
                }
            }
        }
        for id in clear_grouped_ids(&spec.ops) {
            if let Some(fdef) = spec.final_schema.iter().find(|c| c.id == id) {
                let _ = fs::remove_file(GroupIndex::file_path(&storage, &fdef.name));
            }
        }
        let _ = handle;
        write_schema_file_with_header(
            &part_root.join(".schema"),
            &spec.final_schema,
            table_id,
            final_version,
        )?;
        write_attrs_for(
            part_root,
            &basis,
            &spec.final_schema,
            &spec.ops,
            &actions,
            spec.final_cluster_by.as_deref(),
        )?;
        fault_checkpoint(ALTER_FAULT_MID_SCHEMA)?;
        return Ok(());
    }

    // Data ALTER: obtain the built tmp (reuse or fresh build),
    // delta-copy rows appended since R0, mark complete, rename,
    // flip, then schema/attrs.
    let mut seg = std::time::Instant::now();
    let mut built = build_partition(
        ctx,
        spec,
        table_id,
        &basis,
        &spec.final_schema,
        &actions,
        &using_plans,
        &fill_plans,
        part_root,
        date,
        handle,
    )?;
    let live_dir = resolve_storage_dir(part_root);
    let mut r1 = rows_in_storage(&live_dir, &basis)?;
    if r1 < built.rows0 {
        // Live generation shrank under the build (seal permutation
        // or a truncate): the snapshot prefix is not a prefix of
        // the live rows any more — discard and rebuild against
        // the current live generation (delta becomes empty).
        let _ = fs::remove_dir_all(&built.tmp);
        built = build_partition(
            ctx,
            spec,
            table_id,
            &basis,
            &spec.final_schema,
            &actions,
            &using_plans,
            &fill_plans,
            part_root,
            date,
            handle,
        )?;
        r1 = built.rows0;
    }
    let build_elapsed = seg.elapsed();
    seg = std::time::Instant::now();
    if r1 > built.rows0 {
        let start = built.rows0;
        let count = r1 - start;
        for (i, (fdef, action)) in spec.final_schema.iter().zip(actions.iter()).enumerate() {
            if built.linked[i] {
                continue; // shared inode already carries the delta
            }
            if fdef.is_text_var_column() {
                // Delta rows for a constant-fill text column (issue
                // #226); Link columns were skipped above via the
                // shared inode, and other rewrites into text were
                // gated Unsupported at build time.
                let value: Option<String> = match action {
                    ColAction::Fill { default } => match default {
                        None => None,
                        Some(ColumnDefault::Symbol(s)) => Some(s.clone()),
                        Some(other) => {
                            return Err(type_err(format!(
                                "default for column {:?} has type {}, expected TEXT",
                                fdef.name,
                                other.ty().as_str()
                            )));
                        }
                    },
                    _ => {
                        return Err(Error::Unsupported(format!(
                            "ALTER rewrite into TEXT/VARCHAR storage for column {:?} \
                             is not supported yet",
                            fdef.name
                        )));
                    }
                };
                append_text_var_pair(&built.tmp.join(&fdef.name), start, &vec![value; count])?;
                continue;
            }
            if fdef.is_variable_numeric() {
                // Convert the rows appended since the snapshot with
                // the same cast matrix as the prefix (task N7); a
                // bare zero-offset append would silently NULL them.
                let values = variable_values_for_range(
                    ctx,
                    action,
                    fdef,
                    &basis,
                    &live_dir,
                    start,
                    count,
                    &using_plans,
                    &fill_plans,
                )?;
                append_var_pair(&built.tmp.join(&fdef.name), start, &values)?;
                continue;
            }
            let mut f = OpenOptions::new()
                .append(true)
                .open(built.tmp.join(&fdef.name))?;
            append_converted_range(
                ctx,
                &mut f,
                action,
                fdef,
                &basis,
                &live_dir,
                start,
                count,
                &using_plans,
                &fill_plans,
            )?;
            f.sync_all()?;
        }
        // SET GROUPED indexes must cover the delta rows too.
        for id in set_grouped_ids(&spec.ops) {
            if let Some(fdef) = spec.final_schema.iter().find(|c| c.id == id) {
                if fdef.ty == ColumnType::Symbol {
                    let symbols = read_symbol_values(&built.tmp.join(&fdef.name), r1)?;
                    GroupIndex::build(&symbols)?.save(&built.tmp, &fdef.name)?;
                }
            }
        }
    }
    // Refresh the staged-symbols marker with any symbols the delta
    // copy materialised, so the renamed generation carries the full
    // pending list its files reference. With no delta rows the
    // staged list is exactly the one the build persisted beside
    // its tmp (fresh build) or restored from that marker (reuse),
    // so the rewrite would only re-fsync identical bytes (#402).
    let delta_empty = r1 == built.rows0;
    if !delta_empty {
        write_alter_symbols_marker(&built.tmp, &ctx.interner)?;
    }
    // Completion marker INSIDE the tmp gen (it travels with the
    // rename, so a flipped-but-schema-pending partition is
    // recognisable after a crash — see the branch above). The
    // `carry_deleted` line records whether a LIVE tombstone pointer
    // was bound to the pre-flip generation: carry-forward after the
    // flip (and on crash replay) is gated on this, so an inert
    // pointer is never resurrected and a pointer whose layout the
    // flip invalidated is rebound before readers resume.
    {
        let carry_deleted = tombstone_live_before_alter(part_root, &basis)?;
        let carry_updated = updated_live_before_alter(part_root, &basis)?;
        let mut m = File::create(built.tmp.join(".alter-complete"))?;
        m.write_all(
            format!(
                "txid={}\nrows1={r1}\ncarry_deleted={}\ncarry_updated={}\nbasis---\n{}",
                spec.txid,
                u8::from(carry_deleted),
                u8::from(carry_updated),
                format_schema(&basis)
            )
            .as_bytes(),
        )?;
        m.sync_all()?;
    }
    // Commit point: the completion marker travels with the rename,
    // so its directory entry must be journaled before the flip can
    // acknowledge the ALTER. Best-effort syncing here could lose the
    // whole generation on power loss after ENOSPC.
    crate::partition::sync_dir(&built.tmp)?;
    fault_checkpoint(ALTER_FAULT_AFTER_MARKER)?;
    // Deterministic post-commit kill point (test/fault-inject
    // only): marker durable, rename/flip not yet done.
    alter_publish_pause_hook();
    let delta_elapsed = seg.elapsed();
    seg = std::time::Instant::now();

    // Durability (fix 3): before the rename + CURRENT flip, every
    // file of the new generation must be durable. Materialised
    // columns were fsynced after their final write (build and
    // delta-copy above) and the markers at creation; what remains
    // is flushes for files others may have written since:
    // hardlinked columns (live appends during the build window
    // share the inode) and `.gidx`/`.parted` sidecars. The bulk
    // writeback already happened at build end (unlocked); this
    // loop flushes only the append tail since then.
    {
        // Linked files (and their sidecars) were fsynced at build
        // end — `linked_synced` proves it, including across a
        // crash-reuse via the marker line. The only bytes that
        // can have landed since are appends through the shared
        // inode, i.e. delta rows; with none, re-syncing them here
        // (under commit_lock + publish gate + writer guard) only
        // re-pays journal commits the build already paid (#402).
        // Variable-blob pair files were not covered by the
        // build-end syncs, so they are always synced here.
        let skip_linked_syncs = delta_empty && built.linked_synced;
        let mut entries: Vec<PathBuf> = Vec::new();
        for (i, fdef) in spec.final_schema.iter().enumerate() {
            if built.linked[i] {
                let path = built.tmp.join(&fdef.name);
                if path.exists() {
                    if fdef.is_var_blob_storage() {
                        if !skip_linked_syncs {
                            entries.push(path.clone());
                        }
                        let blob = PathBuf::from(crate::types::var_blob_file_name(
                            &path.to_string_lossy(),
                        ));
                        if blob.exists() {
                            entries.push(blob);
                        }
                    } else if !skip_linked_syncs {
                        entries.push(path.clone());
                    }
                }
            }
        }
        if !skip_linked_syncs {
            if let Ok(rd) = fs::read_dir(&built.tmp) {
                for entry in rd.flatten() {
                    let path = entry.path();
                    if path.is_file()
                        && path
                            .extension()
                            .is_some_and(|e| e == "gidx" || e == "parted")
                    {
                        entries.push(path);
                    }
                }
            }
        }
        entries.sort();
        entries.dedup();
        for path in &entries {
            sync_recorded(path)?;
        }
        // No second `sync_dir(tmp)` here: the completion-marker
        // sync above already journaled every entry the rename
        // carries (delta sidecars are written before it), and
        // the file syncs just done create no entries (#402).
    }

    let fsync_elapsed = seg.elapsed();
    seg = std::time::Instant::now();
    let gen_name = next_generation_name(part_root);
    fs::rename(&built.tmp, part_root.join(&gen_name))?;
    // Journal the generation rename before CURRENT can be flipped.
    crate::partition::sync_dir(part_root)?;
    fault_checkpoint(ALTER_FAULT_PRE_FLIP)?;
    flip_current(part_root, &gen_name)?;
    fault_checkpoint(ALTER_FAULT_AFTER_FLIP)?;
    let flip_elapsed = seg.elapsed();
    seg = std::time::Instant::now();
    write_schema_file_with_header(
        &part_root.join(".schema"),
        &spec.final_schema,
        table_id,
        final_version,
    )?;
    write_attrs_for(
        part_root,
        &basis,
        &spec.final_schema,
        &spec.ops,
        &actions,
        spec.final_cluster_by.as_deref(),
    )?;
    // §22.2: rebind the live pointer to the generation we just
    // flipped to and its layout descriptor. Bitmap bytes and row
    // positions are untouched — deleted rows stay masked, live
    // rows stay visible. Rollback (if a later partition fails)
    // restores the pre-ALTER pointer bytes.
    carry_forward_alter_tombstones(part_root, spec.txid)?;
    carry_forward_alter_updated(part_root, spec.txid)?;
    fault_checkpoint(ALTER_FAULT_MID_SCHEMA)?;
    if alter_timing_enabled() {
        eprintln!(
            "[esuyo-alter-timing] partition {date} build={build_elapsed:?} \
             delta={delta_elapsed:?} fsync={fsync_elapsed:?} flip={flip_elapsed:?} \
             schema={:?}",
            seg.elapsed()
        );
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Publish rollback (review fix 1): capture each partition's mutable
// pre-publish state so a failure partway through publish (disk
// full, I/O error on partition k of n) can undo every already-
// converted partition while the commit lock is still held — the
// ALTER then fails cleanly and INSERTs continue against the old
// catalog handle instead of writing old-shape rows into converted
// partitions. If undo itself fails, publish is retried
// (roll-forward; `publish_partition` is idempotent per partition).
// ---------------------------------------------------------------------------

/// Pre-publish snapshot of one partition's mutable publish targets:
/// `.schema`/`.attrs` bytes, the `CURRENT` target, the generation
/// directories present, and the grouped-index sidecars in the live
/// generation.
struct PartitionRollback {
    part_root: PathBuf,
    live_dir: PathBuf,
    schema: Option<Vec<u8>>,
    attrs: Option<Vec<u8>>,
    /// Raw pre-ALTER `.deleted` pointer bytes. ALTER carry-forward
    /// rewrites this in place after the flip; rollback restores the
    /// original so the pointer binds the generation `CURRENT` is
    /// flipped back to (never a stranded, now-deleted generation).
    deleted_pointer: Option<Vec<u8>>,
    /// Raw pre-ALTER `.updated` pointer bytes (ALTER carry-forward
    /// twin of `deleted_pointer`).
    updated_pointer: Option<Vec<u8>>,
    /// Raw pre-ALTER `.layout` bytes (codec_crc fence state for a
    /// compressed source generation).
    layout: Option<Vec<u8>>,
    current: Option<String>,
    gens: Vec<PathBuf>,
    gidx: Vec<(PathBuf, Vec<u8>)>,
}

/// Atomically replace `path` with `bytes` (temp + fsync + rename +
/// dir sync), or remove `path` when `bytes` is `None`.
fn restore_file_bytes(path: &Path, bytes: Option<&[u8]>) -> Result<()> {
    match bytes {
        None => {
            let _ = fs::remove_file(path);
            if let Some(parent) = path.parent() {
                crate::partition::sync_dir(parent)?;
            }
            Ok(())
        }
        Some(bytes) => {
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".rollback-tmp");
            let tmp = PathBuf::from(tmp_os);
            {
                let mut f = File::create(&tmp)?;
                f.write_all(bytes)?;
                f.sync_all()?;
            }
            fs::rename(&tmp, path)?;
            if let Some(parent) = path.parent() {
                crate::partition::sync_dir(parent)?;
            }
            Ok(())
        }
    }
}

fn capture_partition_rollback(part_root: &Path) -> PartitionRollback {
    let live_dir = resolve_storage_dir(part_root);
    let mut gens = Vec::new();
    if let Ok(rd) = fs::read_dir(part_root) {
        for entry in rd.flatten() {
            if entry
                .file_name()
                .to_str()
                .is_some_and(crate::partition::is_generation_name)
            {
                gens.push(entry.path());
            }
        }
    }
    let mut gidx = Vec::new();
    if let Ok(rd) = fs::read_dir(&live_dir) {
        for entry in rd.flatten() {
            let path = entry.path();
            if path.extension().is_some_and(|e| e == "gidx") {
                if let Ok(bytes) = fs::read(&path) {
                    gidx.push((path, bytes));
                }
            }
        }
    }
    let current = fs::read_to_string(part_root.join(crate::partition::CURRENT_FILE))
        .ok()
        .and_then(|text| {
            let name = text.trim();
            crate::partition::is_generation_name(name).then(|| name.to_string())
        });
    PartitionRollback {
        part_root: part_root.to_path_buf(),
        live_dir,
        schema: fs::read(part_root.join(".schema")).ok(),
        attrs: fs::read(part_root.join(".attrs")).ok(),
        deleted_pointer: fs::read(part_root.join(crate::partition::DELETED_POINTER_FILE)).ok(),
        updated_pointer: fs::read(part_root.join(crate::partition::UPDATED_POINTER_FILE)).ok(),
        layout: fs::read(part_root.join(crate::partition::LAYOUT_FILE)).ok(),
        current,
        gens,
        gidx,
    }
}

/// Restore the captured `.gidx` sidecars in the live generation
/// and remove any the failed publish created there (metadata-only
/// SET/DROP GROUPED path).
fn restore_gidx_sidecars(snap: &PartitionRollback) -> Result<()> {
    for (path, bytes) in &snap.gidx {
        restore_file_bytes(path, Some(bytes))?;
    }
    if let Ok(rd) = fs::read_dir(&snap.live_dir) {
        for entry in rd.flatten() {
            let path = entry.path();
            if path.extension().is_some_and(|e| e == "gidx")
                && !snap.gidx.iter().any(|(p, _)| p == &path)
            {
                let _ = fs::remove_file(&path);
            }
        }
    }
    Ok(())
}

/// Delete generation dirs the failed publish created (never the
/// generation `CURRENT` was flipped back to, never one that
/// existed at capture time).
fn remove_new_generations(snap: &PartitionRollback) -> Result<()> {
    if let Ok(rd) = fs::read_dir(&snap.part_root) {
        for entry in rd.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str().map(str::to_owned)) else {
                continue;
            };
            if !crate::partition::is_generation_name(&name) {
                continue;
            }
            if snap.current.as_deref() == Some(name.as_str()) {
                continue;
            }
            if !snap.gens.contains(&path) {
                let _ = fs::remove_dir_all(&path);
            }
        }
    }
    sync_dir_best_effort(&snap.part_root);
    Ok(())
}

/// Undo one partition's publish: flip `CURRENT` back first (so
/// readers and reopened writers see the old generation), restore
/// `.schema`/`.attrs` and the live generation's `.gidx` sidecars
/// byte-for-byte, then delete generations the failed publish
/// created (never the one `CURRENT` was flipped back to).
/// Best-effort per step: the first error is returned after all
/// steps ran.
fn rollback_partition(snap: &PartitionRollback) -> Result<()> {
    // Writer guard (#264) across flip-back/removal + new-generation
    // deletion: no append can be mid-write into the generation
    // being discarded (or the one being restored) across the flip.
    let _writer_entry = crate::partition::writer_guard_entry(&snap.part_root);
    let _writer_guard = _writer_entry.mutex.lock();
    let mut first_err: Option<Error> = None;
    let mut note = |r: Result<()>| {
        if let Err(e) = r {
            if first_err.is_none() {
                first_err = Some(e);
            }
        }
    };
    note(match &snap.current {
        Some(gen) => flip_current(&snap.part_root, gen),
        None => crate::partition::remove_current(&snap.part_root),
    });
    note(restore_file_bytes(
        &snap.part_root.join(".schema"),
        snap.schema.as_deref(),
    ));
    note(restore_file_bytes(
        &snap.part_root.join(".attrs"),
        snap.attrs.as_deref(),
    ));
    note(restore_file_bytes(
        &snap.part_root.join(crate::partition::DELETED_POINTER_FILE),
        snap.deleted_pointer.as_deref(),
    ));
    note(restore_file_bytes(
        &snap.part_root.join(crate::partition::UPDATED_POINTER_FILE),
        snap.updated_pointer.as_deref(),
    ));
    note(restore_file_bytes(
        &snap.part_root.join(crate::partition::LAYOUT_FILE),
        snap.layout.as_deref(),
    ));
    note(restore_gidx_sidecars(snap));
    note(remove_new_generations(snap));
    match first_err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Undo a whole publish: partitions in reverse order, then the
/// table `.cluster` config.
fn rollback_all(
    snaps: &[PartitionRollback],
    cluster_path: &Path,
    cluster_before: Option<&[u8]>,
) -> Result<()> {
    let mut first_err: Option<Error> = None;
    for snap in snaps.iter().rev() {
        if let Err(e) = rollback_partition(snap) {
            if first_err.is_none() {
                first_err = Some(e);
            }
        }
    }
    if let Err(e) = restore_file_bytes(cluster_path, cluster_before) {
        if first_err.is_none() {
            first_err = Some(e);
        }
    }
    match first_err {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Whether `part_root` carries a LIVE tombstone pointer at the
/// pre-ALTER generation (validated load — a corrupt live pointer is
/// a hard error, never read as "no tombstones"). Called before the
/// flip so the decision is recorded in the `.alter-complete` marker
/// that travels with the new generation; an inert pointer (left by
/// an intervening seal) is never resurrected.
fn tombstone_live_before_alter(part_root: &Path, basis_schema: &[ColumnDef]) -> Result<bool> {
    let rows = rows_in_storage(&resolve_storage_dir(part_root), basis_schema)? as u64;
    Ok(crate::partition::load_deleted_state(part_root, rows)?.is_some())
}

/// Carry a committed tombstone pointer into the generation an ALTER
/// just published (the delete design notes §22.2). The bitmap bytes, `txid`,
/// `snapshot_end`, `deleted_count` and CRC are unchanged — ALTER
/// preserves row order/count — so only the generation binding and
/// the layout descriptor are rebound. Gated on this ALTER's
/// `.alter-complete` marker in the *live* generation: a crash at
/// any fault point replays publish idempotently and still finds the
/// marker, while a stale marker from an earlier ALTER (different
/// txid) is ignored.
fn carry_forward_alter_tombstones(part_root: &Path, txid: u64) -> Result<()> {
    let live_dir = resolve_storage_dir(part_root);
    let Some(marker) = fs::read_to_string(live_dir.join(".alter-complete")).ok() else {
        return Ok(());
    };
    if !marker.lines().any(|l| {
        l.strip_prefix("txid=")
            .is_some_and(|v| v.trim().parse::<u64>().ok() == Some(txid))
    }) || !marker.lines().any(|l| l.trim() == "carry_deleted=1")
    {
        return Ok(());
    }
    let Some(mut ptr) = crate::partition::DeletedPointer::read_from(part_root)? else {
        return Ok(());
    };
    ptr.gen_name = crate::partition::live_generation_name(part_root);
    ptr.layout = crate::partition::current_layout_desc(part_root)?;
    ptr.write_atomic(part_root)
}

/// Whether `part_root` carries a LIVE UPDATE overlay at the
/// pre-ALTER generation (UPDATE twin of
/// [`tombstone_live_before_alter`]).
fn updated_live_before_alter(part_root: &Path, basis_schema: &[ColumnDef]) -> Result<bool> {
    let rows = rows_in_storage(&resolve_storage_dir(part_root), basis_schema)? as u64;
    Ok(crate::partition::load_updated_state(part_root, rows, basis_schema)?.is_some())
}

/// Whether a retype `USING` expression reads column `target`.
/// Plans the expression against the basis schema and checks the
/// referenced column indexes (precise); if planning fails, falls
/// back to a case-insensitive identifier-token scan (the build
/// path surfaces the planning error itself afterwards).
fn using_sql_references_column(
    planner: &crate::Engine,
    basis_schema: &[ColumnDef],
    text: &str,
    target: &ColumnDef,
) -> bool {
    match crate::sql::plan::plan_alter_using_sql(planner, basis_schema, text) {
        Ok(expr) => {
            let mut cols = std::collections::BTreeSet::new();
            expr.collect_columns(&mut cols);
            cols.iter()
                .any(|&idx| basis_schema.get(idx).is_some_and(|d| d.id == target.id))
        }
        Err(_) => sql_text_references_identifier(text, &target.name),
    }
}

/// Case-insensitive whole-identifier scan of `text` for `name`
/// (fallback when a USING expression cannot be planned here).
fn sql_text_references_identifier(text: &str, name: &str) -> bool {
    let mut token = String::new();
    let flush = |token: &mut String| -> bool {
        let hit = token.eq_ignore_ascii_case(name);
        token.clear();
        hit
    };
    for ch in text.chars() {
        if ch.is_alphanumeric() || ch == '_' {
            token.push(ch);
        } else if flush(&mut token) {
            return true;
        }
    }
    flush(&mut token)
}

/// Refuse an ALTER that would strand a live UPDATE overlay (UPDATE
/// design §4.6): a patched column that is dropped, retyped, copied
/// over (`COPY... TO` it), copied FROM (`COPY... FROM` it — the
/// build reads raw base bytes, so the copy would resurrect stale
/// values), renamed, or referenced by a retype `USING` expression
/// (same raw-read problem) cannot keep its sparse cells meaningful
/// in the new generation. Unchanged surviving columns carry
/// forward (raw bytes are preserved by the build and the pointer
/// is rebound). Checked pre-log on the leader and again at publish
/// on every node; sealing first bakes the overlay and makes any
/// ALTER legal.
fn validate_alter_against_updated(
    planner: &crate::Engine,
    part_root: &Path,
    basis_schema: &[ColumnDef],
    final_schema: &[ColumnDef],
    ops: &[crate::repl::record::AlterOp],
) -> Result<()> {
    let rows = rows_in_storage(&resolve_storage_dir(part_root), basis_schema)? as u64;
    let Some(state) = crate::partition::load_updated_state(part_root, rows, basis_schema)? else {
        return Ok(());
    };
    let refuse = |what: String| {
        Error::Unsupported(format!(
            "ALTER TABLE over partition {} with live UPDATE patches: {what}; \
             seal the partition first to bake the updates",
            part_root.display()
        ))
    };
    for patch in &state.patches {
        let Some(basis_def) = basis_schema.iter().find(|d| d.name == patch.name) else {
            continue;
        };
        for op in ops {
            match op {
                crate::repl::record::AlterOp::DropColumn { id } if *id == basis_def.id => {
                    return Err(refuse(format!(
                        "patched column {:?} is dropped",
                        patch.name
                    )));
                }
                crate::repl::record::AlterOp::RetypeColumn { id, .. } if *id == basis_def.id => {
                    return Err(refuse(format!(
                        "patched column {:?} is retyped",
                        patch.name
                    )));
                }
                crate::repl::record::AlterOp::CopyColumn { dst_id, .. }
                    if *dst_id == basis_def.id =>
                {
                    return Err(refuse(format!(
                        "patched column {:?} is overwritten by COPY COLUMN",
                        patch.name
                    )));
                }
                crate::repl::record::AlterOp::CopyColumn { src_id, .. }
                    if *src_id == basis_def.id =>
                {
                    return Err(refuse(format!(
                        "patched column {:?} is copied from by COPY COLUMN (the build \
                         reads raw base values, not the patched image)",
                        patch.name
                    )));
                }
                crate::repl::record::AlterOp::RetypeColumn {
                    using_sql: Some(text),
                    ..
                } if using_sql_references_column(planner, basis_schema, text, basis_def) => {
                    return Err(refuse(format!(
                        "patched column {:?} is referenced by a retype USING expression \
                         (the build reads raw base values, not the patched image)",
                        patch.name
                    )));
                }
                _ => {}
            }
        }
        match final_schema.iter().find(|d| d.id == basis_def.id) {
            None => {
                return Err(refuse(format!(
                    "patched column {:?} does not survive the ALTER",
                    patch.name
                )));
            }
            Some(final_def)
                if final_def.name != basis_def.name
                    || final_def.ty != basis_def.ty
                    || final_def.typmod != basis_def.typmod =>
            {
                return Err(refuse(format!(
                    "patched column {:?} changes shape in the ALTER",
                    patch.name
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

/// Carry a committed UPDATE overlay into the generation an ALTER
/// just published (twin of [`carry_forward_alter_tombstones`]): the
/// patch file, positions and `snapshot_end` are unchanged (ALTER
/// preserves row order/count for surviving columns); only the
/// generation binding and layout descriptor are rebound.
fn carry_forward_alter_updated(part_root: &Path, txid: u64) -> Result<()> {
    let live_dir = resolve_storage_dir(part_root);
    let Some(marker) = fs::read_to_string(live_dir.join(".alter-complete")).ok() else {
        return Ok(());
    };
    if !marker.lines().any(|l| {
        l.strip_prefix("txid=")
            .is_some_and(|v| v.trim().parse::<u64>().ok() == Some(txid))
    }) || !marker.lines().any(|l| l.trim() == "carry_updated=1")
    {
        return Ok(());
    }
    let Some(mut ptr) = crate::partition::UpdatedPointer::read_from(part_root)? else {
        return Ok(());
    };
    ptr.gen_name = crate::partition::live_generation_name(part_root);
    ptr.layout = crate::partition::current_layout_desc(part_root)?;
    ptr.write_atomic(part_root)
}

/// Engine-path ALTER publish: commit_lock + publish gate,
/// writers flushed+dropped, per-partition publish in ascending
/// date order, `.cluster` rewrite, catalog handle swap.
/// NOTE (the delete design notes §4.6 hook): the `.layout` descriptor epoch
/// bump belongs at the `flip_current` call inside
/// [`publish_partition`] — the single generation-flip path.
fn publish_and_swap(
    engine: &crate::Engine,
    ctx: &AlterCtx,
    spec: &AlterSpec,
    old_handle: &Arc<TableHandle>,
) -> Result<()> {
    // Layout guard before commit guard: MOVE waits until the ALTER
    // rebuilds every tier's partition artefacts (N1).
    let _layouts = engine.layout_guards_for_table(&spec.table);
    let _commit = old_handle.commit_guard();
    let _gate = old_handle.publish_write_guard();
    alter_publish_pause_after_gate(old_handle.name());
    let table_id = if old_handle.table_id() != 0 {
        old_handle.table_id()
    } else {
        stable_table_id(old_handle.name())
    };
    let root = match engine.backend() {
        Backend::Disk { db } => db.root().to_path_buf(),
        Backend::Mem { .. } => {
            return Err(Error::Unsupported(
                "disk ALTER publish on a mem engine".to_string(),
            ))
        }
    };
    let partitions = scan_partitions(&root, &spec.table);
    // DELETE md §22.2: committed tombstones are carried into each
    // rewritten generation inside `publish_partition` (rebound
    // pointer + layout, under this commit_guard + publish gate).
    // Rollback restores the pre-ALTER pointer bytes, so a failed
    // publish never strands a rewritten pointer. A DELETE racing
    // the ALTER still aborts via its own gen/layout recheck.
    for (date, _) in &partitions {
        old_handle.flush_disk_date(*date)?;
    }
    // Writers hold old-generation paths; drop them before any
    // rename/flip (Windows would block the renames, and a stale
    // writer could otherwise append into a superseded gen).
    old_handle.drop_disk_writers();
    // Build the replacement handle BEFORE converting any partition
    // (pure construction; partition dirs are scanned read-only), so
    // the post-publish tail below (seed + swap) cannot fail and
    // strand converted partitions behind the old catalog handle.
    // The PRIMARY KEY survives ALTER by stable column id (key
    // columns cannot be dropped/renamed/retyped — plan-time guards);
    // remap ids to names in the final schema.
    let pk_names = crate::sql::keyed::primary_key_names(
        &spec.final_schema,
        &crate::sql::keyed::primary_key_ids(old_handle.schema(), old_handle.primary_key())
            .unwrap_or_default(),
    );
    let new_handle = engine.make_table_handle_cluster_versioned_unpersisted_pk_index(
        spec.table.clone(),
        spec.final_schema.clone(),
        spec.final_cluster_by.clone(),
        pk_names,
        table_id,
        spec.final_version(),
        Some(old_handle.pk_index().clone()),
    )?;
    // Capture rollback state before converting anything (fix 1):
    // a failure on partition k of n must undo partitions < k while
    // this function still holds commit_lock + publish gate.
    let snaps: Vec<PartitionRollback> = partitions
        .iter()
        .map(|(_, part_root)| capture_partition_rollback(part_root))
        .collect();
    let cluster_path = root.join(format!("{}.cluster", spec.table));
    let cluster_before = fs::read(&cluster_path).ok();
    let run_publish = || -> Result<()> {
        for (date, part_root) in &partitions {
            publish_partition(ctx, spec, table_id, part_root, *date, Some(old_handle))?;
        }
        write_cluster_config(&root, &spec.table, spec.final_cluster_by.as_deref())
    };
    let publish_started = std::time::Instant::now();
    let mut result = run_publish();
    if alter_timing_enabled() {
        eprintln!(
            "[esuyo-alter-timing] publish table={} txid={} elapsed={:?} ok={}",
            spec.table,
            spec.txid,
            publish_started.elapsed(),
            result.is_ok()
        );
    }
    if result.is_err() {
        match rollback_all(&snaps, &cluster_path, cluster_before.as_deref()) {
            Ok(()) => {
                // Clean failure: every partition is back on its
                // pre-ALTER generation/schema and the catalog still
                // holds the old handle; INSERTs keep flowing.
                return result;
            }
            Err(rb_err) => {
                eprintln!(
                    "[esuyo] ALTER publish rollback failed for {:?} ({rb_err:?}); \
                     attempting roll-forward",
                    spec.table
                );
                result = run_publish();
                if result.is_err() {
                    eprintln!(
                        "[esuyo] ALTER publish roll-forward also failed for {:?}; \
                         the table may be partially converted — restart required",
                        spec.table
                    );
                    return result;
                }
            }
        }
    }
    // Publish committed on every partition: flush the staged
    // symbols into the live dictionary (replicated builds) BEFORE
    // the handle swap makes the new columns readable. Each symbol
    // must land on the provisional id its tmp files were baked
    // with; a mismatch is a loud divergence error, never a remap.
    ctx.interner.flush_staged()?;
    // Visible watermarks carry over verbatim (row counts never
    // change under ALTER); seeding from the old handle — not the
    // constructor's physical scan — keeps any unpublished tail
    // invisible exactly as before.
    new_handle.seed_visible_map(old_handle.visible_map_snapshot());
    // Tombstone states carry over verbatim too (row positions and
    // bits are unchanged by the conversion; `deleted_state_for`
    // revalidates gen/layout on use). Without this the replacement
    // handle's `live_row_count_fast` counts deleted rows as live
    // until its first snapshot (#249 follow-up).
    new_handle.seed_deleted_map(old_handle.deleted_map_snapshot());
    // Constraint state is keyed by stable column ids and survives
    // the handle swap (ALTER that changes it republishes afterwards).
    new_handle.set_enforcement_state(old_handle.enforcement());
    // `_gate` above holds old_handle's publish write guard; retire the
    // superseded handle through the pre-gated variant so `mark_retired`
    // does not re-acquire the same non-reentrant gate and self-deadlock.
    engine.swap_table_handle_pregated(&spec.table, new_handle, old_handle);
    // The publish is complete and visible: drop the superseded
    // pre-ALTER generations deterministically (the seal/vacuum
    // post-publish GC pattern), so every node that applied this
    // ALTER — restarted or not — holds the same generation set
    // (and the same `.layout` sidecars). Best-effort like seal:
    // a generation a live reader still mmaps is left for the
    // next recovery cleanup. Captured-at-publish generations
    // only: nothing created during publish is touched.
    for snap in &snaps {
        // Superseded-generation deletion under the writer guard
        // (#264): the new handle is already installed, so an append
        // through it must not be mid-open into a superseded tree
        // while it is unlinked.
        let _writer_entry = crate::partition::writer_guard_entry(&snap.part_root);
        let _writer_guard = _writer_entry.mutex.lock();
        let live = resolve_storage_dir(&snap.part_root);
        for gen in &snap.gens {
            if *gen != live {
                let _ = fs::remove_dir_all(gen);
            }
        }
        sync_dir_best_effort(&snap.part_root);
    }
    Ok(())
}

/// Whether every on-disk partition of `table` is at schema
/// `version` (vacuously true when the table has no partition
/// dirs). Used by the repl layer after a failed ALTER apply to
/// prove the publish rollback was clean before truncating the
/// leader WAL record (see `rollback_failed_leader_record`).
pub(crate) fn alter_partitions_at_version(root: &Path, table: &str, version: u64) -> bool {
    for (_, part_root) in scan_partitions(root, table) {
        match read_schema_file_full(&part_root.join(".schema")) {
            Ok(parsed) => {
                if parsed.version != version {
                    return false;
                }
            }
            Err(_) => return false,
        }
    }
    true
}

/// Whether a failed table rename left no trace under `new`:
/// no date dir holds a `new` partition (the rollback in
/// [`rename_table_fs`] restored every dir it renamed).
pub(crate) fn rename_fully_undone(root: &Path, new: &str) -> bool {
    scan_partitions(root, new).is_empty()
}

/// Filesystem-only ALTER publish (journal recovery): per-partition
/// publish + `.cluster`, no catalog (discovery reads the result).
/// A partway failure rolls back to the pre-ALTER state (the
/// journal stays, so the next open retries the roll-forward from
/// a clean base instead of a mixed one).
fn publish_fs(root: &Path, ctx: &AlterCtx, spec: &AlterSpec) -> Result<()> {
    let table_id = stable_table_id(&spec.table);
    let partitions = scan_partitions(root, &spec.table);
    let snaps: Vec<PartitionRollback> = partitions
        .iter()
        .map(|(_, part_root)| capture_partition_rollback(part_root))
        .collect();
    let cluster_path = root.join(format!("{}.cluster", spec.table));
    let cluster_before = fs::read(&cluster_path).ok();
    let result = (|| {
        for (date, part_root) in &partitions {
            // Carry-forward (design §22.2) happens inside
            // `publish_partition`, gated on this ALTER's live-gen
            // `.alter-complete` marker. That marker is durable
            // before the flip, so a crash at any fault point —
            // including after the flip but before the pointer
            // rebind — replays idempotently and never resurrects
            // rows a seal had already vacuumed.
            publish_partition(ctx, spec, table_id, part_root, *date, None)?;
        }
        write_cluster_config(root, &spec.table, spec.final_cluster_by.as_deref())
    })();
    if result.is_err() {
        if let Err(rb_err) = rollback_all(&snaps, &cluster_path, cluster_before.as_deref()) {
            eprintln!(
                "[esuyo] ALTER recovery rollback failed for {:?} ({rb_err:?}); \
                 the ALTER journal is retained and will be retried",
                spec.table
            );
        }
        return result;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Leader pre-build / validation (before logging/proposing, §5.4)
// ---------------------------------------------------------------------------

/// Validate `SET SORTED` by scanning ( leader-side, §4.4: fails
/// 22023 when actually unsorted — never log a poison record) and
/// run the unlocked disk build (or a mem dry-transform) so
/// USING/conversion errors abort BEFORE the marker. The built
/// tmp generations are reused by apply (same txid).
pub(crate) fn leader_prebuild_alter(
    engine: &crate::Engine,
    txid: u64,
    table: &str,
    expected_version: u64,
    final_schema: &[ColumnDef],
    final_cluster_by: Option<&str>,
    ops: &[AlterOp],
) -> Result<()> {
    let handle = engine.lookup_table(table)?;
    if handle.schema_version() != expected_version {
        return Err(Error::SchemaChanged(format!(
            "table {table:?} is at schema version {} (expected {expected_version}); retry the statement",
            handle.schema_version()
        )));
    }
    // Exclude MOVE of any partition while build/validation scans it.
    let _layouts = engine.layout_guards_for_table(table);
    let spec = AlterSpec {
        txid,
        table: table.to_string(),
        expected_version,
        final_schema: final_schema.to_vec(),
        final_cluster_by: final_cluster_by.map(str::to_string),
        ops: ops.to_vec(),
        target_version: None,
    };
    // Heal any staged symbol the live generation still records but
    // the dictionary file lacks (kill after the previous ALTER
    // applied, before its symbols were flushed) BEFORE the ctx
    // below snapshots the provisional base — otherwise this
    // leader bakes ids against a short dictionary and the
    // mismatch surfaces only as silent divergence at publish.
    flush_live_generation_alter_symbols(engine, table)?;
    let ctx = AlterCtx::for_engine(engine);

    // SET SORTED scan validation.
    for id in set_sorted_ids(ops) {
        let Some(col) = handle.schema().iter().find(|c| c.id == id) else {
            continue;
        };
        validate_sorted(engine, &handle, col)?;
    }

    let actions = classify(handle.schema(), final_schema, ops);
    // Variable-tier numeric columns are file pairs: altering an
    // UNRELATED column must keep them (the build links both files).
    // A variable column that is itself a rewrite target is converted
    // through `variable_values_for_range` / the mem pair path (N7),
    // never by a width-0 division.
    if handle.is_in_memory() {
        // Dry transform: USING/conversion errors surface here.
        let mem = handle.mem_table_arc().expect("mem handle");
        let snapshot = mem.read().clone();
        let mem_symbols = engine
            .mem_symbols()
            .ok_or_else(|| Error::Unsupported("mem ALTER without a mem dictionary".into()))?;
        transform_mem_partitions(
            &ctx,
            handle.schema(),
            final_schema,
            ops,
            &snapshot,
            &mem_symbols,
        )?;
        return Ok(());
    }
    // UPDATE §4.6 pre-log refusal: a shape-changing ALTER over live
    // sparse patches must fail here, before any WAL record exists.
    if let Backend::Disk { db } = engine.backend() {
        for (_, part_root) in scan_partitions(db.root(), table) {
            validate_alter_against_updated(engine, &part_root, handle.schema(), final_schema, ops)?;
        }
    }
    let root = match engine.backend() {
        Backend::Disk { db } => db.root().to_path_buf(),
        Backend::Mem { .. } => unreachable!("mem handled above"),
    };
    let table_id = if handle.table_id() != 0 {
        handle.table_id()
    } else {
        stable_table_id(table)
    };
    let using_plans = build_using_plans(engine, handle.schema(), ops)?;
    let fill_plans = build_fill_plans(engine, handle.schema(), ops)?;
    let build_started = std::time::Instant::now();
    for (date, part_root) in scan_partitions(&root, table) {
        // Per-partition decision (#192/#200): a partition whose
        // live generation does not name a dropped column (and
        // whose actions are all Link) is metadata-only — build
        // nothing for it; `publish_partition` re-decides under the
        // commit lock, so a COMPRESS landing after this check
        // still forces the rebuild there (and the tmp-reuse
        // generation check in `build_partition` discards any
        // build a racing COMPRESS flip made stale).
        if is_metadata_only(&actions, handle.schema(), final_schema)
            && !partition_live_gen_names_dropped(&part_root, handle.schema(), final_schema)
        {
            continue;
        }
        build_partition(
            &ctx,
            &spec,
            table_id,
            handle.schema(),
            final_schema,
            &actions,
            &using_plans,
            &fill_plans,
            &part_root,
            date,
            Some(&handle),
        )?;
    }
    // Deterministic kill-point hook (test/fault-inject only): the
    // build is complete and durable, the ALTER is not yet proposed.
    alter_prebuild_pause_hook();
    if alter_timing_enabled() {
        eprintln!(
            "[esuyo-alter-timing] prebuild table={table} txid={txid} elapsed={:?}",
            build_started.elapsed()
        );
    }
    Ok(())
}

/// Opt-in phase timing for ALTER (build vs publish) — set
/// `ESUYO_ALTER_TIMING` to report per-ALTER phase durations.
fn alter_timing_enabled() -> bool {
    std::env::var_os("ESUYO_ALTER_TIMING").is_some()
}

/// Streaming sortedness scan of one column (raw `i64` order,
/// matching `attributes::check_sorted` semantics chunk-wise).
fn validate_sorted(engine: &crate::Engine, handle: &TableHandle, col: &ColumnDef) -> Result<()> {
    let unsorted = |date: Date| {
        Error::InvalidName(format!(
            "SET SORTED column {:?} is not sorted in partition {date} (22023)",
            col.name
        ))
    };
    if let Some(mem) = handle.mem_table_arc() {
        let idx = handle
            .schema()
            .iter()
            .position(|c| c.id == col.id)
            .expect("column in schema");
        let parts = mem.read();
        for (date, cols) in parts.iter() {
            if let Some(MemColumn::Timestamp(v)) = cols.get(idx) {
                if !attributes::check_sorted(v) {
                    return Err(unsorted(*date));
                }
            }
        }
        return Ok(());
    }
    let _ = engine;
    let root = match engine.backend() {
        Backend::Disk { db } => db.root(),
        Backend::Mem { .. } => return Ok(()),
    };
    for (date, part_root) in scan_partitions(root, handle.name()) {
        let storage = resolve_storage_dir(&part_root);
        if crate::compression::generation_is_compressed(&storage) {
            // Validate through decoded slices: file-length derivation
            // would see a missing raw file and silently skip the gate.
            let part = crate::partition::Partition::new(
                part_root.clone(),
                date,
                handle.name().to_string(),
                handle.schema().to_vec(),
            );
            let vals = match part.column(&col.name)? {
                crate::types::ColumnSlice::Timestamp(v) => v,
                crate::types::ColumnSlice::Long(v) => v,
                _ => continue,
            };
            let mut prev: Option<i64> = None;
            for &v in vals {
                if let Some(p) = prev {
                    if v < p {
                        return Err(unsorted(date));
                    }
                }
                prev = Some(v);
            }
            continue;
        }
        let path = storage.join(&col.name);
        if !path.exists() || col.is_var_blob_storage() {
            continue;
        }
        let width = col.require_fixed_width()? as u64;
        let total = (fs::metadata(&path)?.len() / width) as usize;
        let mut prev: Option<i64> = None;
        let mut pos = 0usize;
        while pos < total {
            let n = CHUNK_ROWS.min(total - pos);
            let tc = read_typed_range(&path, col, pos, n)?;
            let vals: &[i64] = match &tc {
                TypedChunk::Timestamp(v) | TypedChunk::Long(v) => v,
                TypedChunk::Bool(_)
                | TypedChunk::Short(_)
                | TypedChunk::Int(_)
                | TypedChunk::Real(_)
                | TypedChunk::Float(_)
                | TypedChunk::Symbol(_)
                | TypedChunk::Numeric8 { .. }
                | TypedChunk::Numeric16 { .. }
                | TypedChunk::NumericVar { .. }
                | TypedChunk::TextVar { .. }
                | TypedChunk::Uuid(_) => {
                    return Err(Error::Unsupported(format!(
                        "SET SORTED validation is only supported on the designated timestamp column, not {:?}",
                        col.name
                    )))
                }
            };
            for &v in vals {
                if let Some(p) = prev {
                    if v < p {
                        return Err(unsorted(date));
                    }
                }
                prev = Some(v);
            }
            pos += n;
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// In-memory transform (§4.6)
// ---------------------------------------------------------------------------

fn mem_fill(
    def: &ColumnDef,
    default: &Option<ColumnDefault>,
    interner: &Interner,
    n: usize,
) -> Result<MemColumn> {
    // A variable numeric column is an owned `(offsets, blob)` pair:
    // an ADD with no default is an all-NULL pair, exactly like the
    // disk path's `write_empty_var_pair`. A numeric default is
    // materialised once (typmod rounded/checked) and repeated (task
    // N7); a disk ADD with a default uses the matching pair path.
    if def.is_variable_numeric() {
        let value = match default {
            None => None,
            Some(ColumnDefault::Numeric(d)) => Some(decimal_for_var_target(def, d.clone())?),
            Some(other) => {
                return Err(type_err(format!(
                    "default for column {:?} has type {}, expected NUMERIC",
                    def.name,
                    other.ty().as_str()
                )))
            }
        };
        return Ok(MemColumn::NumericVar {
            values: vec![value; n],
            pair: std::sync::OnceLock::new(),
        });
    }
    // Fixed-tier numeric fills materialise at the column scale;
    // the variable tier was handled above. Text-var columns on
    // in-memory tables fill through the interned mem representation
    // (issue #226), so they need no fixed width either.
    if !def.is_text_var_column() {
        require_materialisable_width(def)?;
    }
    Ok(match default {
        None => MemColumn::filled(def, n, None),
        Some(d) => {
            if d.ty() != def.ty {
                return Err(type_err(format!(
                    "default for column {:?} has type {}, expected {}",
                    def.name,
                    d.ty().as_str(),
                    def.ty.as_str()
                )));
            }
            match d {
                ColumnDefault::Bool(b) => MemColumn::Bool(vec![u8::from(*b); n]),
                ColumnDefault::Short(v) => {
                    if *v == SHORT_NULL {
                        return Err(Error::Overflow("smallint out of range".to_string()));
                    }
                    MemColumn::Short(vec![*v; n])
                }
                ColumnDefault::Int(v) => {
                    if *v == INT_NULL {
                        return Err(Error::Overflow("integer out of range".to_string()));
                    }
                    MemColumn::Int(vec![*v; n])
                }
                ColumnDefault::Long(v) => {
                    if *v == LONG_NULL {
                        return Err(Error::Overflow("bigint out of range".to_string()));
                    }
                    MemColumn::Long(vec![*v; n])
                }
                ColumnDefault::Real(v) => MemColumn::Real(vec![*v; n]),
                ColumnDefault::Float(v) => MemColumn::Float(vec![*v; n]),
                ColumnDefault::Symbol(s) => MemColumn::Symbol(vec![interner.intern(s)?; n]),
                ColumnDefault::Timestamp(v) => MemColumn::Timestamp(vec![*v; n]),
                ColumnDefault::Uuid(v) => {
                    if v.is_null() {
                        return Err(Error::Overflow(
                            "uuid all-zero value is reserved for NULL".to_string(),
                        ));
                    }
                    MemColumn::Uuid(vec![*v; n])
                }
                ColumnDefault::Numeric(d) => {
                    let scale = i32::from(def.scale());
                    match d.to_fixed_coeff(def.typmod)? {
                        FixedCoeff::F8(c) => MemColumn::Numeric8 {
                            coeff: vec![c; n],
                            scale,
                        },
                        FixedCoeff::F16(c) => MemColumn::Numeric16 {
                            coeff: vec![c; n],
                            scale,
                        },
                    }
                }
                ColumnDefault::NextVal(_) => {
                    return Err(Error::Unsupported(
                        "ADD COLUMN with a serial default is not supported".to_string(),
                    ));
                }
            }
        }
    })
}

/// Transform every partition of a mem table per the op list.
/// USING expressions evaluate over chunk views of the old mem
/// columns; implicit conversions go through the scalar matrix.
fn transform_mem_partitions(
    ctx: &AlterCtx,
    old_schema: &[ColumnDef],
    final_schema: &[ColumnDef],
    ops: &[AlterOp],
    partitions: &BTreeMap<Date, Vec<MemColumn>>,
    mem_symbols: &MemSymbols,
) -> Result<BTreeMap<Date, Vec<MemColumn>>> {
    // Variable-tier numeric columns are owned `MemColumn::NumericVar`
    // values and need no fixed width: `mem_fill` / `mem_column_from_scalars`
    // / `push_typed` all handle them as sources and targets (task N7).
    let actions = classify(old_schema, final_schema, ops);
    let using_plans = build_using_plans(ctx.planner, old_schema, ops)?;
    let fill_plans = build_fill_plans(ctx.planner, old_schema, ops)?;
    let mut out: BTreeMap<Date, Vec<MemColumn>> = BTreeMap::new();
    for (date, cols) in partitions {
        let n = cols.first().map(MemColumn::len).unwrap_or(0);
        let mut new_cols: Vec<MemColumn> = Vec::with_capacity(final_schema.len());
        for (fdef, action) in final_schema.iter().zip(actions.iter()) {
            let col = match action {
                ColAction::Link { old_idx } => cols[*old_idx].clone(),
                ColAction::Fill { default } => mem_fill(fdef, default, &ctx.interner, n)?,
                ColAction::FillEval => {
                    let expr = fill_plans.get(&fdef.id).ok_or_else(|| {
                        Error::TypeError(format!(
                            "missing fill expression for column {:?}",
                            fdef.name
                        ))
                    })?;
                    let now_ns = crate::sql::exec::wall_now_ns();
                    let mut accumulated = empty_column_for_def(fdef);
                    // statement-constant fill — evaluate
                    // once and push the same value per row (see
                    // `append_converted_range`).
                    if fill_expr_statement_constant(expr) {
                        let chunk = ChunkView {
                            base_row: 0,
                            deleted: None,
                            slices: Vec::new(),
                            len: 1,
                            dict: &ctx.dict,
                            now_ns,
                        };
                        let vec = eval_expr(expr, &chunk)?;
                        let v = vec.get_value(0, &ctx.dict);
                        let raw = RawScalar::from_value_typed(&v, expr.ty());
                        for _ in 0..n {
                            push_typed(&mut accumulated, fdef, &raw)?;
                        }
                    } else {
                        let src_ty = expr.ty();
                        let mut pos = 0usize;
                        while pos < n {
                            let len = CHUNK_ROWS.min(n - pos);
                            let range = pos..pos + len;
                            let slices: Vec<Option<ChunkCol<'_>>> = cols
                                .iter()
                                .map(|c| {
                                    Some(ChunkCol::Storage(crate::sql::expr::sub_slice(
                                        c.as_slice(),
                                        range.clone(),
                                    )))
                                })
                                .collect();
                            let chunk = ChunkView {
                                base_row: 0,
                                deleted: None,
                                slices,
                                len,
                                dict: &ctx.dict,
                                now_ns,
                            };
                            let vec = eval_expr(expr, &chunk)?;
                            for i in 0..len {
                                let v = vec.get_value(i, &ctx.dict);
                                let raw = RawScalar::from_value_typed(&v, src_ty);
                                push_typed(&mut accumulated, fdef, &raw)?;
                            }
                            pos += len;
                        }
                    }
                    crate::sql::catalog::data_to_mem_columns(
                        std::slice::from_ref(fdef),
                        vec![accumulated],
                        mem_symbols,
                    )?
                    .into_iter()
                    .next()
                    .expect("one column in, one out")
                }
                ColAction::Copy { src_old_idx } => {
                    let src_def = &old_schema[*src_old_idx];
                    if src_def.ty != fdef.ty || src_def.typmod != fdef.typmod {
                        return Err(type_err(format!(
                            "implicit conversion from {} to {} requires USING",
                            src_def.ty.as_str(),
                            fdef.ty.as_str()
                        )));
                    }
                    cols[*src_old_idx].clone()
                }
                ColAction::Convert { old_idx, using_sql } => {
                    // A variable rewrite target is materialised by
                    // `push_typed` into `ColumnData::NumericVar` (USING)
                    // or `mem_column_from_scalars` (implicit); both apply
                    // the §8.4 cast matrix and typmod (task N7).
                    if let Some(expr) = using_sql.as_ref().and_then(|_| using_plans.get(&fdef.id)) {
                        let mut accumulated = empty_column_for_def(fdef);
                        let src_ty = expr.ty();
                        let mut pos = 0usize;
                        while pos < n {
                            let len = CHUNK_ROWS.min(n - pos);
                            let range = pos..pos + len;
                            let slices: Vec<Option<ChunkCol<'_>>> = cols
                                .iter()
                                .map(|c| {
                                    Some(ChunkCol::Storage(crate::sql::expr::sub_slice(
                                        c.as_slice(),
                                        range.clone(),
                                    )))
                                })
                                .collect();
                            let chunk = ChunkView {
                                // Rewrites see every physical row: positions must not move, and
                                // tombstones are carried by the DELETE pointer, not applied here.
                                base_row: 0,
                                deleted: None,
                                slices,
                                len,
                                dict: &ctx.dict,
                                now_ns: 0,
                            };
                            let vec = eval_expr(expr, &chunk)?;
                            for i in 0..len {
                                let v = vec.get_value(i, &ctx.dict);
                                let raw = RawScalar::from_value_typed(&v, src_ty);
                                push_typed(&mut accumulated, fdef, &raw)?;
                            }
                            pos += len;
                        }
                        crate::sql::catalog::data_to_mem_columns(
                            std::slice::from_ref(fdef),
                            vec![accumulated],
                            mem_symbols,
                        )?
                        .into_iter()
                        .next()
                        .expect("one column in, one out")
                    } else {
                        let scalars: Vec<Scalar> =
                            (0..n).map(|i| scalar_at_mem(&cols[*old_idx], i)).collect();
                        mem_column_from_scalars(fdef, &scalars)?
                    }
                }
            };
            new_cols.push(col);
        }
        out.insert(*date, new_cols);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Apply entry points (kind 14/15/16 — called from repl/apply.rs
// under repl_write_lock + snapshot gate)
// ---------------------------------------------------------------------------

/// Apply one `ALTER_TABLE` record (§5.2 version rules):
/// `cur == expected+1` with matching schema/cluster → no-op,
/// mismatch → `CorruptLog`; `cur > expected+1` → superseded
/// ancestor no-op (multi-ALTER replay reaches intermediate
/// records whose effect a later ALTER already subsumed);
/// `cur < expected` → `CorruptLog`; `cur == expected` → publish.
pub(crate) fn apply_alter_table_record(
    engine: &crate::Engine,
    _txid: u64,
    table: &str,
    expected_version: u64,
    final_schema: &[ColumnDef],
    final_cluster_by: Option<&str>,
    ops: &[AlterOp],
    record_seq: u64,
) -> Result<()> {
    // WAL/standalone-journal records always carry assigned ids, but a
    // hand-built or legacy-v1-derived record may still have id 0.
    // Normalise a private copy so the idempotence comparison below and
    // the newly built handle agree with the catalog (ids are positional
    // for unassigned columns, matching `make_table_handle_*`).
    let mut final_schema_owned = final_schema.to_vec();
    crate::types::normalize_column_ids(&mut final_schema_owned);
    let final_schema = final_schema_owned.as_slice();
    let handle = match engine.lookup_table(table) {
        Ok(handle) => handle,
        Err(_) => {
            // The table can be missing for two reasons: (a) a genuine
            // gap — this node never saw the CREATE and has no snapshot,
            // in which case failing loudly is the only honest answer;
            // (b) idempotent replay of a suffix that starts after this
            // ALTER but before the later DROP that removed the table.
            // The WAL tells the two apart (see table_lifecycle_known).
            if crate::repl::apply::table_lifecycle_known(engine, table, 0, record_seq) {
                return Ok(());
            }
            return Err(Error::LogGap(format!(
                "ALTER_TABLE for unknown table {table:?}: no CREATE in this node's log"
            )));
        }
    };
    // Exclude MOVE across the apply/replay (tier-aware partition scans
    // and schema rewrites must not race a location switch). Acquired
    // before any commit guard inside publish_and_swap.
    let _layouts = engine.layout_guards_for_table(table);
    let cur = handle.schema_version();
    let new_version = expected_version + 1;
    // Index definitions follow the alter (DROP/RENAME/RETYPE
    // COLUMN): reconciled by column id before any handle swap
    // publishes, and re-run idempotently on complete replay, so
    // catalog, persisted `.indexes/` files, and the registry agree
    // on every node and a reopen never meets a stale definition.
    let retyped_ids: Vec<u32> = ops
        .iter()
        .filter_map(|op| match op {
            AlterOp::RetypeColumn { id, .. } => Some(*id),
            _ => None,
        })
        .collect();
    if cur == new_version {
        if handle.schema() == final_schema && handle.cluster_by() == final_cluster_by {
            let mut old_schema = handle.schema().to_vec();
            engine.adjust_indexes_for_alter(table, &mut old_schema, final_schema, &retyped_ids);
            // Idempotent-complete replay, finished PER PARTITION via
            // `publish_partition` (the same roll-forward the journal
            // recovery path uses). The catalog being at the final
            // version does NOT prove every partition is: a kill
            // between partition publishes (or a staged-flush failure
            // after the flips) leaves lagging partitions at the
            // expected version — or flipped but schema-pending —
            // while the catalog handle already carries the final
            // schema. Those partitions must be published here;
            // merely sweeping superseded generations strands them,
            // and the NEXT alter then fail-stops permanently on the
            // version mismatch. `publish_partition` is idempotent
            // per partition (already-final partitions redo only
            // attrs/tombstones/marker flush, flipped-pending ones
            // redo schema/attrs, expected-version ones build+flip),
            // so replaying it for every partition converges the
            // dictionary, `.schema`, `.layout` set and tombstones.
            if !handle.is_in_memory() {
                if let Backend::Disk { db } = engine.backend() {
                    // Heal every live generation's staged marker
                    // (fresh interner per marker) before any ctx
                    // snapshots a provisional base, and before the
                    // sweep below can delete a superseded generation.
                    flush_live_generation_alter_symbols(engine, table)?;
                    for (date, _) in scan_partitions(db.root(), table) {
                        handle.flush_disk_date(date)?;
                    }
                    handle.drop_disk_writers();
                    let spec = AlterSpec {
                        txid: _txid,
                        table: table.to_string(),
                        expected_version,
                        final_schema: final_schema.to_vec(),
                        final_cluster_by: final_cluster_by.map(str::to_string),
                        ops: ops.to_vec(),
                        target_version: None,
                    };
                    let ctx = AlterCtx::for_engine(engine);
                    let partitions = scan_partitions(db.root(), table);
                    for (date, part_root) in &partitions {
                        publish_partition(&ctx, &spec, handle.table_id(), part_root, *date, None)?;
                    }
                    // Durable before the sweep deletes the markers'
                    // generations, exactly as in `publish_and_swap`.
                    // A failure here (e.g. the staged `sym` fsync)
                    // propagates: the next replay re-runs this branch
                    // and completes the same publishes, so a node
                    // whose flush failed transiently converges on
                    // restart instead of wedging behind the others.
                    ctx.interner.flush_staged()?;
                    for (_, part_root) in &partitions {
                        let live = resolve_storage_dir(part_root);
                        if let Ok(rd) = fs::read_dir(part_root) {
                            for entry in rd.flatten() {
                                let path = entry.path();
                                let is_gen = path
                                    .file_name()
                                    .and_then(|n| n.to_str())
                                    .is_some_and(crate::partition::is_generation_name);
                                if is_gen && path != live {
                                    let _ = fs::remove_dir_all(&path);
                                }
                            }
                        }
                        sync_dir_best_effort(part_root);
                    }
                }
            }
            return Ok(()); // already applied (idempotent-complete)
        }
        return Err(Error::CorruptLog(format!(
            "ALTER_TABLE for {table:?} at version {new_version} does not match catalog schema"
        )));
    }
    if cur > new_version {
        return Ok(()); // superseded ancestor record
    }
    if cur < expected_version {
        return Err(Error::CorruptLog(format!(
            "ALTER_TABLE for {table:?} expected version {expected_version}, catalog is at {cur}"
        )));
    }
    // cur == expected_version: build + publish. Variable-tier
    // numeric columns are file pairs and are carried through the
    // generation build; a variable rewrite target still fails
    // cleanly in the build rather than dividing by a width of 0.
    let spec = AlterSpec {
        txid: _txid,
        table: table.to_string(),
        expected_version,
        final_schema: final_schema.to_vec(),
        final_cluster_by: final_cluster_by.map(str::to_string),
        ops: ops.to_vec(),
        target_version: None,
    };
    {
        let mut old_schema = handle.schema().to_vec();
        engine.adjust_indexes_for_alter(table, &mut old_schema, final_schema, &retyped_ids);
    }
    if handle.is_in_memory() {
        let ctx = AlterCtx::for_engine(engine);
        let mem = handle.mem_table_arc().expect("mem handle");
        let snapshot = mem.read().clone();
        let mem_symbols = engine
            .mem_symbols()
            .ok_or_else(|| Error::Unsupported("mem ALTER without a mem dictionary".into()))?;
        let new_partitions = transform_mem_partitions(
            &ctx,
            handle.schema(),
            final_schema,
            ops,
            &snapshot,
            &mem_symbols,
        )?;
        let new_mem = MemTable::from_partitions(final_schema, new_partitions);
        if ops
            .iter()
            .any(|op| matches!(op, AlterOp::ClearSortedCol { .. }))
        {
            new_mem.set_sorted_flags(false);
        }
        let pk_names = crate::sql::keyed::primary_key_names(
            final_schema,
            &crate::sql::keyed::primary_key_ids(handle.schema(), handle.primary_key())
                .unwrap_or_default(),
        );
        let new_handle = engine.make_table_handle_with_mem_pk_index(
            table.to_string(),
            final_schema.to_vec(),
            final_cluster_by.map(str::to_string),
            pk_names,
            handle.table_id(),
            new_version,
            Arc::new(new_mem),
            Some(handle.pk_index().clone()),
        )?;
        new_handle.set_enforcement_state(handle.enforcement());
        engine.swap_table_handle(table, new_handle);
        return Ok(());
    }
    // Same heal as the leader prebuild, on the apply path: a
    // restarted follower whose dictionary file lost the previous
    // ALTER's staged symbols (its record already applied, so it
    // is never replayed) re-flushes them from the live-generation
    // markers BEFORE this ALTER's ctx snapshots its provisional
    // base. Without this the base is short by the missing count
    // and the flush verification passes against the wrong base.
    flush_live_generation_alter_symbols(engine, table)?;
    // #397 Step 1c (ALTER hole — advice-424, plan "Open before Step
    // 1c"): certify the table's partitions BEFORE the schema rewrite
    // publishes. The checkpoint is scoped to dirty partitions; the
    // manifest writer captures lsn from the apply lock sample, which
    // at this point is still the pre-ALTER applied seq (the record's
    // seq lands in `applied_seq` only after this apply returns), and
    // it defers entirely during WAL replay (rule 6), so replaying
    // this very record certifies nothing. After a crash around the
    // publish, the surviving manifest's lsn covers every pre-ALTER
    // Append piece: boot piece-skip (§5.2 step 5) then skips those
    // pieces whole against the new schema instead of the
    // discard-or-refuse poison guard (seed 3019). WAL modes only —
    // the manifest programme covers WAL first (Step 0 decision);
    // no-WAL engines have no replication state and skip this.
    if let Some(state) = engine.replication() {
        if !state.replay_in_progress() {
            engine.checkpoint_applied()?;
        }
    }
    let ctx = AlterCtx::for_engine(engine);
    publish_and_swap(engine, &ctx, &spec, &handle)
}

/// Apply one `RENAME_TABLE` record (§4.8 existence-checked resume).
pub(crate) fn apply_rename_table_record(
    engine: &crate::Engine,
    _txid: u64,
    table_id: u64,
    old_name: &str,
    new_name: &str,
    record_seq: u64,
) -> Result<()> {
    let old_handle = engine.lookup_table(old_name).ok();
    let new_handle = engine.lookup_table(new_name).ok();
    // A missing/mismatched handle can be an idempotent replay of a
    // table the WAL proves this node created, or a genuine gap. The
    // same tie-breaker as the other schema records applies.
    let lifecycle_known = || {
        crate::repl::apply::table_lifecycle_known(engine, old_name, table_id, record_seq)
            || crate::repl::apply::table_lifecycle_known(engine, new_name, table_id, record_seq)
    };
    match (old_handle, new_handle) {
        (Some(oh), None) => {
            // A different id under old_name means this record's target
            // was renamed away and the name later reused; renaming that
            // handle would corrupt the newer table. Stale generations
            // are already skipped at the apply entry point via the
            // durable epoch map; this id check is a second guard.
            if table_id != 0 && oh.table_id() != 0 && oh.table_id() != table_id && lifecycle_known()
            {
                return Ok(());
            }
            if oh.is_in_memory() {
                fault_checkpoint(ALTER_FAULT_MID_RENAME)?;
            } else {
                let root = match engine.backend() {
                    Backend::Disk { db } => db.root().to_path_buf(),
                    Backend::Mem { .. } => unreachable!(),
                };
                // Layout guard before commit guard: MOVE must wait for
                // the tier-aware partition directory rename.
                let _layouts = engine.layout_guards_for_table(old_name);
                let _commit = oh.commit_guard();
                let _gate = oh.publish_write_guard();
                oh.drop_disk_writers();
                rename_table_fs(&root, old_name, new_name)?;
            }
            let new_handle = if let Some(mem) = oh.mem_table_arc() {
                engine.make_table_handle_with_mem_pk_index(
                    new_name.to_string(),
                    oh.schema().to_vec(),
                    oh.cluster_by().map(str::to_string),
                    oh.primary_key().to_vec(),
                    oh.table_id(),
                    oh.schema_version(),
                    mem,
                    Some(oh.pk_index().clone()),
                )?
            } else {
                engine.make_table_handle_cluster_versioned_unpersisted_pk_index(
                    new_name.to_string(),
                    oh.schema().to_vec(),
                    oh.cluster_by().map(str::to_string),
                    oh.primary_key().to_vec(),
                    oh.table_id(),
                    oh.schema_version(),
                    Some(oh.pk_index().clone()),
                )?
            };
            // A table rename does not rename its constraints in PostgreSQL:
            // `kr_pkey` stays `kr_pkey` after `ALTER TABLE kr RENAME TO x`.
            // The freshly built handle starts with an empty ConstraintStore,
            // so carry the old declared constraints over, retargeting only
            // the `table` field (the names, including generated ones like
            // `<old>_pkey`, are preserved verbatim).
            let mut carried: Vec<crate::sql::catalog_meta::TableConstraint> = oh
                .constraints()
                .into_iter()
                .map(|mut c| {
                    c.table = new_name.to_string();
                    c
                })
                .collect();
            // Keyed tables often have no stored constraint: the catalog view
            // generates `<table>_pkey` on the fly from `primary_key()`. Seed
            // it here using the OLD name so the generated name is preserved.
            if oh.is_keyed()
                && !carried.iter().any(|c| {
                    c.table == new_name
                        && c.kind == crate::sql::catalog_meta::ConstraintKind::PrimaryKey
                })
            {
                let mut pk = crate::sql::catalog_meta::TableConstraint::new(
                    oh.name(),
                    crate::sql::catalog_meta::ConstraintKind::PrimaryKey,
                    oh.primary_key().to_vec(),
                );
                pk.table = new_name.to_string();
                carried.push(pk);
            }
            if !carried.is_empty() {
                new_handle.set_constraints(carried);
            }
            new_handle.seed_visible_map(oh.visible_map_snapshot());
            new_handle.seed_deleted_map(oh.deleted_map_snapshot());
            // Constraint enforcement state is keyed by stable column ids
            // and must survive the handle swap just like the schema; the
            // sidecar file was renamed on disk above, so a restart would
            // restore it, but the live handle needs it immediately.
            new_handle.set_enforcement_state(oh.enforcement());
            // Subscription cursor horizon carries over the rename
            // (see `swap_table_handle`): without this a LIVE
            // resubscribe on the new name replays from seq 0.
            new_handle.advance_publish_seq(oh.publish_seq());
            if let Some(retired) = engine.remove_table(old_name) {
                retired.mark_retired();
            }
            engine.register_table(new_handle);
            Ok(())
        }
        (None, Some(nh)) => {
            // Already renamed (replay): verify identity when known and
            // resume the `.cluster` rename best-effort. A different id
            // here means new_name belongs to a later table and this
            // record's target was renamed then dropped — a replay
            // no-op, but a genuine gap must still fail loudly.
            if table_id != 0 && nh.table_id() != 0 && nh.table_id() != table_id {
                return if lifecycle_known() {
                    Ok(())
                } else {
                    Err(Error::LogGap(format!(
                        "RENAME_TABLE {old_name:?}->{new_name:?}: catalog id {} != record id \
                         {table_id} and no CREATE for this table in this node's log",
                        nh.table_id()
                    )))
                };
            }
            if !nh.is_in_memory() {
                if let Backend::Disk { db } = engine.backend() {
                    let _ = rename_cluster_file(db.root(), old_name, new_name);
                    let _ = rename_primary_key_file(db.root(), old_name, new_name);
                    let _ = crate::sql::constraints::rename_constraints_file(
                        db.root(),
                        old_name,
                        new_name,
                    );
                }
            }
            Ok(())
        }
        (Some(oh), Some(nh)) => {
            // Both names exist. This is always a replay: a live SQL
            // rename is preflighted to reject both-names. A stale
            // generation (name reused later) is skipped at the apply
            // entry point via the durable epoch map. If old_name now
            // holds a different table, it is a later generation —
            // keep both rather than deleting the newer handle.
            if table_id != 0 && oh.table_id() != 0 && oh.table_id() != table_id {
                return Ok(());
            }
            if table_id != 0 && nh.table_id() != 0 && nh.table_id() != table_id {
                return if lifecycle_known() {
                    Ok(())
                } else {
                    Err(Error::LogGap(format!(
                        "RENAME_TABLE {old_name:?}->{new_name:?}: both names exist with \
                         mismatched ids and no CREATE for this table in this node's log"
                    )))
                };
            }
            if !oh.is_in_memory() {
                let _layouts = engine.layout_guards_for_table(old_name);
                oh.drop_disk_writers();
                if let Backend::Disk { db } = engine.backend() {
                    let root = db.root().to_path_buf();
                    oh.remove_disk_partitions(&root)?;
                    let _ = fs::remove_file(root.join(format!("{old_name}.cluster")));
                    let _ = fs::remove_file(root.join(format!("{old_name}.primarykey")));
                    crate::sql::constraints::remove_constraints_file(&root, old_name);
                    sync_dir_best_effort(&root);
                }
            }
            if let Some(retired) = engine.remove_table(old_name) {
                retired.mark_retired();
            }
            Ok(())
        }
        (None, None) => {
            // Neither name exists. Two possibilities, with opposite
            // correct answers:
            //  * idempotent replay — the table was created, renamed and
            //    later dropped, and this committed record is being
            //    re-applied from an earlier log position. The post-rename
            //    state (no old name, no new name) already holds: no-op.
            //    Treating this as a fatal LogGap fail-stopped the Raft
            //    core of a healthy follower during the Raft soak (node3),
            //    leaving it in ServerState::Shutdown with its listeners
            //    alive and destroying quorum.
            //  * genuine gap — this node never saw the CREATE and has no
            //    snapshot. Silently ignoring it would keep the node
            //    alive but permanently divergent, which is worse than a
            //    loud failure.
            // The retained WAL is the tie-breaker; a forward SQL rename
            // of a missing table is rejected by preflight in exec.rs, so
            // this arm is only reached when applying a committed record.
            if crate::repl::apply::table_lifecycle_known(engine, old_name, table_id, record_seq)
                || crate::repl::apply::table_lifecycle_known(engine, new_name, table_id, record_seq)
            {
                Ok(())
            } else {
                Err(Error::LogGap(format!(
                    "RENAME_TABLE {old_name:?}->{new_name:?}: neither name exists \
                     and no CREATE for this table in this node's log"
                )))
            }
        }
    }
}

/// Rename `<root>/<old>.primarykey` → `<root>/<new>.primarykey`
/// (contents unchanged), syncing the root dir — the PRIMARY KEY
/// twin of [`rename_cluster_file`].
fn rename_primary_key_file(root: &Path, old: &str, new: &str) -> Result<()> {
    let old_path = root.join(format!("{old}.primarykey"));
    let new_path = root.join(format!("{new}.primarykey"));
    if old_path.exists() {
        if new_path.exists() {
            let _ = fs::remove_file(&old_path);
        } else {
            fs::rename(&old_path, &new_path)?;
        }
        crate::partition::sync_dir(root)?;
    }
    Ok(())
}

/// Rename `<root>/<old>.cluster` → `<root>/<new>.cluster`
/// (contents unchanged), syncing the root dir.
fn rename_cluster_file(root: &Path, old: &str, new: &str) -> Result<()> {
    let old_path = root.join(format!("{old}.cluster"));
    let new_path = root.join(format!("{new}.cluster"));
    if old_path.exists() {
        if new_path.exists() {
            // Both present: the new name's config wins; drop the old.
            let _ = fs::remove_file(&old_path);
        } else {
            fs::rename(&old_path, &new_path)?;
        }
        crate::partition::sync_dir(root)?;
    }
    Ok(())
}

fn rename_with_retry(src: &Path, dst: &Path) -> Result<()> {
    let mut last_err: Option<std::io::Error> = None;
    for _ in 0..100 {
        match fs::rename(src, dst) {
            Ok(()) => return Ok(()),
            Err(e) => {
                last_err = Some(e);
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
    }
    Err(Error::Io(last_err.expect("retry loop ran")))
}

/// Filesystem rename of every partition dir + the `.cluster`
/// file. Existence-checked per directory (roll-forward safe):
/// old-only → rename, new-only → already done, neither → skip,
/// both → corruption. A failure partway through undoes this
/// call's renames in reverse (the engine path still holds the
/// commit lock, so the old catalog handle stays consistent;
/// journal recovery simply retries from the clean base).
pub(crate) fn rename_table_fs(root: &Path, old: &str, new: &str) -> Result<()> {
    // Tier-aware (N1): rename the partition dir in whichever tier holds
    // each date, not only the hot root.
    let dirs: Vec<PathBuf> = crate::tiering::live_date_dirs_on_disk(root)
        .into_values()
        .collect();
    let cluster_old = root.join(format!("{old}.cluster"));
    let cluster_new = root.join(format!("{new}.cluster"));
    let cluster_old_before = fs::read(&cluster_old).ok();
    let cluster_new_before = fs::read(&cluster_new).ok();
    let pk_old = root.join(format!("{old}.primarykey"));
    let pk_new = root.join(format!("{new}.primarykey"));
    let pk_old_before = fs::read(&pk_old).ok();
    let pk_new_before = fs::read(&pk_new).ok();
    let cons_old = crate::sql::constraints::constraints_path(root, old);
    let cons_new = crate::sql::constraints::constraints_path(root, new);
    let cons_old_before = fs::read(&cons_old).ok();
    let cons_new_before = fs::read(&cons_new).ok();
    let mut renamed_pairs: Vec<(PathBuf, PathBuf)> = Vec::new();
    let mut run = || -> Result<()> {
        let mut renamed_any = false;
        for dir in &dirs {
            let old_p = dir.join(old);
            let new_p = dir.join(new);
            match (old_p.is_dir(), new_p.is_dir()) {
                (true, false) => {
                    rename_with_retry(&old_p, &new_p)?;
                    sync_dir_best_effort(dir);
                    renamed_any = true;
                    renamed_pairs.push((old_p, new_p));
                    fault_checkpoint(ALTER_FAULT_MID_RENAME)?;
                }
                (false, true) | (false, false) => {}
                (true, true) => {
                    return Err(Error::SchemaMismatch(format!(
                        "RENAME_TABLE: both {old:?} and {new:?} exist at {}",
                        dir.display()
                    )));
                }
            }
        }
        rename_cluster_file(root, old, new)?;
        rename_primary_key_file(root, old, new)?;
        crate::sql::constraints::rename_constraints_file(root, old, new)?;
        if !renamed_any {
            fault_checkpoint(ALTER_FAULT_MID_RENAME)?;
        }
        Ok(())
    };
    match run() {
        Ok(()) => Ok(()),
        Err(e) => {
            for (old_p, new_p) in renamed_pairs.iter().rev() {
                if new_p.is_dir() && !old_p.is_dir() {
                    if let Err(rb_err) = rename_with_retry(new_p, old_p) {
                        eprintln!(
                            "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                            old_p.display()
                        );
                    }
                }
            }
            if let Err(rb_err) = restore_file_bytes(&cluster_old, cluster_old_before.as_deref()) {
                eprintln!(
                    "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                    cluster_old.display()
                );
            }
            if let Err(rb_err) = restore_file_bytes(&cluster_new, cluster_new_before.as_deref()) {
                eprintln!(
                    "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                    cluster_new.display()
                );
            }
            if let Err(rb_err) = restore_file_bytes(&pk_old, pk_old_before.as_deref()) {
                eprintln!(
                    "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                    pk_old.display()
                );
            }
            if let Err(rb_err) = restore_file_bytes(&pk_new, pk_new_before.as_deref()) {
                eprintln!(
                    "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                    pk_new.display()
                );
            }
            if let Err(rb_err) = restore_file_bytes(&cons_old, cons_old_before.as_deref()) {
                eprintln!(
                    "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                    cons_old.display()
                );
            }
            if let Err(rb_err) = restore_file_bytes(&cons_new, cons_new_before.as_deref()) {
                eprintln!(
                    "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                    cons_new.display()
                );
            }
            Err(e)
        }
    }
}

/// Leader preflight (before any marker): no date dir may contain
/// both the old and new partition dirs.
pub(crate) fn rename_preflight_fs(root: &Path, old: &str, new: &str) -> Result<()> {
    for dir in crate::tiering::live_date_dirs_on_disk(root).into_values() {
        if dir.join(old).is_dir() && dir.join(new).is_dir() {
            return Err(Error::SchemaMismatch(format!(
                "RENAME_TABLE: both {old:?} and {new:?} exist at {}",
                dir.display()
            )));
        }
    }
    Ok(())
}

/// Apply one `REPAIR_PARTITIONS` record (§4.5): fill missing
/// column files from the current schema defaults, error on
/// extra/type/id mismatch. Naturally idempotent; the schema
/// version in the record is advisory (fills always use the
/// catalog schema current at apply).
pub(crate) fn apply_repair_record(
    engine: &crate::Engine,
    _txid: u64,
    table: &str,
    _schema_version: u64,
    record_seq: u64,
) -> Result<()> {
    let handle = match engine.lookup_table(table) {
        Ok(handle) => handle,
        Err(_) => {
            // Same replay-vs-genuine-gap distinction as ALTER_TABLE: a
            // repair of a table this node created and later dropped is a
            // no-op on replay (the DROP also in the suffix removes it);
            // a repair of a table never seen here is a real gap.
            if crate::repl::apply::table_lifecycle_known(engine, table, 0, record_seq) {
                return Ok(());
            }
            return Err(Error::LogGap(format!(
                "REPAIR_PARTITIONS for unknown table {table:?}: no CREATE in this node's log"
            )));
        }
    };
    if handle.is_in_memory() {
        return Ok(()); // no files to repair
    }
    // Exclude MOVE for repairs (layout guard before commit guard).
    let _layouts = engine.layout_guards_for_table(table);
    let _commit = handle.commit_guard();
    let root = match engine.backend() {
        Backend::Disk { db } => db.root().to_path_buf(),
        Backend::Mem { .. } => unreachable!(),
    };
    for (date, _) in scan_partitions(&root, table) {
        handle.flush_disk_date(date)?;
    }
    handle.drop_disk_writers();
    let ctx = AlterCtx::for_engine(engine);
    repair_partitions_fs(
        &root,
        table,
        handle.schema(),
        handle.table_id(),
        handle.schema_version(),
        &ctx.interner,
        true,
    )
}

/// §4.5 repair scan shared by apply and recovery: for every
/// partition dir of `table` (directory scan, not only catalog
/// dates), missing columns (absent from the partition `.schema`
/// or file missing beside nonempty siblings) are filled via
/// temp+rename from `catalog_schema` defaults and the partition
/// `.schema` rewritten; extra columns or type/id mismatches are
/// a hard `SchemaMismatch` naming the partition.
pub(crate) fn repair_partitions_fs(
    root: &Path,
    table: &str,
    catalog_schema: &[ColumnDef],
    table_id: u64,
    version: u64,
    interner: &Interner,
    include_hot: bool,
) -> Result<()> {
    for (_date, part_root) in scan_partitions(root, table) {
        let schema_path = part_root.join(".schema");
        if !schema_path.exists() {
            continue;
        }
        let parsed = read_schema_file_full(&schema_path)?;
        // Lagging hot-root partitions are owned by the .tx/WAL heal
        // or the #211 refusal (see `repair_stale_partitions_fs`):
        // never fill/rewrite their `.schema` here.
        if !include_hot && parsed.version < version && part_root_is_hot(root, &part_root) {
            continue;
        }
        // Extra / type / id mismatch: hard error, never discard.
        for pcol in &parsed.columns {
            match catalog_schema.iter().find(|c| c.id == pcol.id) {
                Some(cdef) if cdef.ty == pcol.ty && cdef.name == pcol.name => {}
                Some(cdef) => {
                    return Err(Error::SchemaMismatch(format!(
                        "partition {} column {:?} (id {}) mismatches catalog column {:?} ({:?})",
                        part_root.display(),
                        pcol.name,
                        pcol.id,
                        cdef.name,
                        cdef.ty
                    )));
                }
                None => {
                    return Err(Error::SchemaMismatch(format!(
                        "partition {} has extra column {:?} (id {}) not in catalog schema of {table:?}",
                        part_root.display(),
                        pcol.name,
                        pcol.id
                    )));
                }
            }
        }
        let storage = resolve_storage_dir(&part_root);
        // Compressed generation: never fill raw column files into it
        // (encoded columns intentionally have none) and never rewrite
        // its schema in place — ALTER roll-forward (which mirrors a
        // decoded generation) owns compressed partitions.
        if crate::compression::generation_is_compressed(&storage) {
            continue;
        }
        let existing_rows = rows_in_storage(&storage, &parsed.columns)?;
        let mut filled_any = false;
        for cdef in catalog_schema {
            let file = storage.join(&cdef.name);
            if file.exists() {
                continue;
            }
            // Missing column file (absent from the partition
            // schema, or missing beside nonempty siblings): fill
            // from the catalog default via temp+rename. In an
            // empty partition this creates an empty file, which
            // reads identically and keeps later appends uniform.
            let row = default_row_bytes(cdef, &cdef.default, interner)?;
            let tmp = storage.join(format!(".repair-{}.tmp", cdef.name));
            {
                let mut f = File::create(&tmp)?;
                write_repeated(&mut f, &row, existing_rows)?;
                f.sync_all()?;
            }
            fs::rename(&tmp, &file)?;
            sync_dir_best_effort(&storage);
            filled_any = true;
        }
        let schema_lags = parsed.columns != catalog_schema || parsed.version != version;
        if filled_any || schema_lags {
            write_schema_file_with_header(&schema_path, catalog_schema, table_id, version)?;
        }
    }
    Ok(())
}

/// Whether `part_root` is a hot-root partition (`<root>/<date>/<table>`)
/// as opposed to a tier-root one (`<tier-root>/<date>/<table>`, or a
/// tier root nested under the hot root).
pub(crate) fn part_root_is_hot(root: &Path, part_root: &Path) -> bool {
    match part_root.strip_prefix(root) {
        Ok(rel) => rel.components().count() == 2,
        Err(_) => false,
    }
}

/// Startup repair for tier-lagging partitions: roll every partition
/// whose `.schema` is behind `authoritative` (ADD COLUMN lag, DROP
/// COLUMN lag, RENAME COLUMN lag and ALTER TYPE lag are all the same
/// shape — a lower schema version for the same table) forward to the
/// authoritative schema through the normal ALTER publish machinery
/// (`publish_partition`), so column conversion, compressed
/// generations, variable-numeric file pairs and tombstone/update
/// carry-forward behave exactly as they do for a live ALTER.
/// Same-version divergence and table-id divergence are hard errors:
/// those are real corruption, not lag, and must never be guessed at.
/// With `include_hot == false` (the startup tier repair), lagging
/// HOT-root partitions are left untouched: their roll-forward proof
/// is the `.tx` journal (standalone) or the WAL record (#211 heal,
/// which refuses loudly when no proof survives) — synthesizing one
/// here would silently heal trees #211 requires refusing.
pub(crate) fn repair_stale_partitions_fs(
    root: &Path,
    ctx: &AlterCtx,
    table: &str,
    authoritative: &[ColumnDef],
    authoritative_table_id: u64,
    authoritative_version: u64,
    include_hot: bool,
) -> Result<()> {
    let cluster_by = fs::read_to_string(root.join(format!("{table}.cluster")))
        .ok()
        .map(|text| text.trim().to_string())
        .filter(|text| !text.is_empty());
    for (date, part_root) in scan_partitions(root, table) {
        let schema_path = part_root.join(".schema");
        if !schema_path.exists() {
            continue;
        }
        let parsed = read_schema_file_full(&schema_path)?;
        if parsed.version == authoritative_version && parsed.columns == authoritative {
            continue;
        }
        if !include_hot
            && parsed.version < authoritative_version
            && part_root_is_hot(root, &part_root)
        {
            continue;
        }
        if parsed.version > authoritative_version {
            return Err(Error::SchemaMismatch(format!(
                "partition {} is at schema version {} (newer than authoritative version \
                 {authoritative_version} for table {table:?}); refusing to downgrade",
                part_root.display(),
                parsed.version
            )));
        }
        if parsed.version == authoritative_version {
            return Err(Error::SchemaMismatch(format!(
                "partition {} schema diverges from the authoritative version \
                 {authoritative_version} schema of table {table:?} at the same version; \
                 refusing to guess which is correct",
                part_root.display()
            )));
        }
        if let Some(part_table_id) = parsed.table_id {
            if part_table_id != 0
                && authoritative_table_id != 0
                && part_table_id != authoritative_table_id
            {
                return Err(Error::SchemaMismatch(format!(
                    "partition {} belongs to table id {part_table_id}, not \
                     {authoritative_table_id} (table {table:?}); refusing to repair \
                     across tables",
                    part_root.display()
                )));
            }
        }
        // Synthesise the ops that describe the lag by stable column
        // id. Retype uses the implicit cast matrix (`using_sql:
        // None`): a USING expression from the original ALTER is not
        // recoverable from the lagging partition alone, so a lagging
        // partition whose original ALTER used USING is rebuilt with
        // the implicit conversion instead — still a well-defined
        // roll-forward, and the only case where no exact replay
        // exists. Renames need no op: they are derived from the
        // final schema by column id at build time.
        let mut ops: Vec<AlterOp> = Vec::new();
        for pcol in &parsed.columns {
            match authoritative.iter().find(|c| c.id == pcol.id) {
                None => ops.push(AlterOp::DropColumn { id: pcol.id }),
                Some(bcol) => {
                    if bcol.ty != pcol.ty || bcol.typmod != pcol.typmod {
                        ops.push(AlterOp::RetypeColumn {
                            id: pcol.id,
                            using_sql: None,
                        });
                    }
                }
            }
        }
        for bcol in authoritative {
            if !parsed.columns.iter().any(|pc| pc.id == bcol.id) {
                ops.push(AlterOp::AddColumn { id: bcol.id });
            }
        }
        let spec = AlterSpec {
            txid: next_alter_txid(),
            table: table.to_string(),
            expected_version: parsed.version,
            final_schema: authoritative.to_vec(),
            final_cluster_by: cluster_by.clone(),
            ops,
            target_version: Some(authoritative_version),
        };
        publish_partition(ctx, &spec, authoritative_table_id, &part_root, date, None)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Standalone journals (.tx/alter-<txid>,.tx/rename-<txid>) + recovery
// ---------------------------------------------------------------------------

fn journal_path(root: &Path, prefix: &str, txid: u64) -> PathBuf {
    root.join(".tx").join(format!("{prefix}-{txid}"))
}

/// Write + fsync standalone ALTER/RENAME journal records (each
/// payload = kind byte + `encode_payload`), fsyncing the `.tx` dir
/// so the marker itself is durable before publish begins. The
/// first entry must be the schema change (AlterTable / RenameTable);
/// trailing entries carry the statement's constraint state
/// (`SetTableConstraints`) so a crash between schema publish and
/// the `.constraints` sidecar write is rolled forward coherently.
pub(crate) fn write_alter_journal(root: &Path, entries: &[RecordKind]) -> Result<PathBuf> {
    let Some(first) = entries.first() else {
        return Err(Error::Unsupported(
            "standalone journal for empty record list".to_string(),
        ));
    };
    let (prefix, txid) = match first {
        RecordKind::AlterTable { txid, .. } => ("alter", *txid),
        RecordKind::RenameTable { txid, .. } => ("rename", *txid),
        _ => {
            return Err(Error::Unsupported(
                "standalone journal for non-ALTER/RENAME record".to_string(),
            ))
        }
    };
    for entry in &entries[1..] {
        if !matches!(entry, RecordKind::SetTableConstraints { .. }) {
            return Err(Error::Unsupported(
                "standalone ALTER journal carries only SetTableConstraints companions".to_string(),
            ));
        }
    }
    let tx_dir = root.join(".tx");
    fs::create_dir_all(&tx_dir)?;
    let path = journal_path(root, prefix, txid);
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)?;
        for entry in entries {
            let mut payload = vec![kind_byte_of(entry)];
            payload.extend_from_slice(&encode_payload(entry)?);
            journal_append_record(&mut f, &payload)?;
        }
        f.sync_all()?;
    }
    // F5 (durability audit): strict dir syncs — the marker must be
    // durable before publish begins (the doc comment always claimed
    // this; the sync was best-effort). The `.tx` entry in the data
    // root is synced too, so creating `.tx` cannot strand the marker.
    crate::partition::sync_dir(&tx_dir)?;
    crate::partition::sync_dir(root)?;
    Ok(path)
}

/// Delete a standalone journal after successful publish/recovery
/// and fsync the `.tx` dir. Strict (F5): on the verified-rollback
/// path a lost unlink would resurrect the journal and replay an
/// ALTER the client was told failed, so callers must surface a
/// failure (ban writes) rather than ignore it.
pub(crate) fn delete_alter_journal(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(Error::Io(e)),
    }
    if let Some(dir) = path.parent() {
        crate::partition::sync_dir(dir)?;
    }
    Ok(())
}

/// Parse every framed (len+CRC) record of a journal file we wrote.
/// A torn/bad frame anywhere decodes the whole journal as absent
/// (the statement never committed its marker), mirroring the COPY
/// journal rule (§2.2).
fn parse_alter_journal(bytes: &[u8]) -> Option<Vec<RecordKind>> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < bytes.len() {
        if pos + 8 > bytes.len() {
            return None;
        }
        let len = u32::from_le_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
            as usize;
        let crc = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]);
        pos += 8;
        if len == 0 || len > 1 << 26 || pos + len > bytes.len() {
            return None;
        }
        let payload = &bytes[pos..pos + len];
        if crate::repl::log::crc32c(payload) != crc {
            return None;
        }
        let record = decode_payload(payload[0], &payload[1..]).ok()?;
        out.push(record);
        pos += len;
    }
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

/// Delete stray `.alter-tmp-<txid>` build dirs (all of them: a
/// journal/WAL roll-forward rebuilds whatever it needs, and a
/// build without a durable marker is garbage by definition).
fn cleanup_alter_tmps(root: &Path) {
    // Tier-aware (N1): stray build dirs may live beside a partition in
    // any configured tier root, not only the hot root.
    let mut roots = vec![root.to_path_buf()];
    for (_, tier_root) in crate::tiering::load_persisted_tiers(root) {
        if !roots.contains(&tier_root) {
            roots.push(tier_root);
        }
    }
    for root in roots {
        let Ok(date_dirs) = fs::read_dir(&root) else {
            continue;
        };
        for date_dir in date_dirs.flatten() {
            let Ok(tables) = fs::read_dir(date_dir.path()) else {
                continue;
            };
            for table in tables.flatten() {
                let Ok(children) = fs::read_dir(table.path()) else {
                    continue;
                };
                for child in children.flatten() {
                    let name = child.file_name();
                    if let Some(name) = name.to_str() {
                        if name.starts_with(".alter-tmp-") || name.starts_with(".alter-decoded-") {
                            let _ = fs::remove_dir_all(child.path());
                        }
                    }
                }
            }
        }
    }
}

/// Standalone ALTER/RENAME journal recovery (design §2.4 step 3,
/// run by `Database::recover_all` beside the COPY journals,
/// before generation cleanup): journals roll forward in txid
/// order (ALTER = fs publish from the record, RENAME = fs
/// rename); torn journals parse as absent and are discarded.
/// Every processed journal is deleted last.
pub(crate) fn recover_alter_and_rename_journals(root: &Path, db: &Database) -> Result<()> {
    let tx_dir = root.join(".tx");
    let mut journals: Vec<(u64, PathBuf)> = Vec::new();
    if let Ok(entries) = fs::read_dir(&tx_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let rest = name
                .strip_prefix("alter-")
                .or_else(|| name.strip_prefix("rename-"));
            if let Some(rest) = rest {
                if let Ok(txid) = rest.parse::<u64>() {
                    journals.push((txid, entry.path()));
                }
            }
        }
    }
    journals.sort_by_key(|(txid, _)| *txid);
    if !journals.is_empty() {
        let planner = crate::Engine::in_memory();
        let ctx = AlterCtx::for_database(db, &planner);
        for (_txid, path) in &journals {
            let bytes = fs::read(path)?;
            if let Some(records) = parse_alter_journal(&bytes) {
                for record in &records {
                    match record {
                        RecordKind::AlterTable {
                            txid,
                            table,
                            expected_version,
                            final_schema,
                            final_cluster_by,
                            ops,
                        } => {
                            let spec = AlterSpec {
                                txid: *txid,
                                table: table.clone(),
                                expected_version: *expected_version,
                                final_schema: final_schema.clone(),
                                final_cluster_by: final_cluster_by.clone(),
                                ops: ops.clone(),
                                target_version: None,
                            };
                            publish_fs(root, &ctx, &spec)?;
                        }
                        RecordKind::RenameTable {
                            old_name, new_name, ..
                        } => {
                            rename_table_fs(root, old_name, new_name)?;
                        }
                        RecordKind::SetTableConstraints { table, payload } => {
                            let state =
                                crate::sql::catalog_meta::EnforcementState::from_text(payload);
                            crate::sql::constraints::write_constraints_file(root, table, &state)?;
                        }
                        other => {
                            return Err(Error::CorruptColumnFile(format!(
                                "standalone schema journal {} carries unexpected record kind {}",
                                path.display(),
                                kind_byte_of(other)
                            )));
                        }
                    }
                }
            }
            // Torn marker: the ALTER never committed; discard (as above).
            let _ = fs::remove_file(path);
        }
        sync_dir_best_effort(&tx_dir);
    }
    cleanup_alter_tmps(root);
    Ok(())
}

// ---------------------------------------------------------------------------
// #205: WAL-mode roll-forward of an ALTER interrupted mid-publish
// ---------------------------------------------------------------------------

/// One partition's on-disk schema state for the startup heal scan.
struct HealPartState {
    date: Date,
    parsed: Option<ParsedSchema>,
    marker_txid: Option<u64>,
}

fn heal_partition_states(root: &Path, table: &str) -> Vec<HealPartState> {
    scan_partitions(root, table)
        .into_iter()
        .map(|(date, part_root)| {
            let parsed = read_schema_file_full(&part_root.join(".schema")).ok();
            let marker_txid =
                fs::read_to_string(resolve_storage_dir(&part_root).join(".alter-complete"))
                    .ok()
                    .and_then(|text| {
                        text.lines().find_map(|l| {
                            l.strip_prefix("txid=")
                                .and_then(|v| v.trim().parse::<u64>().ok())
                        })
                    });
            HealPartState {
                date,
                parsed,
                marker_txid,
            }
        })
        .collect()
}

fn heal_versions(states: &[HealPartState]) -> std::collections::BTreeSet<u64> {
    states
        .iter()
        .filter_map(|s| s.parsed.as_ref().map(|p| p.version))
        .collect()
}

/// #211: the loud refusal for a table whose partitions sit at mixed
/// schema versions with no surviving WAL record to roll them forward.
/// Names the table, every partition's version, why the heal cannot
/// prove the roll-forward (`wal_detail`), and the operator action.
/// This path only READS partition `.schema` files; it never deletes
/// or rewrites data.
fn mixed_schema_error(table: &str, states: &[HealPartState], wal_detail: &str) -> Error {
    let versions: Vec<u64> = heal_versions(states).into_iter().collect();
    let detail: Vec<String> = states
        .iter()
        .map(|s| match &s.parsed {
            Some(p) => format!("{}@v{}", s.date, p.version),
            None => format!("{}@v?", s.date),
        })
        .collect();
    Error::CorruptLog(format!(
        "table {table:?} has partitions at mixed schema versions {versions:?} ({}) \
         with no WAL ALTER_TABLE record left to roll forward in the local WAL \
         ({wal_detail}); refusing to open a half-broken tree — restore this data \
         directory from an offline backup (#211/#205)",
        detail.join(", ")
    ))
}

/// Fail loudly if any table's partitions are at more than one schema
/// version. A completed ALTER publishes every partition to the final
/// version, so a uniform tree (fresh, or ALTER long checkpointed and
/// its WAL truncated away) never trips this; only a tree whose heal
/// cannot be proven does.
fn fail_if_mixed_versions(root: &Path, tables: &[String], wal_detail: &str) -> Result<()> {
    for table in tables {
        let states = heal_partition_states(root, table);
        if heal_versions(&states).len() > 1 {
            return Err(mixed_schema_error(table, &states, wal_detail));
        }
    }
    Ok(())
}

/// Startup roll-forward for a replicated ALTER (or table RENAME) that
/// a kill interrupted mid-publish (#205).
///
/// The standalone twin is the `.tx` journal roll-forward above, which
/// runs inside `Database::recover_all` before discovery. Replicated
/// modes have no `.tx` journal: the WAL/Raft record is the marker,
/// but discovery runs BEFORE replay and derives the catalog schema
/// from the first partition `.schema` it finds — a partition prefix
/// already published to the new schema therefore makes the catalog
/// "new" while lagging partitions still carry the old `.schema`, and
/// WAL replay then dies on the pre-ALTER Append records (their
/// poison-skip row-count probe opens the lagging partition through
/// the new handle) before it ever reaches the ALTER record whose
/// idempotent-complete branch would have healed them. The same
/// prefix state bricks a flipped-but-schema-pending tree (new
/// generations live, every `.schema` still old, catalog from any
/// already-published partition).
///
/// Fix: before any replay (manual WAL or Raft SM catch-up), if the
/// on-disk partitions of a table disagree on schema version, carry a
/// live `.alter-complete` marker, or sit under both names of a
/// rename, find the pending ALTER/RENAME record in the local WAL and
/// apply it first. `apply_alter_table_record` is idempotent per
/// partition (already-final / flipped-pending / expected-version),
/// so this converges every lagging partition to the recorded final
/// schema; the in-order replay that follows re-applies the same
/// record as a no-op and lands the pre-ALTER records as verified
/// superseded ancestors. A table rename heal finishes the directory
/// renames (`rename_table_fs` is existence-checked per directory)
/// instead of letting the replay-time both-names branch delete the
/// not-yet-renamed partitions and their rows.
///
/// #211: a still-mixed table whose roll-forward cannot be proven —
/// empty/absent WAL, WAL truncated before the ALTER record, or a WAL
/// from another data directory — fails open loudly with `CorruptLog`
/// naming the table, each partition's version, the missing record,
/// and the restore-from-backup action. A completed ALTER publishes
/// every partition to one version, so uniform trees (fresh, or ALTER
/// long checkpointed with its WAL compacted away) never trip it.
///
/// The scan is gated on the cheap on-disk signals above: a clean
/// tree (one version per table, no live marker, no split rename)
/// pays only the per-partition `.schema`/marker reads every open
/// already does elsewhere, and no WAL is read at all. The
/// marker-only gate scans just the unapplied WAL tail (a pending
/// flipped partition's ALTER record cannot be checkpointed applied
/// — its apply never returned); the mixed-version and split-rename
/// gates scan the retained WAL, which is the rare bricked case.
pub(crate) fn heal_interrupted_alter_from_wal(engine: &crate::Engine) -> Result<()> {
    let Backend::Disk { db } = engine.backend() else {
        return Ok(());
    };
    // A read-only open serves another process's live tree: the writer
    // owns this heal/refusal, and a reader must not write anywhere.
    if db.is_read_only() {
        return Ok(());
    }
    let root = db.root().to_path_buf();
    let tables = db.tables().unwrap_or_default();

    // Cheap on-disk gates.
    let mut any_mixed = false;
    let mut any_marker = false;
    let mut split_rename = false;
    {
        let mut by_table_id: HashMap<u64, String> = HashMap::new();
        for table in &tables {
            let states = heal_partition_states(&root, table);
            if heal_versions(&states).len() > 1 {
                any_mixed = true;
            }
            if states.iter().any(|s| s.marker_txid.is_some()) {
                any_marker = true;
            }
            for s in &states {
                if let Some(id) = s.parsed.as_ref().and_then(|p| p.table_id) {
                    if id != 0 {
                        match by_table_id.get(&id) {
                            Some(other) if other != table => split_rename = true,
                            _ => {
                                by_table_id.entry(id).or_insert_with(|| table.clone());
                            }
                        }
                    }
                }
            }
        }
    }
    if !any_mixed && !any_marker && !split_rename {
        return Ok(());
    }
    // #211: from here on the roll-forward must be PROVEN from a WAL
    // record. Every path that lacks one — no replication/WAL attached
    // (pure standalone: the `.tx` journal heal in `Database::open`
    // already ran, so anything still mixed has no proof), an
    // empty/absent WAL, or a WAL truncated before (or belonging to
    // another data directory than) the ALTER record — fails loudly
    // instead of opening half-broken. Marker-only and split-rename
    // gates without mixed versions keep their existing behaviour:
    // an `.alter-complete` marker rides along in its generation
    // forever, and a completed rename + name reuse legitimately
    // leaves two tables sharing a name-derived `#table` id, so
    // neither alone proves a broken tree.
    let Some(state) = engine.replication() else {
        return fail_if_mixed_versions(
            &root,
            &tables,
            "standalone mode has no WAL and no surviving .tx ALTER journal \
             healed this tree",
        );
    };
    let Some(wal) = state.wal() else {
        return fail_if_mixed_versions(&root, &tables, "no local WAL is attached");
    };
    let first = wal.first_seq();
    let last = wal.last_seq();
    if last == 0 || last < first {
        return fail_if_mixed_versions(
            &root,
            &tables,
            &format!("local WAL is empty/absent (first_seq={first}, last_seq={last})"),
        );
    }
    let start = if any_mixed || split_rename {
        first
    } else {
        state.applied_seq().saturating_add(1).max(first)
    };
    if start > last {
        return fail_if_mixed_versions(
            &root,
            &tables,
            "no unapplied WAL records remain after the applied seq",
        );
    }
    // Collect the schema-change records in the scan range (descending
    // into statement Batches), in log order.
    let mut pending: Vec<(u64, RecordKind)> = Vec::new();
    let mut seq = start;
    while seq <= last {
        let to = seq.saturating_add(511).min(last);
        let frames = wal.read_range_raw(seq, to)?;
        if frames.is_empty() {
            break;
        }
        for frame in &frames {
            let Some(record) = crate::repl::log::decode_frame_bytes(frame)? else {
                continue;
            };
            fn collect(kind: &RecordKind, seq: u64, out: &mut Vec<(u64, RecordKind)>) {
                match kind {
                    RecordKind::Batch { entries } => {
                        for e in entries {
                            collect(e, seq, out);
                        }
                    }
                    RecordKind::AlterTable { .. }
                    | RecordKind::RenameTable { .. }
                    | RecordKind::CreateTable { .. } => {
                        out.push((seq, kind.clone()));
                    }
                    _ => {}
                }
            }
            collect(&record.kind, record.seq, &mut pending);
        }
        seq = to.saturating_add(1);
    }
    for (record_seq, kind) in &pending {
        match kind {
            RecordKind::AlterTable {
                txid,
                table,
                expected_version,
                final_schema,
                final_cluster_by,
                ops,
            } => {
                let mut final_owned = final_schema.clone();
                crate::types::normalize_column_ids(&mut final_owned);
                let final_version = expected_version + 1;
                let states = heal_partition_states(&root, table);
                if states.is_empty()
                    || states.iter().all(|s| {
                        s.parsed
                            .as_ref()
                            .is_some_and(|p| p.version == final_version && p.columns == final_owned)
                    })
                {
                    continue; // already fully published
                }
                let pending_evidence = states.iter().any(|s| {
                    s.parsed.as_ref().is_some_and(|p| {
                        (p.version == final_version && p.columns == final_owned)
                            || (p.version == *expected_version && s.marker_txid == Some(*txid))
                    })
                });
                if !pending_evidence {
                    continue;
                }
                eprintln!(
                    "[repl] startup heal: rolling forward interrupted ALTER_TABLE \
                     for {table:?} (record seq {record_seq}) before replay"
                );
                apply_alter_table_record(
                    engine,
                    *txid,
                    table,
                    *expected_version,
                    final_schema,
                    final_cluster_by.as_deref(),
                    ops,
                    *record_seq,
                )?;
                // Discovery seeded the visible watermarks against the
                // pre-heal tree: lagging partitions were skipped
                // (schema mismatch) and flipped partitions were
                // seeded 0 (the old schema names a column file the
                // new generation no longer carries, so the min-count
                // is 0), and the publish swap carried those entries
                // over verbatim. Re-seed absolute physical counts
                // under the healed schema — the same contract
                // discovery seeding uses (open runs after torn-append
                // recovery, so physical == published here).
                // A keyed table's index likewise may miss lagging
                // partitions' rows: rebuild it from disk.
                if let Ok(handle) = engine.lookup_table(table) {
                    let mut entries: Vec<(Date, usize)> = Vec::new();
                    for (date, part_root) in scan_partitions(&root, table) {
                        let part = crate::partition::Partition::new(
                            part_root,
                            date,
                            table.clone(),
                            final_owned.clone(),
                        );
                        entries.push((date, part.physical_min_row_count()));
                    }
                    handle.seed_visible_entries(&entries);
                    if handle.is_keyed() {
                        crate::sql::keyed::rebuild_pk_index(engine, &handle);
                    }
                }
            }
            RecordKind::RenameTable {
                txid: _,
                table_id: _,
                old_name,
                new_name,
            } => {
                // Name reuse: a CreateTable for old_name AFTER this
                // rename means the rename completed long ago and the
                // old name now belongs to a fresh table (which shares
                // the name-derived #table id, so on-disk states alone
                // cannot tell reuse from a split rename). In-order
                // replay owns that history; never roll it forward.
                let reused = pending.iter().any(|(s, k)| {
                    *s > *record_seq
                        && matches!(k, RecordKind::CreateTable { name, .. } if name == old_name)
                });
                if reused {
                    continue;
                }
                let old_states = heal_partition_states(&root, old_name);
                let new_states = heal_partition_states(&root, new_name);
                let id_of = |states: &[HealPartState]| {
                    states
                        .iter()
                        .filter_map(|s| s.parsed.as_ref().and_then(|p| p.table_id))
                        .find(|id| *id != 0)
                };
                let (Some(old_id), Some(new_id)) = (id_of(&old_states), id_of(&new_states)) else {
                    continue;
                };
                if old_id != new_id || old_states.is_empty() || new_states.is_empty() {
                    continue;
                }
                // Both handles must exist for the catalog swap below;
                // with one missing, discovery/replay owns the rename.
                let (Ok(old_handle), Ok(_new_handle)) =
                    (engine.lookup_table(old_name), engine.lookup_table(new_name))
                else {
                    continue;
                };
                eprintln!(
                    "[repl] startup heal: finishing interrupted RENAME_TABLE \
                     {old_name:?} -> {new_name:?} (record seq {record_seq}) before replay"
                );
                old_handle.drop_disk_writers();
                rename_table_fs(&root, old_name, new_name)?;
                if let Some(retired) = engine.remove_table(old_name) {
                    retired.mark_retired();
                }
            }
            _ => {}
        }
    }
    // #468: the roll-forward above republished schemas/generations
    // for partitions recovery had registered as damaged against
    // their pre-heal state (flipped generation beside the old
    // `.schema`). Re-derive the damaged registry from the healed
    // tree so those partitions serve reads in this process.
    db.refresh_damaged_partitions();
    // Anything still mixed after the roll-forward has no usable
    // surviving log record to heal from (compacted away, truncated
    // before the ALTER record, or a WAL that belongs to another data
    // directory): fail loudly at open rather than lose rows silently
    // during replay (#205, wording/detail per #211).
    fail_if_mixed_versions(
        &root,
        &tables,
        &format!(
            "scanned seq {start}..={last} and found no usable ALTER_TABLE record \
             for this table at this version; the record may have been compacted \
             away, truncated before the ALTER record, or this WAL may belong to \
             another data directory"
        ),
    )
}

// ---------------------------------------------------------------------------
// Tombstone carry-forward unit tests (design §22.2). The integration
// suite exercises live ALTER through every mode; these pin the
// fs-level recovery publish directly, including the crash-after-flip
// case where the pre-ALTER generation is already gone from `CURRENT`.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tombstone_carry_tests {
    use super::*;
    use crate::repl::record::AlterOp;
    use crate::types::{ColumnDef, ColumnType};

    fn col(name: &str, ty: ColumnType, id: u32) -> ColumnDef {
        ColumnDef {
            name: name.to_string(),
            ty,
            id,
            default: None,
            typmod: -1,
        }
    }

    #[test]
    fn publish_fs_rebinds_live_pointer_after_flip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        {
            let engine = crate::Engine::open(&root).expect("open");
            engine
                .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
                .expect("create");
            engine
                .execute(
                    "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
                     ('2026-12-11 11:00:00', 'B', 2)",
                )
                .expect("insert");
            engine.execute("DELETE FROM t WHERE n = 1").expect("delete");
        }
        let part_root = root.join("2026.12.11").join("t");
        let before = crate::partition::DeletedPointer::read_from(&part_root)
            .expect("read pointer")
            .expect("live pointer");
        let old_gen = crate::partition::live_generation_name(&part_root);
        assert_eq!(before.gen_name, old_gen, "pointer was live before ALTER");

        let db = crate::Database::open(&root).expect("reopen db");
        let planner = crate::Engine::in_memory();
        let ctx = AlterCtx::for_database(&db, &planner);
        let final_schema = vec![
            col("ts", ColumnType::Timestamp, 1),
            col("sym", ColumnType::Symbol, 2),
            col("n", ColumnType::Long, 3),
            col("qty", ColumnType::Long, 4),
        ];
        let spec = AlterSpec {
            txid: 999_999,
            table: "t".to_string(),
            expected_version: 1,
            final_schema: final_schema.clone(),
            final_cluster_by: None,
            ops: vec![AlterOp::AddColumn { id: 4 }],
            target_version: None,
        };
        publish_fs(&root, &ctx, &spec).expect("recovery publish");

        let after = crate::partition::DeletedPointer::read_from(&part_root)
            .expect("read pointer")
            .expect("pointer survived recovery");
        assert_ne!(after.gen_name, old_gen, "a new generation was published");
        assert_eq!(
            after.gen_name,
            crate::partition::live_generation_name(&part_root),
            "pointer rebound to live generation"
        );
        assert_eq!(
            after.layout,
            crate::partition::current_layout_desc(&part_root).expect("layout"),
            "pointer rebound to live layout"
        );
        assert_eq!(after.txid, before.txid, "bitmap identity unchanged");
        assert_eq!(
            after.bitmap_len, before.bitmap_len,
            "bitmap bytes unchanged"
        );
        assert_eq!(after.crc32c, before.crc32c, "bitmap CRC unchanged");

        let state = crate::partition::load_deleted_state(&part_root, 2)
            .expect("load state")
            .expect("state still live");
        assert!(state.is_deleted(0), "deleted row must stay deleted");
        assert!(!state.is_deleted(1), "live row must stay live");
    }

    fn col_default(
        name: &str,
        ty: ColumnType,
        id: u32,
        default: Option<ColumnDefault>,
    ) -> ColumnDef {
        ColumnDef {
            name: name.to_string(),
            ty,
            id,
            default,
            typmod: -1,
        }
    }

    fn text_rows(engine: &crate::Engine, sql: &str) -> Vec<Vec<Option<String>>> {
        match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
            crate::QueryResult::Rows(rs) => rs.to_text_rows(),
            other => panic!("{sql}: unexpected {other:?}"),
        }
    }

    /// H12: a standalone ALTER journal carrying both the schema change
    /// and the companion `SetTableConstraints` record rolls forward
    /// both the added column (with its default fill) and the new
    /// constraint sidecar when the engine reopens.
    #[test]
    fn standalone_alter_journal_recovers_schema_and_constraints() {
        use crate::sql::catalog_meta::{CheckDef, EnforcementState};

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = crate::Engine::open(&root).expect("open");
            engine
                .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
                .expect("create");
            engine
                .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
                .expect("insert");
        }
        let final_schema = vec![
            col("ts", ColumnType::Timestamp, 1),
            col("n", ColumnType::Long, 2),
            col_default("c", ColumnType::Long, 3, Some(ColumnDefault::Long(7))),
        ];
        let mut state = EnforcementState::default();
        state.not_null.push(3);
        state.checks.push(CheckDef {
            name: "t_n_check".to_string(),
            expr_sql: "n > 0".to_string(),
            columns: vec!["n".to_string()],
        });
        let path = write_alter_journal(
            &root,
            &[
                RecordKind::AlterTable {
                    txid: 424_242,
                    table: "t".to_string(),
                    expected_version: 1,
                    final_schema,
                    final_cluster_by: None,
                    ops: vec![AlterOp::AddColumn { id: 3 }],
                },
                RecordKind::SetTableConstraints {
                    table: "t".to_string(),
                    payload: state.to_text(),
                },
            ],
        )
        .expect("write journal");
        assert_eq!(path, journal_path(&root, "alter", 424_242));
        assert!(path.exists(), "journal written before reopen");

        {
            let engine = crate::Engine::open(&root).expect("reopen");
            assert!(!path.exists(), "journal deleted after recovery");
            assert_eq!(
                text_rows(&engine, "SELECT c FROM t"),
                vec![vec![Some("7".into())]],
                "added column backfilled from its default"
            );
            assert!(matches!(
                engine.execute("INSERT INTO t (ts, n, c) VALUES ('2026-12-11 11:00:00', 2, NULL)"),
                Err(Error::NotNull(_))
            ));
            assert!(matches!(
                engine.execute("INSERT INTO t (ts, n, c) VALUES ('2026-12-11 11:00:00', -1, 1)"),
                Err(Error::CheckViolation(_))
            ));
            engine
                .execute("INSERT INTO t (ts, n) VALUES ('2026-12-11 11:00:00', 2)")
                .expect("valid insert with default");
            assert_eq!(
                text_rows(&engine, "SELECT c FROM t WHERE n = 2"),
                vec![vec![Some("7".into())]]
            );
        }
    }

    /// #402: an ALTER publish must not re-fsync linked column
    /// files the build already synced when no rows were appended
    /// since the build snapshot (delta empty). Under disk
    /// saturation each such sync under the commit guard costs a
    /// journal commit; seed 1144's retype held the guard >90 s.
    /// Counts recorded syncs of the tmp generation's linked
    /// files across the whole ALTER (prebuild + publish): the
    /// build-end sync is the only one they may need. On the
    /// pre-fix code each linked file is synced twice (build end
    /// + publish segment) and the tmp dir three times.
    #[test]
    fn alter_publish_skips_linked_resync_when_no_delta() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, rid LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1.5, 1, 1), \
                 ('2026-12-11 11:00:00', 'B', 2.5, 2, 2)",
            )
            .expect("insert");

        crate::table::set_sync_recording(true);
        let _ = crate::table::take_synced_files();
        engine
            .execute("ALTER TABLE t ALTER COLUMN qty SET DATA TYPE DOUBLE")
            .expect("retype");
        crate::table::set_sync_recording(false);
        let synced = crate::table::take_synced_files();

        // Keyed by full path: the same column name in two
        // partitions is two files, each synced at its own build.
        let mut per_file: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        let mut tmp_dir_syncs: std::collections::HashMap<String, usize> =
            std::collections::HashMap::new();
        for p in &synced {
            let s = p.to_string_lossy();
            if !s.contains(".alter-tmp-") {
                continue;
            }
            let base = p
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            if base.starts_with(".alter-tmp-") {
                // The tmp directory itself (recorded by sync_dir
                // with the pre-rename path).
                *tmp_dir_syncs.entry(s.into_owned()).or_insert(0) += 1;
            } else {
                *per_file.entry(s.into_owned()).or_insert(0) += 1;
            }
        }
        eprintln!(
            "alter402 sync counts per tmp file: {per_file:?} tmp_dir_syncs={tmp_dir_syncs:?} \
             (recorded N={})",
            synced.len()
        );
        for linked in ["ts", "sym", "px", "rid"] {
            for (path, n) in &per_file {
                if path.ends_with(&format!("/{linked}")) {
                    assert!(
                        *n <= 1,
                        "linked file {path} synced {n} times in one ALTER with no \
                         delta (expected <= 1)"
                    );
                }
            }
        }
        for (dir, n) in &tmp_dir_syncs {
            assert!(
                *n <= 2,
                "tmp dir {dir} synced {n} times (expected <= 2 per partition: \
                 build end + completion marker)"
            );
        }
        assert_eq!(
            text_rows(&engine, "SELECT sym, rid FROM t ORDER BY rid"),
            vec![
                vec![Some("A".into()), Some("1".into())],
                vec![Some("B".into()), Some("2".into())],
            ],
            "rows intact across the retype"
        );
    }

    /// H12: a torn standalone ALTER journal (bad trailing frame) is
    /// discarded as absent: neither the schema change nor its
    /// constraint sidecar is published.
    #[test]
    fn torn_alter_journal_is_discarded_without_publishing() {
        use crate::sql::catalog_meta::EnforcementState;

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = crate::Engine::open(&root).expect("open");
            engine
                .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
                .expect("create");
            engine
                .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)")
                .expect("insert");
        }
        let final_schema = vec![
            col("ts", ColumnType::Timestamp, 1),
            col("n", ColumnType::Long, 2),
            col_default("c", ColumnType::Long, 3, Some(ColumnDefault::Long(7))),
        ];
        let mut state = EnforcementState::default();
        state.not_null.push(3);
        let path = write_alter_journal(
            &root,
            &[
                RecordKind::AlterTable {
                    txid: 424_243,
                    table: "t".to_string(),
                    expected_version: 1,
                    final_schema,
                    final_cluster_by: None,
                    ops: vec![AlterOp::AddColumn { id: 3 }],
                },
                RecordKind::SetTableConstraints {
                    table: "t".to_string(),
                    payload: state.to_text(),
                },
            ],
        )
        .expect("write journal");
        let mut bytes = std::fs::read(&path).expect("read journal");
        bytes.truncate(bytes.len() - 3);
        std::fs::write(&path, &bytes).expect("truncate journal");

        {
            let engine = crate::Engine::open(&root).expect("reopen");
            assert!(!path.exists(), "torn journal discarded");
            assert!(
                engine.execute("SELECT c FROM t").is_err(),
                "new column must not be published from a torn journal"
            );
            assert_eq!(
                text_rows(&engine, "SELECT n FROM t"),
                vec![vec![Some("1".into())]],
                "original rows preserved"
            );
            assert!(
                !root.join("t.constraints").exists(),
                "no constraint sidecar written from a torn journal"
            );
        }
    }

    /// Regression: an ALTER publish (commit lock + publish gate held,
    /// catalog write lock taken last for the handle swap) must not
    /// deadlock against a concurrent BEGIN whose live-count snapshot
    /// needs the publish gate (read). The BEGIN side used to hold the
    /// catalog read lock across `row_count_total`, inverting the
    /// publish -> catalog order: publish waited for the catalog write
    /// lock, BEGIN waited for the publish gate, forever. Deterministic
    /// via the publish pause hook: N = catalog `try_write` polls while
    /// the BEGIN thread sits at its blocking point.
    #[test]
    fn alter_publish_vs_begin_catalog_publish_order_no_deadlock() {
        use std::sync::Arc;

        let _serialize = crate::lock(&ALTER_PUBLISH_PAUSE_TEST_LOCK);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Arc::new(crate::Engine::open(&root).expect("open"));
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 11:00:00', 2)")
            .expect("insert");

        arm_alter_publish_pause_for("t");
        let alter_engine = Arc::clone(&engine);
        let (alter_tx, alter_rx) = std::sync::mpsc::channel();
        let alter_thread = std::thread::spawn(move || {
            let r = alter_engine.execute("ALTER TABLE t ADD COLUMN c LONG");
            let _ = alter_tx.send(r.map(|_| ()));
        });
        // Wait (bounded) until the publish holds commit + publish gate.
        let waited = std::time::Instant::now();
        while !alter_publish_pause_reached() {
            assert!(
                waited.elapsed() < std::time::Duration::from_secs(20),
                "ALTER publish pause never reached"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }

        let begin_engine = Arc::clone(&engine);
        let (begin_tx, begin_rx) = std::sync::mpsc::channel();
        let begin_thread = std::thread::spawn(move || {
            begin_engine.explicit_tx_begin(424_242);
            let _ = begin_tx.send(());
        });
        // Let the BEGIN thread reach its blocking point, then probe the
        // catalog lock: with the inversion it holds the catalog read
        // lock for the whole probe window; fixed, it dropped the lock
        // before counting and `try_write` succeeds at once.
        std::thread::sleep(std::time::Duration::from_millis(500));
        let mut polls: u64 = 0;
        let mut catalog_free = false;
        let probe_start = std::time::Instant::now();
        while probe_start.elapsed() < std::time::Duration::from_secs(2) {
            polls += 1;
            match engine.catalog().try_write() {
                Ok(_guard) => {
                    catalog_free = true;
                    break;
                }
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(10)),
            }
        }
        eprintln!(
            "alter_publish_vs_begin: catalog try_write polls N={polls} catalog_free={catalog_free}"
        );

        release_alter_publish_pause();
        let alter_result = alter_rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("ALTER publish deadlocked against BEGIN (catalog/publish lock inversion)");
        alter_result.expect("ALTER executes after release");
        begin_rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect("BEGIN deadlocked against ALTER publish (catalog/publish lock inversion)");
        let _ = alter_thread.join();
        let _ = begin_thread.join();
        assert!(
            catalog_free,
            "BEGIN held the catalog lock across the publish-gate wait (N={polls} polls)"
        );
        engine.explicit_tx_rollback(424_242);
        assert_eq!(
            text_rows(&engine, "SELECT n, c FROM t ORDER BY n"),
            vec![vec![Some("1".into()), None], vec![Some("2".into()), None],],
            "ALTER published exactly once, rows intact"
        );
    }

    /// Round-2 regression: the catalog-view gather behind
    /// `SELECT ... FROM esuyo_table_info` used to hold the catalog
    /// read lock across `row_count_total()` / `partition_count()`,
    /// which take the publish gate (read) — the same inversion as
    /// BEGIN, reachable from any client catalog query while an ALTER
    /// publishes. Same paused publish as the BEGIN test above; N =
    /// catalog `try_write` polls while the gather thread is at its
    /// blocking point. Fixed: clone handles, drop the guard, count
    /// (re-resolving a handle retired by the swap), so the catalog
    /// stays free and the count comes from the live handle.
    #[test]
    fn alter_publish_vs_gather_table_info_catalog_publish_order_no_deadlock() {
        use std::sync::Arc;

        let _serialize = crate::lock(&ALTER_PUBLISH_PAUSE_TEST_LOCK);
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Arc::new(crate::Engine::open(&root).expect("open"));
        engine
            .execute("CREATE TABLE tg (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO tg VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 11:00:00', 2)")
            .expect("insert");
        let before = crate::sql::catalog_meta::gather_table_info(&engine);
        assert_eq!(
            before.iter().find(|r| r.table == "tg").map(|r| r.row_count),
            Some(2),
            "sanity count before the paused publish"
        );

        arm_alter_publish_pause_for("tg");
        let alter_engine = Arc::clone(&engine);
        let (alter_tx, alter_rx) = std::sync::mpsc::channel();
        let alter_thread = std::thread::spawn(move || {
            let r = alter_engine.execute("ALTER TABLE tg ADD COLUMN c LONG");
            let _ = alter_tx.send(r.map(|_| ()));
        });
        let waited = std::time::Instant::now();
        while !alter_publish_pause_reached() {
            assert!(
                waited.elapsed() < std::time::Duration::from_secs(20),
                "ALTER publish pause never reached"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }

        let gather_engine = Arc::clone(&engine);
        let (gather_tx, gather_rx) = std::sync::mpsc::channel();
        let gather_thread = std::thread::spawn(move || {
            let rows = crate::sql::catalog_meta::gather_table_info(&gather_engine);
            let got = rows
                .iter()
                .find(|r| r.table == "tg")
                .map(|r| (r.row_count, r.partition_count));
            let _ = gather_tx.send(got);
        });
        std::thread::sleep(std::time::Duration::from_millis(500));
        let mut polls: u64 = 0;
        let mut catalog_free = false;
        let probe_start = std::time::Instant::now();
        while probe_start.elapsed() < std::time::Duration::from_secs(2) {
            polls += 1;
            match engine.catalog().try_write() {
                Ok(_guard) => {
                    catalog_free = true;
                    break;
                }
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(10)),
            }
        }
        eprintln!(
            "alter_publish_vs_gather: catalog try_write polls N={polls} catalog_free={catalog_free}"
        );

        release_alter_publish_pause();
        let alter_result = alter_rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect(
                "ALTER publish deadlocked against catalog gather (catalog/publish lock inversion)",
            );
        alter_result.expect("ALTER executes after release");
        let gathered = gather_rx
            .recv_timeout(std::time::Duration::from_secs(20))
            .expect(
                "catalog gather deadlocked against ALTER publish (catalog/publish lock inversion)",
            );
        let _ = alter_thread.join();
        let _ = gather_thread.join();
        assert!(
            catalog_free,
            "gather held the catalog lock across the publish-gate wait (N={polls} polls)"
        );
        assert_eq!(
            gathered.map(|(n, _)| n),
            Some(2),
            "gather must count the live handle after the swap, not 0 off the retired clone"
        );
    }

    /// #200 race, named direction: a COMPRESS that publishes
    /// between the DROP's leader-prebuild check and its publish
    /// must turn that partition into a rebuild (#192), not a
    /// metadata-only publish over a fresh compression manifest.
    /// Serialised deterministically: prebuild (builds nothing on
    /// the raw generation) -> COMPRESS TABLE -> apply the ALTER
    /// record (publish path only, no second prebuild).
    #[test]
    fn drop_prebuild_then_compress_then_apply_rebuilds() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1.5, 1), \
                 ('2026-12-11 11:00:00', 'B', 2.5, 2), ('2026-12-11 12:00:00', 'A', 3.5, 3)",
            )
            .expect("insert");
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close");
        let part_root = root.join("2026.12.11").join("t");
        let storage = resolve_storage_dir(&part_root);
        assert!(
            !crate::compression::generation_is_compressed(&storage),
            "setup: partition starts raw"
        );

        let handle = engine.lookup_table("t").expect("handle");
        let expected_version = handle.schema_version();
        let final_schema: Vec<ColumnDef> = handle
            .schema()
            .iter()
            .filter(|c| c.name != "px")
            .cloned()
            .collect();
        let ops = vec![AlterOp::DropColumn { id: 3 }];
        let txid = 777_001;
        leader_prebuild_alter(
            &engine,
            txid,
            "t",
            expected_version,
            &final_schema,
            None,
            &ops,
        )
        .expect("prebuild");
        assert!(
            !alter_tmp_dir(&part_root, txid).exists(),
            "uncompressed DROP prebuild must build nothing (#200)"
        );

        // COMPRESS publishes in the window between check and publish.
        engine
            .execute("COMPRESS TABLE t FOR DATE '2026-12-11'")
            .expect("compress");
        let compressed_storage = resolve_storage_dir(&part_root);
        assert!(
            crate::compression::generation_is_compressed(&compressed_storage),
            "setup: COMPRESS published a manifest"
        );
        let compressed_gen = crate::partition::live_generation_name(&part_root);

        apply_alter_table_record(
            &engine,
            txid,
            "t",
            expected_version,
            &final_schema,
            None,
            &ops,
            1,
        )
        .expect("apply DROP after racing COMPRESS");

        let live = resolve_storage_dir(&part_root);
        assert!(
            !crate::compression::generation_is_compressed(&live),
            "raced COMPRESS + DROP must publish a raw rebuilt generation"
        );
        assert_ne!(
            crate::partition::live_generation_name(&part_root),
            compressed_gen,
            "DROP must rebuild (flip) the generation COMPRESS published"
        );
        assert_eq!(
            text_rows(&engine, "SELECT sym, n FROM t ORDER BY n"),
            vec![
                vec![Some("A".into()), Some("1".into())],
                vec![Some("B".into()), Some("2".into())],
                vec![Some("A".into()), Some("3".into())],
            ],
            "rows survive the raced COMPRESS + DROP"
        );
        drop(engine);
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            text_rows(&engine, "SELECT count(*) FROM t"),
            vec![vec![Some("3".into())]],
            "reopen reads the rebuilt generation"
        );
    }

    /// #200 race, reverse order: a COMPRESS build that encoded the
    /// pre-DROP schema must not publish over a metadata-only DROP
    /// (which flipped no generation and rewrote no layout, so the
    /// gen/layout fences cannot see it). The publish-time schema
    /// identity recheck discards it with a retryable
    /// `SchemaChanged` instead of stranding a stale manifest.
    #[test]
    fn stale_compress_publish_after_metadata_drop_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1.5, 1), \
                 ('2026-12-11 11:00:00', 'B', 2.5, 2)",
            )
            .expect("insert");
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close");
        let old_schema = engine.lookup_table("t").expect("handle").schema().to_vec();
        let gen_before = crate::partition::live_generation_name(&root.join("2026.12.11").join("t"));

        engine
            .execute("ALTER TABLE t DROP COLUMN px")
            .expect("metadata-only DROP on the raw generation");
        let part_root = root.join("2026.12.11").join("t");
        assert_eq!(
            crate::partition::live_generation_name(&part_root),
            gen_before,
            "raw DROP stays metadata-only: same live generation"
        );

        // The stale compress (pre-DROP schema) publishes now.
        let err = crate::compression::compress_partition_dir(
            &part_root,
            &old_schema,
            &crate::compression::CompressOptions::default(),
        )
        .expect_err("stale-schema COMPRESS publish must be refused");
        assert!(
            err.to_string()
                .contains("schema changed during compression"),
            "expected the schema-identity refusal, got: {err}"
        );
        let live = resolve_storage_dir(&part_root);
        assert!(
            !crate::compression::generation_is_compressed(&live),
            "refused COMPRESS must not strand a manifest over the new schema"
        );
        assert_eq!(
            text_rows(&engine, "SELECT sym, n FROM t ORDER BY n"),
            vec![
                vec![Some("A".into()), Some("1".into())],
                vec![Some("B".into()), Some("2".into())],
            ]
        );
        drop(engine);
        let engine = crate::Engine::open(&root).expect("reopen");
        assert_eq!(
            text_rows(&engine, "SELECT count(*) FROM t"),
            vec![vec![Some("2".into())]]
        );
    }
}

// ---------------------------------------------------------------------------
// Staged (detached) ALTER symbol interning: a replicated leader
// killed during the gated prebuild must leave no dictionary entry
// behind; the symbols flush only at publish, in provisional order.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod staged_symbol_tests {
    use super::*;
    use crate::repl::record::AlterOp;
    use crate::types::{ColumnDef, ColumnType};

    #[test]
    fn staged_interner_never_touches_live_dict_until_flush() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open db");
        assert_eq!(db.intern_symbol("AAPL").expect("live intern"), 0);
        db.flush().expect("flush");

        let staged = Interner::staged(&db, db.symbol_count());
        assert_eq!(staged.intern("NEW1").expect("staged"), 1);
        assert_eq!(staged.intern("NEW2").expect("staged"), 2);
        assert_eq!(staged.intern("NEW1").expect("dedup"), 1);
        assert_eq!(staged.intern("AAPL").expect("live resolve"), 0);
        assert!(staged.intern("BAD\0SYM").is_err(), "NUL rejected");
        // Nothing reached the live dictionary or its file.
        assert_eq!(db.symbols(), ["AAPL"], "live dict untouched by staging");
        db.flush().expect("flush");
        assert_eq!(
            crate::symbol::parse_sym_bytes(&fs::read(dir.path().join("sym")).expect("read sym"))
                .expect("parse sym")
                .symbols,
            vec!["AAPL".to_string()],
            "sym file untouched by staging"
        );

        staged.flush_staged().expect("flush staged");
        assert_eq!(db.symbols(), ["AAPL", "NEW1", "NEW2"]);
        assert_eq!(db.resolve_symbol("NEW2"), Some(2));
        // Idempotent: a replayed flush resolves to the same ids.
        staged.flush_staged().expect("reflush staged");
        assert_eq!(db.symbols(), ["AAPL", "NEW1", "NEW2"]);
    }

    #[test]
    fn staged_flush_rejects_a_base_mismatch() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open db");
        assert_eq!(db.intern_symbol("A").expect("live intern"), 0);
        // Provisional base ahead of the live dictionary: the flush
        // would land the symbol on a different id than the baked
        // files reference — a loud error, never a silent remap.
        let staged = Interner::staged(&db, 5);
        assert_eq!(staged.intern("XN").expect("staged"), 5);
        assert!(
            matches!(staged.flush_staged(), Err(Error::CorruptLog(_))),
            "base mismatch must fail the flush"
        );
    }

    #[test]
    fn staged_marker_replay_flushes_without_the_original_ctx() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let db = Database::open(&root).expect("open db");
        assert_eq!(db.intern_symbol("A").expect("live intern"), 0);
        let gen = root.join("gen-000001");
        fs::create_dir_all(&gen).expect("gen dir");
        {
            let staged = Interner::staged(&db, db.symbol_count());
            assert_eq!(staged.intern("NEWDEF").expect("staged"), 1);
            write_alter_symbols_marker(&gen, &staged).expect("write marker");
        }
        // Simulated kill: the staging ctx is gone, nothing flushed.
        assert_eq!(db.symbols(), ["A"], "crash left no dictionary entry");

        let replay = Interner::staged(&db, db.symbol_count());
        let (base, symbols) = read_alter_symbols_marker(&gen.join(ALTER_SYMBOLS_FILE))
            .expect("read marker")
            .expect("marker present");
        assert_eq!(base, 1);
        assert_eq!(symbols, ["NEWDEF"]);
        replay.restore_staged(base, &symbols).expect("restore");
        replay.flush_staged().expect("flush after replay");
        assert_eq!(db.symbols(), ["A", "NEWDEF"]);
        assert_eq!(db.resolve_symbol("NEWDEF"), Some(1));
    }

    /// The kill-point property end to end at the fs level: a staged
    /// build that is abandoned (leader kill -9 after the prebuild,
    /// before any propose) leaves the live dictionary byte-identical,
    /// while its tmp generation references the provisional ids the
    /// marker names.
    #[test]
    fn abandoned_staged_build_leaves_live_dict_untouched() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
                 ('2026-12-11 11:00:00', 'B', 2)",
            )
            .expect("insert");
        let handle = engine.lookup_table("t").expect("handle");
        let db = match engine.backend() {
            Backend::Disk { db } => db,
            Backend::Mem { .. } => panic!("disk engine expected"),
        };
        let dict_before: Vec<String> = db.symbols();
        let base = dict_before.len();
        let ctx = AlterCtx {
            planner: &engine,
            dict: engine.symbol_snapshot(),
            interner: Interner::staged(db, base),
        };
        let mut final_schema = handle.schema().to_vec();
        final_schema.push(ColumnDef {
            name: "d".to_string(),
            ty: ColumnType::Symbol,
            id: 4,
            default: Some(ColumnDefault::Symbol("NEWDEF".to_string())),
            typmod: -1,
        });
        let spec = AlterSpec {
            txid: 777_001,
            table: "t".to_string(),
            expected_version: handle.schema_version(),
            final_schema: final_schema.clone(),
            final_cluster_by: None,
            ops: vec![AlterOp::AddColumn { id: 4 }],
            target_version: None,
        };
        let actions = classify(handle.schema(), &final_schema, &spec.ops);
        let using_plans = build_using_plans(&engine, handle.schema(), &spec.ops).expect("plans");
        let fill_plans = build_fill_plans(&engine, handle.schema(), &spec.ops).expect("plans");
        let partitions = scan_partitions(&root, "t");
        assert!(!partitions.is_empty(), "at least one partition");
        // Build against the populated partition (scan order may
        // surface an empty date dir first).
        let (date, part_root) = partitions
            .iter()
            .max_by_key(|(_, p)| {
                rows_in_storage(&resolve_storage_dir(p), handle.schema()).unwrap_or(0)
            })
            .expect("partition");
        let built = build_partition(
            &ctx,
            &spec,
            handle.table_id(),
            handle.schema(),
            &final_schema,
            &actions,
            &using_plans,
            &fill_plans,
            part_root,
            *date,
            Some(&handle),
        )
        .expect("build");
        // Abandoned build (kill before propose): live dict untouched.
        assert_eq!(
            db.symbols(),
            dict_before,
            "prebuild must not publish dictionary entries"
        );
        assert!(
            db.resolve_symbol("NEWDEF").is_none(),
            "new default symbol must not be live before publish"
        );
        // The tmp references the provisional id the marker records.
        let provisional = u32::try_from(base).expect("base fits u32");
        let col_bytes = fs::read(built.tmp.join("d")).expect("read baked column");
        assert_eq!(col_bytes.len(), 8, "two rows fill the default");
        assert_eq!(
            col_bytes,
            [provisional.to_le_bytes(), provisional.to_le_bytes()].concat(),
            "baked rows carry the provisional id (N=2 rows)"
        );
        let (mbase, msymbols) = read_alter_symbols_marker(&built.tmp.join(ALTER_SYMBOLS_FILE))
            .expect("read marker")
            .expect("marker present");
        assert_eq!(mbase, base);
        assert_eq!(msymbols, ["NEWDEF"]);
        // Publish-side flush lands the symbol on its provisional id.
        ctx.interner.flush_staged().expect("flush");
        assert_eq!(db.resolve_symbol("NEWDEF"), Some(provisional));
    }

    /// Standalone (non-replicated) engines keep live interning: the
    /// SQL path is unchanged end to end.
    #[test]
    fn standalone_alter_still_interns_live() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)")
            .expect("insert");
        engine
            .execute("ALTER TABLE t ADD COLUMN d SYMBOL DEFAULT 'SADEF' NOT NULL")
            .expect("alter");
        match engine.execute("SELECT d FROM t") {
            Ok(crate::QueryResult::Rows(rs)) => {
                assert_eq!(rs.to_text_rows(), vec![vec![Some("SADEF".into())]]);
            }
            other => panic!("unexpected result: {other:?}"),
        }
        let sym = crate::symbol::parse_sym_bytes(&fs::read(root.join("sym")).expect("read sym"))
            .expect("parse sym")
            .symbols;
        assert!(
            sym.iter().any(|s| s == "SADEF"),
            "standalone interns live: {sym:?}"
        );
    }

    /// The staged flush must be durable in the `sym` FILE, not only
    /// in the dictionary BufWriter: a kill after this ALTER applied
    /// (before any later flush) restarts from the file, and a
    /// symbol that exists only in the buffer is lost while the
    /// schema already carries the new version.
    #[test]
    fn staged_flush_is_durable_in_sym_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open db");
        assert_eq!(db.intern_symbol("A").expect("live intern"), 0);
        db.flush().expect("flush");
        let staged = Interner::staged(&db, db.symbol_count());
        assert_eq!(staged.intern("NEW1").expect("staged"), 1);
        staged.flush_staged().expect("flush staged");
        // No db.flush() here: flush_staged itself must have pushed
        // the buffered append to the OS (and fsynced it).
        assert_eq!(
            crate::symbol::parse_sym_bytes(&fs::read(dir.path().join("sym")).expect("read sym"))
                .expect("parse sym")
                .symbols,
            vec!["A".to_string(), "NEW1".to_string()],
            "staged flush must leave the sym file durable"
        );
    }

    /// Heal path: a restarted node whose dictionary file lacks the
    /// previous ALTER's staged symbol (in-memory flush lost to a
    /// kill; the ALTER record itself already applied, so it is
    /// never replayed) re-flushes it from the live generation's
    /// marker before the next ALTER takes its provisional base.
    #[test]
    fn live_generation_marker_heals_missing_staged_symbol() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)")
            .expect("insert");
        let db = match engine.backend() {
            Backend::Disk { db } => db,
            Backend::Mem { .. } => panic!("disk engine expected"),
        };
        let base = db.symbol_count();
        // Simulate the lost buffered flush: the live generation
        // carries the previous ALTER's marker, the dictionary
        // (in memory and in its file) does not have the symbol.
        let partitions = scan_partitions(&root, "t");
        assert!(!partitions.is_empty(), "at least one partition");
        for (_, part_root) in &partitions {
            let live = resolve_storage_dir(part_root);
            fs::write(
                live.join(ALTER_SYMBOLS_FILE),
                format!("base={base}\nHEALED\n"),
            )
            .expect("write marker");
        }
        assert!(db.resolve_symbol("HEALED").is_none(), "symbol lost");
        flush_live_generation_alter_symbols(&engine, "t").expect("heal flush");
        assert_eq!(
            db.resolve_symbol("HEALED"),
            Some(u32::try_from(base).unwrap())
        );
        let sym = crate::symbol::parse_sym_bytes(&fs::read(root.join("sym")).expect("read sym"))
            .expect("parse sym")
            .symbols;
        assert!(
            sym.iter().any(|s| s == "HEALED"),
            "healed symbol durable: {sym:?}"
        );
        // Idempotent: a second heal resolves to the same id.
        flush_live_generation_alter_symbols(&engine, "t").expect("heal again");
        assert_eq!(
            db.resolve_symbol("HEALED"),
            Some(u32::try_from(base).unwrap())
        );
    }

    /// Marker replay is per-marker independent: replaying two live
    /// generations whose markers carry different bases through ONE
    /// shared ctx must flush each marker against its own base (the
    /// shared staged ctx used to hard-error on the second base).
    /// A stale/foreign marker still fails loudly (see the tamper
    /// cases in the cluster harness): ids are verified, never remapped.
    #[test]
    fn marker_replay_is_independent_per_marker() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)")
            .expect("insert");
        let db = match engine.backend() {
            Backend::Disk { db } => db,
            Backend::Mem { .. } => panic!("disk engine expected"),
        };
        let base = db.symbol_count();
        // Two generations with markers of successive bases, as a
        // node killed mid-publish can legitimately hold (one
        // partition flipped by the later ALTER, the other still on
        // the earlier ALTER's generation).
        let gen_a = root.join("gen-marker-a");
        let gen_b = root.join("gen-marker-b");
        fs::create_dir_all(&gen_a).expect("gen a");
        fs::create_dir_all(&gen_b).expect("gen b");
        fs::write(
            gen_a.join(ALTER_SYMBOLS_FILE),
            format!("base={base}\nMARKER_A\n"),
        )
        .expect("marker a");
        fs::write(
            gen_b.join(ALTER_SYMBOLS_FILE),
            format!("base={}\nMARKER_B\n", base + 1),
        )
        .expect("marker b");
        let ctx = AlterCtx {
            planner: &engine,
            dict: engine.symbol_snapshot(),
            interner: Interner::staged(db, base),
        };
        flush_alter_symbols_from_gen(&ctx, &gen_a).expect("replay marker a");
        flush_alter_symbols_from_gen(&ctx, &gen_b).expect("replay marker b");
        assert_eq!(
            db.resolve_symbol("MARKER_A"),
            Some(u32::try_from(base).unwrap())
        );
        assert_eq!(
            db.resolve_symbol("MARKER_B"),
            Some(u32::try_from(base + 1).unwrap())
        );
        let sym = crate::symbol::parse_sym_bytes(&fs::read(root.join("sym")).expect("read sym"))
            .expect("parse sym")
            .symbols;
        assert!(
            sym.windows(2).any(|w| w == ["MARKER_A", "MARKER_B"]),
            "both durable: {sym:?}"
        );
        // 100 further successive marker pairs (bases base+2+2k and
        // base+3+2k), replayed through the same shared ctx: every
        // marker lands on its own base's ids, byte-identical order.
        for k in 0..100usize {
            let ga = root.join(format!("gen-loop-a-{k}"));
            let gb = root.join(format!("gen-loop-b-{k}"));
            fs::create_dir_all(&ga).expect("gen loop a");
            fs::create_dir_all(&gb).expect("gen loop b");
            fs::write(
                ga.join(ALTER_SYMBOLS_FILE),
                format!("base={}\nLOOP{k}A\n", base + 2 + 2 * k),
            )
            .expect("marker loop a");
            fs::write(
                gb.join(ALTER_SYMBOLS_FILE),
                format!("base={}\nLOOP{k}B\n", base + 3 + 2 * k),
            )
            .expect("marker loop b");
            flush_alter_symbols_from_gen(&ctx, &ga).expect("replay loop a");
            flush_alter_symbols_from_gen(&ctx, &gb).expect("replay loop b");
            assert_eq!(
                db.resolve_symbol(&format!("LOOP{k}A")),
                Some(u32::try_from(base + 2 + 2 * k).unwrap())
            );
            assert_eq!(
                db.resolve_symbol(&format!("LOOP{k}B")),
                Some(u32::try_from(base + 3 + 2 * k).unwrap())
            );
        }
        assert_eq!(db.symbol_count(), base + 202, "100 pairs flushed in order");
    }

    fn copy_dir_all(src: &Path, dst: &Path) {
        fs::create_dir_all(dst).expect("mkdir dst");
        for entry in fs::read_dir(src).expect("read_dir") {
            let entry = entry.expect("entry");
            let to = dst.join(entry.file_name());
            if entry.file_type().expect("type").is_dir() {
                copy_dir_all(&entry.path(), &to);
            } else {
                fs::copy(entry.path(), to).expect("copy file");
            }
        }
    }

    /// Idempotent-complete replay must finish a lagging partition:
    /// a kill between partition publishes leaves the catalog at the
    /// final version while one partition is still at the expected
    /// version. Replaying the ALTER record then has to publish that
    /// partition (schema + rows), not merely sweep generations —
    /// otherwise the NEXT alter fail-stops on the version mismatch
    /// and the node never converges.
    #[test]
    fn idempotent_replay_publishes_a_lagging_partition() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-01 10:00:00', 'A', 1), \
                 ('2026-12-02 10:00:00', 'B', 2)",
            )
            .expect("insert");
        let handle = engine.lookup_table("t").expect("handle");
        let expected_version = handle.schema_version();
        let partitions = scan_partitions(&root, "t");
        assert!(
            partitions.len() >= 2,
            "seeded partitions: {}",
            partitions.len()
        );
        let lagging_root = partitions.last().expect("partition").1.clone();
        // Snapshot the lagging partition at the expected version.
        let snap = dir.path().join("snap-lagging");
        copy_dir_all(&lagging_root, &snap);
        engine
            .execute("ALTER TABLE t ADD COLUMN d SYMBOL DEFAULT 'NEWDEF' NOT NULL")
            .expect("alter");
        let handle = engine.lookup_table("t").expect("handle after alter");
        let final_schema = handle.schema().to_vec();
        let new_col_id = final_schema.last().expect("new column").id;
        let final_cluster = handle.cluster_by().map(|s| s.to_string());
        // Rewind the lagging partition to its pre-ALTER state, as a
        // kill between the two partition publishes leaves it: the
        // catalog is at the final version, this partition is not.
        fs::remove_dir_all(&lagging_root).expect("remove lagging");
        copy_dir_all(&snap, &lagging_root);
        let before = read_schema_file_full(&lagging_root.join(".schema")).expect("schema");
        assert_eq!(before.version, expected_version);
        apply_alter_table_record(
            &engine,
            999_001,
            "t",
            expected_version,
            &final_schema,
            final_cluster.as_deref(),
            &[AlterOp::AddColumn { id: new_col_id }],
            1,
        )
        .expect("idempotent replay finishes the lagging partition");
        let after = read_schema_file_full(&lagging_root.join(".schema")).expect("schema");
        assert_eq!(
            after.version,
            expected_version + 1,
            "lagging partition published by the replay"
        );
        // Rows from both partitions read back with the new column.
        match engine.execute("SELECT d FROM t") {
            Ok(crate::QueryResult::Rows(rs)) => {
                let rows = rs.to_text_rows();
                assert_eq!(rows.len(), 2, "both rows visible: {rows:?}");
                assert!(
                    rows.iter().all(|r| r[0].as_deref() == Some("NEWDEF")),
                    "new column default everywhere: {rows:?}"
                );
            }
            other => panic!("unexpected result: {other:?}"),
        }
    }
}

#[cfg(test)]
mod writer_guard_alter_tests {
    use super::*;
    use crate::table::{
        arm_mid_append_pause_for, mid_append_pause_reached, release_mid_append_pause,
    };
    use std::sync::atomic::AtomicBool;
    use std::time::{Duration, Instant};

    struct ReleaseOnDrop;
    impl Drop for ReleaseOnDrop {
        fn drop(&mut self) {
            release_mid_append_pause();
        }
    }

    fn wait_mid_append_parked() {
        let deadline = Instant::now() + Duration::from_secs(15);
        while !mid_append_pause_reached() {
            assert!(Instant::now() < deadline, "mid-append pause never reached");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn assert_open<T>(rx: &std::sync::mpsc::Receiver<T>, what: &str) {
        let deadline = Instant::now() + Duration::from_millis(600);
        while Instant::now() < deadline {
            match rx.try_recv() {
                Ok(_) => {
                    panic!("{what} completed while append parked mid-append (#264 guard missing)")
                }
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    std::thread::sleep(Duration::from_millis(5))
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => panic!("{what} thread died"),
            }
        }
    }

    fn direct_table(root: &Path, name: &str) -> crate::Table {
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("n", ColumnType::Long).expect("n"),
        ];
        crate::table::Table::new(
            root.to_path_buf(),
            name.to_string(),
            schema,
            Arc::new(std::sync::Mutex::new(
                crate::SymbolDictionary::open(root).expect("dict"),
            )),
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
        )
    }

    /// Switch #5 (ALTER publish): a direct-handle append (the
    /// replication/stale-handle shape — it takes neither the commit
    /// lock nor the publish gate, and its writers cache is NOT the
    /// one `drop_disk_writers` flushes) is parked mid-append.
    /// The engine ALTER must block on the writer guard in
    /// `publish_partition`; after release the ALTER build includes
    /// the parked row. Pre-fix the ALTER flipped + deleted the old
    /// generation mid-append and the row was lost.
    #[test]
    fn writer_guard_alter_mid_append_no_row_loss() {
        let _serial = crate::table::writer_guard_test_serial();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let engine = Arc::new(crate::Engine::open(&root).expect("open"));
        engine
            .execute("CREATE TABLE wgalt (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO wgalt VALUES ('2026-12-11 10:00:00', 1), \
                 ('2026-12-11 11:00:00', 2)",
            )
            .expect("seed");
        let date = Date::new(2026, 12, 11).expect("date");
        let mut direct = direct_table(&root, "wgalt");
        arm_mid_append_pause_for("wgalt");
        let _release = ReleaseOnDrop;
        let (tx_append, rx_append) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let r = direct.append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![3]),
                    ColumnData::Long(vec![3]),
                ]),
            );
            // Flush before signalling: the ALTER build reads files.
            let r = r.and_then(|n| direct.flush_buffers().map(|()| n));
            let _ = tx_append.send(r);
        });
        wait_mid_append_parked();
        let (tx_alter, rx_alter) = std::sync::mpsc::channel();
        let engine2 = Arc::clone(&engine);
        std::thread::spawn(move || {
            let _ = tx_alter.send(engine2.execute("ALTER TABLE wgalt ADD COLUMN m LONG DEFAULT 7"));
        });
        assert_open(&rx_alter, "ALTER publisher");
        release_mid_append_pause();
        let appended = rx_append
            .recv_timeout(Duration::from_secs(20))
            .expect("append wedged (deadlock watchdog)")
            .expect("parked append");
        assert_eq!(appended, 1);
        let altered = rx_alter
            .recv_timeout(Duration::from_secs(20))
            .expect("ALTER wedged (deadlock watchdog)")
            .expect("ALTER must succeed");
        let _ = altered;
        // The direct handle bypasses the catalog visible-row
        // watermark (by design — it simulates a replication append),
        // so assert on the physical live generation: the parked row
        // must be in the ALTER-published files.
        let part_root = root.join("2026.12.11").join("wgalt");
        let storage = crate::partition::resolve_storage_dir(&part_root);
        let n_bytes = fs::read(storage.join("n")).expect("live n file");
        let ns: Vec<i64> = n_bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_le_bytes(*c))
            .collect();
        assert_eq!(ns, vec![1, 2, 3], "parked row must survive ALTER");
    }

    /// Switch #6 (ALTER rollback): `rollback_partition` flips
    /// `CURRENT` back and deletes generations the failed publish
    /// created. Parked mid-append on the restored generation, the
    /// rollback must block on the writer guard (pre-fix it flipped
    /// and deleted mid-append). After release the rollback completes,
    /// the new generation is gone and the parked row is in the
    /// restored generation.
    #[test]
    fn writer_guard_alter_rollback_mid_append() {
        let _serial = crate::table::writer_guard_test_serial();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = Date::new(2026, 12, 11).expect("date");
        let mut direct = direct_table(&root, "wgroll");
        direct
            .append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![1, 2]),
                    ColumnData::Long(vec![1, 2]),
                ]),
            )
            .expect("seed");
        direct.flush_buffers().expect("flush seed");
        let part_root = root.join("2026.12.11").join("wgroll");
        let gen1 = part_root.join("gen-000001");
        fs::create_dir_all(&gen1).expect("gen1");
        for col in ["ts", "n"] {
            fs::rename(part_root.join(col), gen1.join(col)).expect("move col");
        }
        crate::partition::flip_current(&part_root, "gen-000001").expect("flip1");
        // Failed-publish generation gen-000002 (copy of gen-000001).
        let gen2 = part_root.join("gen-000002");
        fs::create_dir_all(&gen2).expect("gen2");
        for col in ["ts", "n"] {
            fs::copy(gen1.join(col), gen2.join(col)).expect("copy col");
        }
        let snap = PartitionRollback {
            part_root: part_root.clone(),
            live_dir: gen1.clone(),
            schema: fs::read(part_root.join(".schema")).ok(),
            attrs: None,
            deleted_pointer: None,
            updated_pointer: None,
            layout: None,
            current: Some("gen-000001".to_string()),
            gens: vec![gen1.clone()],
            gidx: Vec::new(),
        };
        arm_mid_append_pause_for("wgroll");
        let _release = ReleaseOnDrop;
        let (tx_append, rx_append) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let r = direct.append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![3]),
                    ColumnData::Long(vec![3]),
                ]),
            );
            let r = r.and_then(|n| direct.flush_buffers().map(|()| n));
            let _ = tx_append.send(r);
        });
        wait_mid_append_parked();
        let (tx_rb, rx_rb) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx_rb.send(rollback_partition(&snap));
        });
        assert_open(&rx_rb, "ALTER rollback");
        release_mid_append_pause();
        let appended = rx_append
            .recv_timeout(Duration::from_secs(15))
            .expect("append wedged (deadlock watchdog)")
            .expect("parked append");
        assert_eq!(appended, 1);
        rx_rb
            .recv_timeout(Duration::from_secs(15))
            .expect("rollback wedged (deadlock watchdog)")
            .expect("rollback");
        assert!(!gen2.exists(), "failed-publish generation deleted");
        let ts_bytes = fs::read(gen1.join("ts")).expect("restored ts");
        let vals: Vec<i64> = ts_bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_le_bytes(*c))
            .collect();
        assert_eq!(vals, vec![1, 2, 3]);
    }
}

#[cfg(test)]
mod fill_constant_tests {
    use super::*;
    use crate::sql::expr::Expr;
    use crate::sql::value::Value;

    fn func(name: &str, args: Vec<Expr>) -> Expr {
        Expr::Function {
            name: name.to_string(),
            args,
            ty: crate::sql::value::SqlType::Timestamp,
        }
    }

    /// only statement-constant fills may take the
    /// evaluate-once path; generated/per-row expressions must not.
    #[test]
    fn fill_expr_statement_constant_classification() {
        let lit = Expr::Literal(Value::Timestamp(1_717_000_000_000_000_000));
        assert!(fill_expr_statement_constant(&lit));
        assert!(fill_expr_statement_constant(&func("now", vec![])));
        assert!(fill_expr_statement_constant(&func(
            "statement_timestamp",
            vec![]
        )));
        assert!(!fill_expr_statement_constant(&func("random", vec![])));
        assert!(!fill_expr_statement_constant(&func(
            "clock_timestamp",
            vec![]
        )));
        assert!(!fill_expr_statement_constant(&func(
            "nextval",
            vec![Expr::Literal(Value::Text("s".to_string())),]
        )));
        let col = Expr::Column {
            idx: 0,
            name: "x".to_string(),
            ty: crate::sql::value::SqlType::Timestamp,
        };
        assert!(!fill_expr_statement_constant(&col));
        // Volatile nested under a cast/arithmetic still disqualifies:
        // walkers that only peek at the top node would wrongly pass.
        let nested = Expr::Cast {
            expr: Box::new(func("random", vec![])),
            target: crate::sql::value::SqlType::Timestamp,
        };
        assert!(!fill_expr_statement_constant(&nested));
    }
}
