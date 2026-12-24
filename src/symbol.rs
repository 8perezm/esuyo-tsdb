//! The shared symbol dictionary: `<root>/sym`.
//!
//! The index of a symbol is its position (0-based) in the file. The file is
//! append-only: interning a new symbol appends one entry, interning a known
//! symbol returns the existing index without touching the file.
//!
//! On-disk format v2 (disk format v5, issue #214): a magic header followed
//! by length-prefixed entries (`u32` little-endian byte length + raw UTF-8
//! bytes), so a symbol may contain any character except NUL — including
//! `\n` and `\r`, like PostgreSQL `text`. The legacy format (one symbol per
//! line) is still read (dual-read); a writer open migrates it in place
//! crash-safely (write `sym.tmp`, fsync, rename over `sym`, fsync the
//! directory), preserving indexes. The magic header starts with `0xFF`,
//! which no valid legacy file can contain (legacy files are valid UTF-8),
//! so the formats can never be confused and an older binary fails loudly
//! (`read_to_string` rejects the header) instead of misreading a migrated
//! dictionary.
//!
//! On-disk format v3 (disk format v8, issue #390): the v2 framing gains
//! a per-entry CRC32C trailing each entry (`u32` LE over the entry's
//! length prefix + payload). The CRC rides inside the same append +
//! `flush` fsync that commits the entry, so there is no separate
//! checksum write that can lag or tear away from the data: a crash
//! mid-append leaves at most an incomplete final entry, which the
//! writer open truncates (WAL replay re-interns), exactly as a torn v2
//! tail. The power-loss variant of that tail — a zero-filled partial
//! sector appended after the last fsynced entry — is likewise
//! truncated: no valid entry is all zero bytes, so an all-zero
//! remainder after the last CRC-valid entry can only be the torn
//! sector (#408). A complete entry whose CRC does not match on any
//! non-zero byte is external damage — every reader (writer open, read-only open,
//! `admin verify-data`, backups) refuses it instead of trusting a
//! silently renamed symbol. Interning a repeat symbol touches no file
//! bytes and pays no CRC; only a genuinely new symbol pays one CRC
//! over its own (short) bytes, before the same fsync it already paid.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use crate::error::{Error, Result};
use crate::types::SYMBOL_NULL;

/// Symbols per chunk in the append-only shared dictionary arena.
const SYM_CHUNK: usize = 8192;

struct SharedState {
    map: HashMap<String, u32>,
    chunks: Vec<Arc<RwLock<Vec<Arc<str>>>>>,
    count: usize,
}

fn read_lock<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    match lock.read() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

fn write_lock<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    match lock.write() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

/// Append-only shared symbol arena used by both dictionary backends.
///
/// Strings live in fixed-size chunks of `Arc<str>`; interning appends to
/// the current chunk (creating a new chunk only when one fills), so
/// interning is O(new symbols) and a snapshot is O(1): the snapshot
/// shares this arena plus a length watermark, and reads beyond the
/// watermark are invisible to it. Existing strings are never mutated or
/// removed, and a chunk's `Arc<str>` allocations stay put for the life
/// of the arena, which is what makes borrowed `&str` reads safe.
pub struct SharedSymbols {
    state: RwLock<SharedState>,
}

impl std::fmt::Debug for SharedSymbols {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedSymbols")
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}

impl SharedSymbols {
    /// An empty arena.
    pub fn new() -> Self {
        SharedSymbols {
            state: RwLock::new(SharedState {
                map: HashMap::new(),
                chunks: Vec::new(),
                count: 0,
            }),
        }
    }

    /// Build an arena whose index space is exactly `symbols` (index =
    /// position; the string->index map keeps the first occurrence).
    pub fn from_list(symbols: &[String]) -> Self {
        let mut map: HashMap<String, u32> = HashMap::with_capacity(symbols.len());
        let mut chunks: Vec<Arc<RwLock<Vec<Arc<str>>>>> = Vec::new();
        for (i, s) in symbols.iter().enumerate() {
            if let Ok(idx) = u32::try_from(i) {
                map.entry(s.clone()).or_insert(idx);
            }
            let need_new = match chunks.last() {
                Some(c) => {
                    let items = read_lock(c);
                    items.len() >= SYM_CHUNK
                }
                None => true,
            };
            if need_new {
                chunks.push(Arc::new(RwLock::new(Vec::with_capacity(SYM_CHUNK))));
            }
            if let Some(c) = chunks.last() {
                let mut items = write_lock(c);
                items.push(Arc::from(s.as_str()));
            }
        }
        SharedSymbols {
            state: RwLock::new(SharedState {
                map,
                chunks,
                count: symbols.len(),
            }),
        }
    }

    /// Number of symbols (arena length, including any interned after a
    /// snapshot was taken).
    pub fn len(&self) -> usize {
        read_lock(&self.state).count
    }

    /// Whether the arena is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Intern `symbol`, returning its index (existing symbols keep
    /// theirs). O(1) amortised per new symbol. Only NUL is rejected
    /// (the PostgreSQL character-type rule); `\n`/`\r` are ordinary
    /// symbol characters since disk format v5.
    pub fn intern(&self, symbol: &str) -> Result<u32> {
        if symbol.contains('\0') {
            return Err(Error::InvalidSymbol(symbol.to_string()));
        }
        // Fast path (Phase 7b ingest): most interns are repeats hitting
        // an existing entry; resolve under a read lock first so the hot
        // loop never takes the exclusive write lock.
        if let Some(existing) = self.resolve(symbol) {
            return Ok(existing);
        }
        let mut state = write_lock(&self.state);
        if let Some(&existing) = state.map.get(symbol) {
            return Ok(existing);
        }
        let idx = u32::try_from(state.count).map_err(|_| {
            Error::InvalidSymbol("symbol dictionary exceeds u32 indexes".to_string())
        })?;
        let need_new = match state.chunks.last() {
            Some(c) => read_lock(c).len() >= SYM_CHUNK,
            None => true,
        };
        if need_new {
            state
                .chunks
                .push(Arc::new(RwLock::new(Vec::with_capacity(SYM_CHUNK))));
        }
        let chunk = match state.chunks.last() {
            Some(c) => Arc::clone(c),
            None => {
                return Err(Error::InvalidSymbol(
                    "symbol dictionary internal chunk error".to_string(),
                ))
            }
        };
        {
            let mut items = write_lock(&chunk);
            items.push(Arc::from(symbol));
        }
        state.map.insert(symbol.to_string(), idx);
        state.count += 1;
        Ok(idx)
    }

    /// Resolve `symbol` to its index over the whole arena.
    pub fn resolve(&self, symbol: &str) -> Option<u32> {
        read_lock(&self.state).map.get(symbol).copied()
    }

    /// Resolve `symbol` restricted to indexes `< len` (snapshot view).
    pub fn resolve_within(&self, symbol: &str, len: usize) -> Option<u32> {
        let idx = self.resolve(symbol)?;
        ((idx as usize) < len).then_some(idx)
    }

    /// Symbol string at `index`, restricted to `< len` (snapshot view).
    ///
    /// The returned reference borrows from `self`: the arena is
    /// append-only, chunk vectors only ever gain new `Arc<str>` entries
    /// (existing allocations never move), and every chunk stays alive as
    /// long as the arena does, so the string allocation outlives the
    /// borrow for exactly the lifetime of `&self`.
    pub fn get_str_within(&self, index: u32, len: usize) -> Option<&str> {
        if index as usize >= len {
            return None;
        }
        let chunk_no = index as usize / SYM_CHUNK;
        let offset = index as usize % SYM_CHUNK;
        let arc: Arc<str> = {
            let state = read_lock(&self.state);
            let chunk = state.chunks.get(chunk_no)?;
            let items = read_lock(chunk);
            Arc::clone(items.get(offset)?)
        };
        // SAFETY: `arc` is one of the (immutable, never-removed) entries
        // of a chunk owned by `self`; another `Arc<str>` to the same
        // allocation lives in that chunk for as long as `self` does, and
        // the pointee is never mutated. Dropping our clone therefore
        // cannot free the string while `&'a self` is outstanding.
        let ptr: *const str = &*arc;
        Some(unsafe { &*ptr })
    }

    /// Collect the first `len` symbols as owned strings.
    pub fn collect_within(&self, len: usize) -> Vec<String> {
        let mut out = Vec::with_capacity(len.min(self.len()));
        for i in 0..len {
            match u32::try_from(i)
                .ok()
                .and_then(|idx| self.get_str_within(idx, len))
            {
                Some(s) => out.push(s.to_string()),
                None => break,
            }
        }
        out
    }
}

impl Default for SharedSymbols {
    fn default() -> Self {
        Self::new()
    }
}

/// Magic header of the v2 (disk format v5) dictionary file: `0xFF` +
/// `ESUYO-SYM` + version byte `0x02` + NUL padding. The leading `0xFF`
/// cannot appear in a legacy (valid-UTF-8) dictionary file, so detection
/// is unambiguous; see the module docs.
pub(crate) const SYM_MAGIC: &[u8] = b"\xffESUYO-SYM\x02\x00";

/// Magic header of the v3 (disk format v8, issue #390) dictionary file:
/// like v2, but every entry carries a trailing CRC32C (see module docs).
pub(crate) const SYM_MAGIC_V3: &[u8] = b"\xffESUYO-SYM\x03\x00";

/// CRC32C over one v3 entry's length prefix + payload.
fn sym_entry_crc(len_bytes: &[u8; 4], payload: &[u8]) -> u32 {
    let mut h = crate::partition::Crc32cStream::new();
    h.update(len_bytes);
    h.update(payload);
    h.finish()
}

/// Staging name for the crash-safe legacy->v2 migration rename.
const SYM_TMP_NAME: &str = "sym.tmp";

/// Result of parsing a dictionary file in either format.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ParsedSymFile {
    /// Symbols in index order.
    pub symbols: Vec<String>,
    /// True when the file is a length-prefixed format (v2 or v3).
    pub new_format: bool,
    /// True only for the v3 format: every complete entry carries a
    /// CRC32C that `parse_sym_bytes` has verified (issue #390). Legacy
    /// line files and v2 files parse without checksum coverage; the
    /// writer open migrates both to v3.
    pub crc_protected: bool,
    /// Byte length of the complete prefix: for v2, everything up to the
    /// last complete entry (a torn tail beyond it is reported by
    /// `bytes.len() - complete_len`); for the legacy format, the whole
    /// file.
    pub complete_len: usize,
}

fn invalid_sym_data(msg: impl Into<String>) -> Error {
    Error::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        msg.into(),
    ))
}

/// Parse dictionary file bytes in either format. The legacy line format
/// is parsed exactly as the pre-v5 reader did (`str::lines()` semantics,
/// including a torn final line). The v2 format stops at the first torn
/// (incomplete length or payload) tail entry without error — callers
/// decide whether to truncate it — but invalid UTF-8 or a NUL byte in a
/// complete entry is an error, since interning can never produce either.
pub(crate) fn parse_sym_bytes(bytes: &[u8]) -> Result<ParsedSymFile> {
    if bytes.starts_with(SYM_MAGIC_V3) {
        // v3: per-entry CRC32C. An entry that ends before its CRC is a
        // torn tail (stop, reported via `complete_len`); a complete
        // entry with a wrong CRC is external damage — never a torn
        // append, because the append writes correct bytes in order and
        // a crash can only shorten the tail.
        let mut symbols = Vec::new();
        let mut offset = SYM_MAGIC_V3.len();
        while offset < bytes.len() {
            let remaining = &bytes[offset..];
            if remaining.len() < 8 {
                // Torn tail: too short to hold even an empty entry's
                // length + CRC (a 4-byte zero sector tail included).
                break;
            }
            let len_bytes: [u8; 4] = remaining[..4].try_into().unwrap();
            let len = u32::from_le_bytes(len_bytes) as usize;
            if len > remaining.len() - 8 {
                break;
            }
            let raw = &remaining[4..4 + len];
            let stored = u32::from_le_bytes(remaining[4 + len..8 + len].try_into().unwrap());
            let computed = sym_entry_crc(&len_bytes, raw);
            if computed != stored && remaining.iter().all(|&b| b == 0) {
                // Zero-filled partial-sector tail beyond the last valid
                // entry (#408): power loss can leave a zeroed sector
                // appended after the last fsynced entry. No writer
                // entry is all zero bytes (an empty symbol's CRC is
                // 48674bc7, never 0), so an all-zero remainder can
                // only be that torn tail — stop here and let writer
                // recovery truncate it, exactly like an incomplete
                // final entry. A CRC mismatch on any non-zero byte is
                // committed-prefix corruption and stays a hard error
                // below. (Scanning the remainder only on mismatch
                // keeps the parse O(n) on healthy files.)
                break;
            }
            if computed != stored {
                return Err(invalid_sym_data(format!(
                    "symbol dictionary `sym` entry {} CRC mismatch (recorded {stored:08x}, \
                     computed {computed:08x} over {} payload bytes): the dictionary was \
                     altered after the entry was written",
                    symbols.len(),
                    len
                )));
            }
            let symbol = std::str::from_utf8(raw)
                .map_err(|_| invalid_sym_data("symbol dictionary entry is not valid UTF-8"))?;
            if symbol.contains('\0') {
                return Err(invalid_sym_data(
                    "symbol dictionary entry contains a NUL byte",
                ));
            }
            symbols.push(symbol.to_string());
            offset += 8 + len;
        }
        return Ok(ParsedSymFile {
            symbols,
            new_format: true,
            crc_protected: true,
            complete_len: offset,
        });
    }
    if bytes.starts_with(SYM_MAGIC) {
        let mut symbols = Vec::new();
        let mut offset = SYM_MAGIC.len();
        while offset < bytes.len() {
            let remaining = &bytes[offset..];
            if remaining.len() < 4 {
                break;
            }
            let len = u32::from_le_bytes(remaining[..4].try_into().unwrap()) as usize;
            if len > remaining.len() - 4 {
                break;
            }
            let raw = &remaining[4..4 + len];
            let symbol = std::str::from_utf8(raw)
                .map_err(|_| invalid_sym_data("symbol dictionary entry is not valid UTF-8"))?;
            if symbol.contains('\0') {
                return Err(invalid_sym_data(
                    "symbol dictionary entry contains a NUL byte",
                ));
            }
            symbols.push(symbol.to_string());
            offset += 4 + len;
        }
        return Ok(ParsedSymFile {
            symbols,
            new_format: true,
            crc_protected: false,
            complete_len: offset,
        });
    }
    let content = std::str::from_utf8(bytes)
        .map_err(|_| invalid_sym_data("symbol dictionary `sym` is not valid UTF-8"))?;
    Ok(ParsedSymFile {
        symbols: content.lines().map(|l| l.to_string()).collect(),
        new_format: false,
        crc_protected: false,
        complete_len: bytes.len(),
    })
}

/// Whether `bytes` carry a length-prefixed magic header (v2 or v3).
pub(crate) fn sym_is_new_format(bytes: &[u8]) -> bool {
    bytes.starts_with(SYM_MAGIC) || bytes.starts_with(SYM_MAGIC_V3)
}

/// Whether `bytes` carry the v3 per-entry-CRC magic header (#390).
pub(crate) fn sym_is_crc_format(bytes: &[u8]) -> bool {
    bytes.starts_with(SYM_MAGIC_V3)
}

/// Write `symbols` as a complete v3 dictionary file to `sym.tmp` beside
/// the dictionary, fsync it, rename it over `sym`, and fsync the
/// directory. The rename is the single atomic commit point: before it
/// the old file is untouched, after it the new file is complete. Used
/// to migrate both the legacy line format and the CRC-less v2 format
/// to v3 (issue #390; indexes preserved).
fn migrate_sym_file(root: &Path, symbols: &[String]) -> Result<()> {
    let tmp_path = root.join(SYM_TMP_NAME);
    let final_path = root.join("sym");
    {
        let mut tmp = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(&tmp_path)?;
        tmp.write_all(SYM_MAGIC_V3)?;
        for symbol in symbols {
            let len = u32::try_from(symbol.len())
                .map_err(|_| Error::InvalidSymbol("symbol exceeds u32 length".to_string()))?;
            let len_bytes = len.to_le_bytes();
            tmp.write_all(&len_bytes)?;
            tmp.write_all(symbol.as_bytes())?;
            tmp.write_all(&sym_entry_crc(&len_bytes, symbol.as_bytes()).to_le_bytes())?;
        }
        tmp.flush()?;
        tmp.sync_all()?;
    }
    if let Err(e) = fs::rename(&tmp_path, &final_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(Error::Io(e));
    }
    if !root.as_os_str().is_empty() {
        crate::partition::sync_dir(root)?;
    }
    Ok(())
}

/// Append-only symbol dictionary backed by `<root>/sym`.
#[derive(Debug)]
pub struct SymbolDictionary {
    path: PathBuf,
    symbols: Vec<String>,
    shared: Arc<SharedSymbols>,
    writer: Option<BufWriter<File>>,
    /// True when symbols were interned since the last successful
    /// `flush` (Phase 7b: `flush` is called after every disk append, so
    /// an unchanged dictionary must not pay an fsync per append).
    dirty: bool,
}

// Test-only fault injection for the dictionary fsync: one-shot,
// thread-local like the column-write hook, so a test can simulate
// ENOSPC at the symbol-dictionary commit point.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static SYMBOL_FLUSH_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Arm/disarm the symbol-dictionary flush fault on the calling thread:
/// the next `SymbolDictionary::flush` with pending symbols fails with a
/// simulated disk-full (`ENOSPC`) error and then auto-disarms. Pass
/// `false` to disarm explicitly. Test/fault-inject only.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_symbol_flush_fault(on: bool) {
    SYMBOL_FLUSH_FAULT.with(|c| c.set(on));
}

#[cfg(any(test, feature = "fault-inject"))]
fn symbol_flush_fault_check() -> Result<()> {
    if SYMBOL_FLUSH_FAULT.with(|c| c.replace(false)) {
        return Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "injected symbol dictionary flush failure (simulated ENOSPC)",
        )));
    }
    Ok(())
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn symbol_flush_fault_check() -> Result<()> {
    Ok(())
}

/// Report from [`recover_dictionary_file`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SymRecoveryReport {
    /// Bytes dropped from a torn final line (0 when the file was clean).
    pub bytes_dropped: usize,
    /// Complete symbols remaining after recovery.
    pub symbols: usize,
}

/// Recover the symbol dictionary file at `<root>/sym` from a torn final
/// entry: in the v2 format a trailing incomplete length/payload is a torn
/// append and is truncated away (the write that produced it is replayed
/// from the WAL on a replicated node); in the legacy line format a final
/// line with no trailing newline is treated the same way. A clean file
/// (complete entries, or legacy lines ending in `\n`) is left untouched.
/// Recovery never migrates formats; [`SymbolDictionary::open`] does that.
pub fn recover_dictionary_file(root: &Path) -> Result<SymRecoveryReport> {
    let path = root.join("sym");
    if !path.exists() {
        return Ok(SymRecoveryReport {
            bytes_dropped: 0,
            symbols: 0,
        });
    }
    let bytes = fs::read(&path)?;
    if sym_is_new_format(&bytes) {
        // `parse_sym_bytes` stops at the torn tail; a corrupt complete
        // entry (bad UTF-8 / NUL) cannot be a torn append, so surface it.
        let parsed = parse_sym_bytes(&bytes)?;
        let dropped = bytes.len() - parsed.complete_len;
        if dropped > 0 {
            let file = OpenOptions::new().write(true).open(&path)?;
            file.set_len(parsed.complete_len as u64)?;
            file.sync_all()?;
        }
        return Ok(SymRecoveryReport {
            bytes_dropped: dropped,
            symbols: parsed.symbols.len(),
        });
    }
    if bytes.is_empty() || bytes.last() == Some(&b'\n') {
        let symbols = bytes.iter().filter(|&&b| b == b'\n').count();
        return Ok(SymRecoveryReport {
            bytes_dropped: 0,
            symbols,
        });
    }
    let keep = match bytes.iter().rposition(|&b| b == b'\n') {
        Some(pos) => pos + 1,
        None => 0,
    };
    let dropped = bytes.len() - keep;
    let file = OpenOptions::new().write(true).open(&path)?;
    file.set_len(keep as u64)?;
    file.sync_all()?;
    let symbols = bytes[..keep].iter().filter(|&&b| b == b'\n').count();
    Ok(SymRecoveryReport {
        bytes_dropped: dropped,
        symbols,
    })
}

impl SymbolDictionary {
    /// Open (or create) the dictionary stored in `<root>/sym`.
    ///
    /// A torn final entry is truncated first; see
    /// [`recover_dictionary_file`]. A legacy line-format file is migrated
    /// in place to the v2 format (crash-safe tmp+rename, indexes
    /// preserved) before the append writer opens, so the writer only ever
    /// appends v2 entries.
    pub fn open(root: &Path) -> Result<Self> {
        let _ = recover_dictionary_file(root)?;
        // A stale staging file from a migration interrupted before its
        // rename holds nothing the live `sym` needs; drop it so it is
        // never carried into a backup/snapshot.
        let _ = fs::remove_file(root.join(SYM_TMP_NAME));
        let path = root.join("sym");
        let mut symbols = Vec::new();
        if path.exists() {
            // #426: a `sym` file left unproven by an earlier failed
            // creation sync in this process must be re-synced on
            // retry, not trusted because it now exists. No rollback
            // here: the file pre-dates this attempt, and a failed
            // re-sync leaves the mark for the next retry.
            if crate::partition::entry_unproven(&path) && !root.as_os_str().is_empty() {
                crate::partition::prove_entry_unit(&path, &[root.to_path_buf()], || {})?;
            }
            let parsed = parse_sym_bytes(&fs::read(&path)?)?;
            symbols = parsed.symbols;
            if !parsed.crc_protected {
                migrate_sym_file(root, &symbols)?;
            }
        } else {
            // #430: register BEFORE writing, so a failure inside
            // `fs::write` after the file was created (the reviewer
            // noted this window) — like a failed root sync — leaves
            // the file unproven instead of trusted on retry.
            crate::partition::mark_entry_unproven(&path);
            if let Err(e) = fs::write(&path, SYM_MAGIC_V3) {
                let _ = fs::remove_file(&path);
                return Err(e.into());
            }
            // F-09: journal the new dictionary file's entry once,
            // at creation (per-append ordering already fsyncs the
            // dictionary before column writes that reference it).
            if !root.as_os_str().is_empty() {
                crate::partition::prove_entry_unit(&path, &[root.to_path_buf()], || {
                    let _ = fs::remove_file(&path);
                })?;
            } else {
                crate::partition::clear_entry_unproven(&path);
            }
        }
        let shared = Arc::new(SharedSymbols::from_list(&symbols));
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        Ok(SymbolDictionary {
            path,
            symbols,
            shared,
            writer: Some(BufWriter::with_capacity(8192, file)),
            dirty: false,
        })
    }

    /// Open the dictionary read-only: reads `<root>/sym` without
    /// truncating a torn final line, creating the file, or holding an
    /// append writer. Used when another process holds the data
    /// directory's writer lock (see `Database::open`): the read-only
    /// opener must modify nothing. Interning a *new* symbol has no
    /// writer to buffer to (the arena still grows in memory), so
    /// callers gate new-symbol interning on read-only databases.
    pub fn open_read_only(root: &Path) -> Result<Self> {
        let path = root.join("sym");
        let mut symbols = Vec::new();
        if path.exists() {
            // Dual-read: a legacy file is parsed as lines and left
            // untouched (never migrated); a v2 file stops at any torn
            // tail entry.
            symbols = parse_sym_bytes(&fs::read(&path)?)?.symbols;
        }
        let shared = Arc::new(SharedSymbols::from_list(&symbols));
        Ok(SymbolDictionary {
            path,
            symbols,
            shared,
            writer: None,
            dirty: false,
        })
    }

    /// The shared append-only arena backing O(1) query snapshots.
    pub fn shared(&self) -> Arc<SharedSymbols> {
        Arc::clone(&self.shared)
    }

    /// Path of the backing `sym` file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Number of symbols in the dictionary.
    pub fn len(&self) -> usize {
        self.symbols.len()
    }

    /// Whether the dictionary is empty.
    pub fn is_empty(&self) -> bool {
        self.symbols.is_empty()
    }

    /// All symbols, in index order.
    pub fn symbols(&self) -> &[String] {
        &self.symbols
    }

    /// Resolve an index to its symbol string.
    pub fn get(&self, index: u32) -> Option<&str> {
        if index == SYMBOL_NULL {
            return None;
        }
        self.symbols.get(index as usize).map(String::as_str)
    }

    /// Resolve a symbol string to its index, if it has been interned.
    pub fn resolve(&self, symbol: &str) -> Option<u32> {
        self.shared.resolve(symbol)
    }

    /// Return the index for `symbol`, appending it to the dictionary if new.
    ///
    /// Only NUL is rejected ([`Error::InvalidSymbol`], the PostgreSQL
    /// character-type rule); `\n`/`\r` are ordinary characters since disk
    /// format v5. The append is buffered; call [`SymbolDictionary::flush`]
    /// (or drop the dictionary/database) to make it durable.
    pub fn intern(&mut self, symbol: &str) -> Result<u32> {
        if symbol.contains('\0') {
            return Err(Error::InvalidSymbol(symbol.to_string()));
        }
        if let Some(existing) = self.shared.resolve(symbol) {
            return Ok(existing);
        }
        if let Some(writer) = self.writer.as_mut() {
            let len = u32::try_from(symbol.len()).map_err(|_| {
                Error::InvalidSymbol("symbol dictionary exceeds u32 indexes".to_string())
            })?;
            let len_bytes = len.to_le_bytes();
            writer.write_all(&len_bytes)?;
            writer.write_all(symbol.as_bytes())?;
            writer.write_all(&sym_entry_crc(&len_bytes, symbol.as_bytes()).to_le_bytes())?;
        }
        let idx = self.shared.intern(symbol)?;
        if idx as usize == self.symbols.len() {
            self.symbols.push(symbol.to_string());
        }
        self.dirty = true;
        Ok(idx)
    }

    /// Flush buffered appends and fsync the `sym` file. When no symbol
    /// was interned since the last flush this is a no-op (Phase 7b
    /// small-write path: appends call this unconditionally).
    pub fn flush(&mut self) -> Result<()> {
        if !self.dirty {
            return Ok(());
        }
        // Disk-full at the dictionary commit point must fail the
        // append that introduced the symbol; `dirty` stays set so the
        // buffered append is retried by the next flush.
        symbol_flush_fault_check()?;
        if let Some(writer) = self.writer.as_mut() {
            writer.flush()?;
            writer.get_mut().sync_all()?;
            crate::note_insert_fsync();
        }
        self.dirty = false;
        Ok(())
    }

    /// Flush and close the append writer, releasing the file handle.
    /// Used before a snapshot install renames the database root (an open
    /// handle would block the rename on Windows). Interning after this
    /// still resolves known symbols; new symbols are then only added to
    /// the in-memory arena until [`SymbolDictionary::reload_from_disk`]
    /// reopens the writer — callers must not intern in between.
    pub fn close_writer(&mut self) -> Result<()> {
        if let Some(mut writer) = self.writer.take() {
            writer.flush()?;
            writer.get_mut().sync_all()?;
            self.dirty = false;
        }
        Ok(())
    }

    /// Re-read the dictionary from `<root>/sym` (recovering a torn final
    /// entry, and migrating a legacy-format file before appending resumes),
    /// replacing the in-memory state and the shared arena, and reopen the
    /// append writer. Used after a snapshot install swapped the root
    /// directory's contents. Existing query snapshots keep their own
    /// reference to the previous arena, as designed.
    pub fn reload_from_disk(&mut self) -> Result<()> {
        self.close_writer()?;
        let root = self.path.parent().unwrap_or(Path::new(""));
        let _ = recover_dictionary_file(root)?;
        let mut symbols = Vec::new();
        if self.path.exists() {
            let parsed = parse_sym_bytes(&fs::read(&self.path)?)?;
            symbols = parsed.symbols;
            if !parsed.crc_protected {
                migrate_sym_file(root, &symbols)?;
            }
        } else {
            fs::write(&self.path, SYM_MAGIC_V3)?;
        }
        self.symbols = symbols.clone();
        self.shared = Arc::new(SharedSymbols::from_list(&symbols));
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        self.writer = Some(BufWriter::with_capacity(8192, file));
        self.dirty = false;
        Ok(())
    }

    /// Check that `index` is the null sentinel or a currently known symbol.
    pub(crate) fn validate_index(&self, index: u32) -> Result<()> {
        if index == SYMBOL_NULL || (index as usize) < self.symbols.len() {
            Ok(())
        } else {
            Err(Error::SymbolIndexOutOfRange(index))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Issue #430 (table test): creating `sym` has 1 sync step
    /// (sync the root after the write). The fault there must fail
    /// the open, leave the file absent or registered unproven,
    /// fail again on an armed retry, and succeed once disarmed.
    #[test]
    fn sym_open_fails_at_every_sync_step_and_retry_resyncs() {
        let mut cases = 0u32;
        for step in 0..1u64 {
            cases += 1;
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path();
            let path = root.join("sym");
            crate::partition::arm_sync_dir_fault_on_call(step);
            let res = SymbolDictionary::open(root);
            crate::partition::disarm_sync_dir_faults();
            assert!(res.is_err(), "step {step}: first open must fail");
            assert!(
                !path.exists() || crate::partition::entry_unproven(&path),
                "step {step}: sym file exists but is not registered unproven"
            );
            crate::partition::arm_sync_dir_fault_on_call(step);
            let res2 = SymbolDictionary::open(root);
            crate::partition::disarm_sync_dir_faults();
            assert!(res2.is_err(), "step {step}: armed retry must fail");
            drop(SymbolDictionary::open(root).expect("clean retry"));
            assert!(path.exists(), "step {step}: sym after clean retry");
            assert!(
                !crate::partition::entry_unproven(&path),
                "step {step}: sym still unproven after clean retry"
            );
        }
        eprintln!("sym_open step cases examined: N={cases}");
        assert_eq!(cases, 1);
    }

    #[test]
    fn intern_dedups_and_persists() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        {
            let mut dict = SymbolDictionary::open(root).expect("open");
            assert_eq!(dict.intern("AAPL").expect("intern"), 0);
            assert_eq!(dict.intern("MSFT").expect("intern"), 1);
            assert_eq!(dict.intern("AAPL").expect("dedup"), 0);
            assert_eq!(dict.len(), 2);
            // Multi-line and CR-bearing symbols are ordinary values
            // since disk format v5; only NUL is rejected (issue #214).
            assert_eq!(dict.intern("line1\nline2").expect("newline"), 2);
            assert_eq!(dict.intern("a\rb").expect("cr"), 3);
            assert_eq!(dict.intern("line1\nline2").expect("dedup nl"), 2);
            assert!(dict.intern("BAD\0SYM").is_err(), "NUL rejected");
            assert_eq!(dict.get(0), Some("AAPL"));
            assert_eq!(dict.get(SYMBOL_NULL), None);
            assert_eq!(dict.resolve("MSFT"), Some(1));
            assert_eq!(dict.get(2), Some("line1\nline2"));
            dict.flush().expect("flush");
        }
        let dict = SymbolDictionary::open(root).expect("reopen");
        assert_eq!(dict.symbols(), ["AAPL", "MSFT", "line1\nline2", "a\rb"]);
        assert_eq!(dict.resolve("AAPL"), Some(0));
        // On disk: v2 magic + length-prefixed entries.
        let on_disk = fs::read(root.join("sym")).expect("read sym");
        let parsed = parse_sym_bytes(&on_disk).expect("parse sym");
        assert!(parsed.new_format);
        assert!(parsed.crc_protected, "writer file must be CRC-protected v3");
        assert_eq!(parsed.symbols, dict.symbols());
        assert_eq!(parsed.complete_len, on_disk.len());
    }

    #[test]
    fn legacy_line_file_migrates_preserving_indexes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        // Backslash sequences that an escaping format would corrupt must
        // survive the length-prefixed migration byte-identically.
        fs::write(root.join("sym"), "AAPL\nC:\\new\tpath\n\nMSFT\n").expect("legacy sym");
        {
            let mut dict = SymbolDictionary::open(root).expect("open migrates");
            assert_eq!(dict.symbols(), ["AAPL", "C:\\new\tpath", "", "MSFT"]);
            assert_eq!(dict.resolve("C:\\new\tpath"), Some(1));
            assert_eq!(dict.resolve(""), Some(2));
            let on_disk = fs::read(root.join("sym")).expect("read migrated");
            assert!(sym_is_new_format(&on_disk), "file migrated to v2");
            assert_eq!(dict.intern("multi\nline").expect("intern"), 4);
            dict.flush().expect("flush");
        }
        let dict = SymbolDictionary::open(root).expect("reopen");
        assert_eq!(
            dict.symbols(),
            ["AAPL", "C:\\new\tpath", "", "MSFT", "multi\nline"]
        );
        assert!(!root.join(SYM_TMP_NAME).exists(), "no staging file left");
    }

    #[test]
    fn legacy_read_only_open_does_not_migrate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        fs::write(root.join("sym"), "AAPL\nMSFT\n").expect("legacy sym");
        let dict = SymbolDictionary::open_read_only(root).expect("read-only open");
        assert_eq!(dict.symbols(), ["AAPL", "MSFT"]);
        assert_eq!(
            fs::read_to_string(root.join("sym")).expect("legacy bytes intact"),
            "AAPL\nMSFT\n"
        );
    }

    #[test]
    fn torn_v2_tail_is_truncated_on_writer_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        {
            let mut dict = SymbolDictionary::open(root).expect("open");
            dict.intern("AAPL").expect("intern");
            dict.intern("MSFT").expect("intern");
            dict.flush().expect("flush");
        }
        // Simulate a torn append: a length prefix claiming more payload
        // than the file holds.
        {
            use std::io::Write as _;
            let mut f = OpenOptions::new()
                .append(true)
                .open(root.join("sym"))
                .expect("append torn");
            f.write_all(&999u32.to_le_bytes()).expect("write torn len");
            f.write_all(b"partial").expect("write torn payload");
        }
        let dict = SymbolDictionary::open(root).expect("reopen recovers");
        assert_eq!(dict.symbols(), ["AAPL", "MSFT"]);
        let on_disk = fs::read(root.join("sym")).expect("read sym");
        let parsed = parse_sym_bytes(&on_disk).expect("parse recovered");
        assert_eq!(parsed.complete_len, on_disk.len(), "torn tail truncated");
    }

    /// Issue #390 negative-control shape: a same-length flip inside a
    /// symbol payload (still valid UTF-8, still a complete entry) must
    /// be refused on open, not silently trusted as a renamed symbol.
    /// Uses only the pre-#390 public surface (open/intern/flush + raw
    /// file bytes) so the same test fails on the base tree.
    #[test]
    fn flipped_symbol_byte_is_refused_on_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        {
            let mut dict = SymbolDictionary::open(root).expect("open");
            dict.intern("AAPL").expect("intern");
            dict.intern("MSFT").expect("intern");
            dict.flush().expect("flush");
        }
        let mut bytes = fs::read(root.join("sym")).expect("read sym");
        let at = bytes
            .windows(4)
            .position(|w| w == b"AAPL")
            .expect("AAPL payload present");
        bytes[at] = b'@';
        fs::write(root.join("sym"), &bytes).expect("write flipped");
        let err = SymbolDictionary::open(root)
            .expect_err("flipped dictionary entry must be refused on open");
        assert!(
            err.to_string().contains("CRC"),
            "refusal must name the CRC mismatch: {err}"
        );
        // Read-only open refuses too (verify/backup paths use it).
        assert!(
            SymbolDictionary::open_read_only(root).is_err(),
            "read-only open must refuse a CRC-damaged dictionary"
        );
    }

    /// The crash window (#390): a kill mid-append can only shorten the
    /// final entry (incomplete length/payload/CRC). Recovery truncates
    /// it and the dictionary opens healthy with the committed prefix.
    #[test]
    fn torn_final_entry_crc_tail_is_truncated_on_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        {
            let mut dict = SymbolDictionary::open(root).expect("open");
            dict.intern("AAPL").expect("intern");
            dict.flush().expect("flush");
        }
        // Append a partial entry: full length prefix, half the payload,
        // no CRC — the shape of a crash during the append flush.
        {
            use std::io::Write as _;
            let mut f = OpenOptions::new()
                .append(true)
                .open(root.join("sym"))
                .expect("append torn");
            f.write_all(&4u32.to_le_bytes()).expect("len");
            f.write_all(b"NE").expect("partial payload");
        }
        let mut dict = SymbolDictionary::open(root).expect("reopen recovers");
        assert_eq!(dict.symbols(), ["AAPL"]);
        dict.intern("MSFT").expect("intern after recovery");
        dict.flush().expect("flush after recovery");
        drop(dict);
        let dict = SymbolDictionary::open(root).expect("reopen after recovery append");
        assert_eq!(dict.symbols(), ["AAPL", "MSFT"]);
    }

    /// Issue #408: a zero-filled partial-sector tail appended after
    /// the last committed entry (power-loss shape) must truncate like
    /// any torn tail — on the round-1 code every length ≥ 8 refused
    /// with a CRC mismatch on a phantom zero entry. Old-API only, so
    /// the same test fails on the round-1 tree.
    #[test]
    fn zero_filled_sector_tail_is_truncated_on_open() {
        for zeros in [4usize, 8, 32] {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path();
            {
                let mut dict = SymbolDictionary::open(root).expect("open");
                dict.intern("AAPL").expect("intern");
                dict.intern("MSFT").expect("intern");
                dict.flush().expect("flush");
            }
            let committed_len = fs::read(root.join("sym")).expect("read sym").len();
            {
                use std::io::Write as _;
                let mut f = OpenOptions::new()
                    .append(true)
                    .open(root.join("sym"))
                    .expect("append zeros");
                f.write_all(&vec![0u8; zeros]).expect("write zeros");
            }
            // Read-only open sees exactly the committed prefix.
            let ro = SymbolDictionary::open_read_only(root).expect("read-only open");
            assert_eq!(ro.symbols(), ["AAPL", "MSFT"], "zeros={zeros}");
            drop(ro);
            // Writer open truncates the tail back to the committed prefix.
            let dict = SymbolDictionary::open(root).expect("writer open truncates");
            assert_eq!(dict.symbols(), ["AAPL", "MSFT"], "zeros={zeros}");
            drop(dict);
            assert_eq!(
                fs::read(root.join("sym")).expect("read truncated").len(),
                committed_len,
                "zeros={zeros}: tail truncated to committed prefix"
            );
        }
        // Zero tail after a further committed entry (reviewer case C shape).
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        {
            let mut dict = SymbolDictionary::open(root).expect("open");
            dict.intern("AAPL").expect("intern");
            dict.intern("MSFT").expect("intern");
            dict.intern("GOOG").expect("intern");
            dict.flush().expect("flush");
        }
        {
            use std::io::Write as _;
            let mut f = OpenOptions::new()
                .append(true)
                .open(root.join("sym"))
                .expect("append zeros");
            f.write_all(&[0u8; 8]).expect("write zeros");
        }
        let dict = SymbolDictionary::open(root).expect("writer open");
        assert_eq!(dict.symbols(), ["AAPL", "MSFT", "GOOG"]);
    }

    /// The other half of #408's rule: corruption *inside* the
    /// committed prefix — including a same-length flip in the LAST
    /// committed entry, and a garbage complete-looking tail entry —
    /// is still refused everywhere. Only the all-zero remainder
    /// beyond the last valid entry is a torn tail.
    #[test]
    fn flipped_last_entry_and_garbage_tail_still_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        {
            let mut dict = SymbolDictionary::open(root).expect("open");
            dict.intern("AAPL").expect("intern");
            dict.intern("MSFT").expect("intern");
            dict.flush().expect("flush");
        }
        let good = fs::read(root.join("sym")).expect("read sym");
        // Flip a payload byte of the LAST committed entry (MSFT -> @SFT).
        let mut bytes = good.clone();
        let at = bytes
            .windows(4)
            .rposition(|w| w == b"MSFT")
            .expect("MSFT payload");
        bytes[at] = b'@';
        fs::write(root.join("sym"), &bytes).expect("write flip");
        assert!(
            SymbolDictionary::open(root).is_err(),
            "flipped last committed entry must be refused"
        );
        assert!(
            SymbolDictionary::open_read_only(root).is_err(),
            "read-only open must refuse a flipped committed entry"
        );
        // Garbage complete-looking tail (len=2, "XX", crc=0): non-zero
        // bytes, bad CRC — indistinguishable from a flipped committed
        // final entry, so refused rather than truncated.
        let mut tail = good.clone();
        tail.extend_from_slice(&2u32.to_le_bytes());
        tail.extend_from_slice(b"XX");
        tail.extend_from_slice(&0u32.to_le_bytes());
        fs::write(root.join("sym"), &tail).expect("write garbage tail");
        assert!(
            SymbolDictionary::open(root).is_err(),
            "garbage complete-looking tail must be refused"
        );
    }

    #[test]
    fn empty_and_missing_files_open_as_empty_v2() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        fs::write(root.join("sym"), "").expect("empty legacy");
        let dict = SymbolDictionary::open(root).expect("open empty legacy");
        assert_eq!(dict.len(), 0);
        let on_disk = fs::read(root.join("sym")).expect("read sym");
        assert!(sym_is_new_format(&on_disk), "empty legacy migrated");
    }
}
