//! The shared symbol dictionary: `<root>/sym`, one UTF-8 symbol per line.
//!
//! The index of a symbol is its line number (0-based). The file is append-only:
//! interning a new symbol appends one line, interning a known symbol returns the
//! existing index without touching the file. Symbols containing `\n` or `\r`
//! are rejected, since they cannot be represented in the line-delimited format.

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
    /// theirs). O(1) amortised per new symbol.
    pub fn intern(&self, symbol: &str) -> Result<u32> {
        if symbol.contains('\n') || symbol.contains('\r') {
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
/// line: interning writes `<symbol>\n`, so a final line with no trailing
/// newline is a torn write and is truncated away (the write that produced
/// it is replayed from the WAL on a replicated node). A file that is clean
/// (empty, or ending in `\n`) is left untouched.
pub fn recover_dictionary_file(root: &Path) -> Result<SymRecoveryReport> {
    let path = root.join("sym");
    if !path.exists() {
        return Ok(SymRecoveryReport {
            bytes_dropped: 0,
            symbols: 0,
        });
    }
    let bytes = fs::read(&path)?;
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
    /// A torn final line (no trailing newline) is truncated first; see
    /// [`recover_dictionary_file`].
    pub fn open(root: &Path) -> Result<Self> {
        let _ = recover_dictionary_file(root)?;
        let path = root.join("sym");
        let mut symbols = Vec::new();
        if path.exists() {
            let content = fs::read_to_string(&path)?;
            for line in content.lines() {
                symbols.push(line.to_string());
            }
        } else {
            fs::write(&path, "")?;
            // F-09: journal the new dictionary file's entry once,
            // at creation (per-append ordering already fsyncs the
            // dictionary before column writes that reference it).
            if !root.as_os_str().is_empty() {
                crate::partition::sync_dir(root)?;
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
            let content = fs::read_to_string(&path)?;
            for line in content.lines() {
                symbols.push(line.to_string());
            }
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
    /// Symbols containing `\n` or `\r` are rejected with [`Error::InvalidSymbol`].
    /// The append is buffered; call [`SymbolDictionary::flush`] (or drop the
    /// dictionary/database) to make it durable.
    pub fn intern(&mut self, symbol: &str) -> Result<u32> {
        if symbol.contains('\n') || symbol.contains('\r') {
            return Err(Error::InvalidSymbol(symbol.to_string()));
        }
        if let Some(existing) = self.shared.resolve(symbol) {
            return Ok(existing);
        }
        if let Some(writer) = self.writer.as_mut() {
            writer.write_all(symbol.as_bytes())?;
            writer.write_all(b"\n")?;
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
    /// line), replacing the in-memory state and the shared arena, and
    /// reopen the append writer. Used after a snapshot install swapped
    /// the root directory's contents. Existing query snapshots keep
    /// their own reference to the previous arena, as designed.
    pub fn reload_from_disk(&mut self) -> Result<()> {
        self.close_writer()?;
        let _ = recover_dictionary_file(self.path.parent().unwrap_or(Path::new("")))?;
        let mut symbols = Vec::new();
        if self.path.exists() {
            let content = fs::read_to_string(&self.path)?;
            for line in content.lines() {
                symbols.push(line.to_string());
            }
        } else {
            fs::write(&self.path, "")?;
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
            assert!(dict.intern("BAD\nSYM").is_err());
            assert!(dict.intern("BAD\rSYM").is_err());
            assert_eq!(dict.get(0), Some("AAPL"));
            assert_eq!(dict.get(SYMBOL_NULL), None);
            assert_eq!(dict.resolve("MSFT"), Some(1));
            dict.flush().expect("flush");
        }
        let dict = SymbolDictionary::open(root).expect("reopen");
        assert_eq!(dict.symbols(), ["AAPL", "MSFT"]);
        assert_eq!(dict.resolve("AAPL"), Some(0));
        let on_disk = fs::read_to_string(root.join("sym")).expect("read sym");
        assert_eq!(on_disk, "AAPL\nMSFT\n");
    }
}
