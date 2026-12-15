//! Materialized views (`CREATE MATERIALIZED VIEW`, …): the catalog
//! registry, persistence, watermarks and publish/apply helpers.
//!
//! Storage model (see USER-GUIDE "Materialized views"): a
//! materialized view's data lives in an ordinary table — the
//! current *physical* table registered in the catalog under the
//! view's logical name — so every read fast path, clustering,
//! compression, index, backup and replication path that serves
//! plain tables serves the view too. Refresh builds the new
//! contents into a fresh staging physical table
//! (`__mvstage_<name>_<pid>_<n>`) and publishes by atomically
//! swapping the catalog handle under the logical name
//! ([`Engine::swap_table_handle`]): readers always resolve either
//! the whole old generation or the whole new one, never a
//! half-refreshed view, and reading works throughout the refresh
//! (the old handle stays registered until the swap).
//!
//! The registry ([`MatViewDef`]) records the defining query (the
//! *original* SQL text, `SAMPLE BY` included), the source tables
//! it depends on, the populated flag, the auto-refresh interval,
//! the incremental-refresh watermarks (per source partition:
//! row count + generation fingerprint) and any invalidation
//! reason. It persists to `<root>/.matviews/<name>.meta` on disk
//! engines (atomic temp-file + rename + fsync, like `.views/`)
//! and replicates via WAL kinds 33/34/35 — refresh is executed on
//! the leader, its results replicate as ordinary staging-table
//! writes plus one publish record, and replicas never recompute
//! the defining query.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::error::{Error, Result};
use crate::types::Date;

use super::catalog::{MemColumn, TableHandle};

/// One source-partition watermark captured at the last successful
/// refresh: the visible row count and the generation fingerprint
/// (see `TableHandle::matview_watermark`). Equal rows + equal
/// fingerprint at the next refresh means "append-only since":
/// rows `[rows, now)` are exactly the new tail.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Watermark {
    pub(crate) table: String,
    pub(crate) date: String,
    pub(crate) rows: u64,
    pub(crate) gen: u64,
}

/// The catalog record of one materialized view.
#[derive(Debug, Clone)]
pub(crate) struct MatViewDef {
    /// Logical (normalized) view name; also the catalog key of the
    /// current physical table.
    pub(crate) name: String,
    /// Defining query, original SQL text (pre-parser extras such
    /// as `SAMPLE BY` preserved), re-planned on every refresh.
    pub(crate) query_sql: String,
    /// Source table names the defining query reads (dependency
    /// tracking for DROP TABLE refusal / ALTER invalidation).
    pub(crate) sources: Vec<String>,
    /// `false` after `WITH NO DATA`: reads fail with SQLSTATE
    /// 55000 (`has not been populated`), PostgreSQL-style.
    pub(crate) populated: bool,
    /// Physical table currently holding the view's rows. Usually a
    /// `__mvstage_…` staging name (the publish swap never renames
    /// files); the logical name itself for a `WITH NO DATA` view.
    pub(crate) current_physical: String,
    /// `WITH (AUTO_REFRESH = '<interval>')` in seconds, when given.
    pub(crate) auto_refresh_secs: Option<u64>,
    /// Output column names of the GROUP BY keys (bucket column
    /// first). Empty when the query shape has no identifiable
    /// bucket key (incremental refresh never applies).
    pub(crate) key_columns: Vec<String>,
    /// Per-partition watermarks at the last successful refresh.
    pub(crate) watermarks: Vec<Watermark>,
    /// Set when a re-plan/re-execution of the defining query
    /// failed (e.g. an ALTER of a source table broke it): the
    /// next REFRESH reports this instead of silently serving
    /// stale data as fresh. Reads keep serving the last good
    /// contents.
    pub(crate) invalid: Option<String>,
    /// Epoch milliseconds of the last successful refresh (0 =
    /// never). Drives `AUTO_REFRESH` due checks.
    pub(crate) last_refresh_ms: u64,
}

impl MatViewDef {
    /// Stable string encoding of the watermarks (`t|d|r|g;t|…`).
    fn watermarks_text(&self) -> String {
        self.watermarks
            .iter()
            .map(|w| format!("{}|{}|{}|{}", w.table, w.date, w.rows, w.gen))
            .collect::<Vec<_>>()
            .join(";")
    }
}

/// Staging physical-table prefix for matview refresh builds.
/// Discovery treats matching tables as refresh-build orphans
/// unless a registry record names them `current_physical`.
pub(crate) const MATVIEW_STAGING_PREFIX: &str = "__mvstage_";

/// Whether `name` looks like a matview staging physical table.
pub(crate) fn is_matview_staging(name: &str) -> bool {
    name.starts_with(MATVIEW_STAGING_PREFIX)
}

/// Epoch milliseconds now (auto-refresh bookkeeping).
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

/// Replace whole-word occurrences of table name `old` in SQL text
/// with `new`, respecting string literals, quoted identifiers and
/// comments. Used when a source table is renamed (the defining
/// query must follow) and to retarget an incremental-refresh
/// query at its staging source copy. Identifiers are matched
/// case-insensitively (unquoted names fold to lowercase here);
/// qualified `qual.old` forms keep their qualifier.
pub(crate) fn replace_table_token(sql: &str, old: &str, new: &str) -> String {
    if old.is_empty() {
        return sql.to_string();
    }
    let b = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    let is_ident = |c: u8| c.is_ascii_alphanumeric() || c == b'_' || c == b'$';
    while i < b.len() {
        let c = b[i];
        // String literal ('…' with '' escapes) — copy verbatim.
        if c == b'\'' {
            let start = i;
            i += 1;
            while i < b.len() {
                if b[i] == b'\'' {
                    if b.get(i + 1) == Some(&b'\'') {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        // Quoted identifier ("…" with "" escapes) — copy verbatim,
        // unless it is exactly the old name, which is retargeted.
        if c == b'"' {
            let start = i;
            i += 1;
            let mut inner_end = i;
            while i < b.len() {
                if b[i] == b'"' {
                    if b.get(i + 1) == Some(&b'"') {
                        i += 2;
                        continue;
                    }
                    inner_end = i;
                    i += 1;
                    break;
                }
                i += 1;
            }
            let inner = &sql[start + 1..inner_end.min(sql.len())];
            if inner == old {
                out.push('"');
                out.push_str(new);
                out.push('"');
            } else {
                out.push_str(&sql[start..i]);
            }
            continue;
        }
        // Line comment — copy verbatim.
        if c == b'-' && b.get(i + 1) == Some(&b'-') {
            let start = i;
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
            out.push_str(&sql[start..i]);
            continue;
        }
        // Block comment — copy verbatim.
        if c == b'/' && b.get(i + 1) == Some(&b'*') {
            let start = i;
            i += 2;
            while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(b.len());
            out.push_str(&sql[start..i]);
            continue;
        }
        if is_ident(c) && (i == 0 || !is_ident(b[i - 1])) {
            let start = i;
            while i < b.len() && is_ident(b[i]) {
                i += 1;
            }
            let word = &sql[start..i];
            // Skip a following `.word` run: `old` only matches as
            // the last component of a qualified name, handled by
            // replacing just this component when it qualifies.
            let qualified_next = b.get(i) == Some(&b'.');
            let qualified_prev = start >= 2 && b[start - 1] == b'.';
            if word.eq_ignore_ascii_case(old) && (!qualified_next || qualified_prev) {
                out.push_str(new);
            } else if word.eq_ignore_ascii_case(old) && qualified_next {
                // `old.col` where old is a table NAME (not a
                // schema): only replace when single-component —
                // the common FROM source spelling.
                out.push_str(new);
            } else {
                out.push_str(word);
            }
            continue;
        }
        // Non-ASCII bytes pass through one at a time (UTF-8 safe:
        // continuation bytes are never ASCII idents/quotes).
        let ch_len = utf8_len(b[i]);
        out.push_str(&sql[i..(i + ch_len).min(sql.len())]);
        i += ch_len;
    }
    out
}

fn utf8_len(first: u8) -> usize {
    if first < 0x80 {
        1
    } else if first >= 0xF0 {
        4
    } else if first >= 0xE0 {
        3
    } else {
        2
    }
}

/// Parse an `AUTO_REFRESH` interval value (`'1s'`, `'500ms'`,
/// `'5m'`, `'1h'`, `60`) into seconds (rounded up, minimum 0 =
/// disabled when the value is empty/invalid-free zero).
pub(crate) fn parse_auto_refresh_secs(text: &str) -> Option<u64> {
    let t = text.trim().trim_matches(|c| c == '\'' || c == '"');
    if t.is_empty() {
        return Some(0);
    }
    let (num, mult_ms): (&str, u64) = if let Some(n) = t.strip_suffix("ms") {
        (n, 1)
    } else if let Some(n) = t.strip_suffix('s') {
        (n, 1_000)
    } else if let Some(n) = t.strip_suffix('m') {
        (n, 60_000)
    } else if let Some(n) = t.strip_suffix('h') {
        (n, 3_600_000)
    } else if let Some(n) = t.strip_suffix('d') {
        (n, 86_400_000)
    } else {
        (t, 1_000)
    };
    let v: f64 = num.trim().parse().ok()?;
    if !v.is_finite() || v < 0.0 {
        return None;
    }
    let ms = (v * mult_ms as f64).ceil() as u64;
    Some(ms.div_ceil(1_000))
}

impl crate::Engine {
    /// Directory holding persisted matview records
    /// (`<root>/.matviews/`), `None` on in-memory engines.
    pub(crate) fn matviews_dir(&self) -> Option<std::path::PathBuf> {
        self.backend().root().map(|r| r.join(".matviews"))
    }

    /// Serialize one record to its on-disk text form. The query is
    /// length-prefixed so arbitrary SQL bytes survive verbatim.
    fn render_matview_def(def: &MatViewDef) -> String {
        let esc = |s: &str| s.replace('\\', "\\\\").replace('\n', "\\n");
        let mut out = String::new();
        out.push_str("ESUYO_MATVIEW_V1\n");
        out.push_str(&format!("name={}\n", def.name));
        out.push_str(&format!("physical={}\n", def.current_physical));
        out.push_str(&format!(
            "populated={}\n",
            if def.populated { 1 } else { 0 }
        ));
        out.push_str(&format!(
            "auto_refresh={}\n",
            def.auto_refresh_secs.unwrap_or(0)
        ));
        out.push_str(&format!("sources={}\n", def.sources.join(",")));
        out.push_str(&format!("key_columns={}\n", def.key_columns.join(",")));
        out.push_str(&format!(
            "invalid={}\n",
            def.invalid.as_deref().map(esc).unwrap_or_default()
        ));
        out.push_str(&format!("last_refresh_ms={}\n", def.last_refresh_ms));
        out.push_str(&format!("watermarks={}\n", def.watermarks_text()));
        out.push_str(&format!("query_bytes={}\n", def.query_sql.len()));
        out.push_str(&def.query_sql);
        out
    }

    /// Parse one persisted record (see `render_matview_def`).
    #[allow(unused_assignments)]
    fn parse_matview_def(text: &str) -> Option<MatViewDef> {
        let mut name = String::new();
        let mut physical = String::new();
        let mut populated = false;
        let mut auto_refresh_secs = None;
        let mut sources = Vec::new();
        let mut key_columns = Vec::new();
        let mut invalid = None;
        let mut last_refresh_ms = 0u64;
        let mut watermarks = Vec::new();
        let mut query_bytes: Option<usize> = None;
        let mut rest = text;
        loop {
            let nl = rest.find('\n')?;
            let line = &rest[..nl];
            rest = &rest[nl + 1..];
            if let Some(v) = line.strip_prefix("query_bytes=") {
                query_bytes = v.trim().parse().ok();
                break;
            }
            let Some((k, v)) = line.split_once('=') else {
                continue;
            };
            match k {
                "name" => name = v.to_string(),
                "physical" => physical = v.to_string(),
                "populated" => populated = v == "1",
                "auto_refresh" => {
                    auto_refresh_secs = match v.trim().parse::<u64>() {
                        Ok(0) | Err(_) => None,
                        Ok(s) => Some(s),
                    }
                }
                "sources" => {
                    sources = if v.is_empty() {
                        Vec::new()
                    } else {
                        v.split(',').map(str::to_string).collect()
                    }
                }
                "key_columns" => {
                    key_columns = if v.is_empty() {
                        Vec::new()
                    } else {
                        v.split(',').map(str::to_string).collect()
                    }
                }
                "invalid" => {
                    if !v.is_empty() {
                        invalid = Some(v.replace("\\n", "\n").replace("\\\\", "\\"));
                    }
                }
                "last_refresh_ms" => last_refresh_ms = v.trim().parse().unwrap_or(0),
                "watermarks" if !v.is_empty() => {
                    for part in v.split(';') {
                        let f: Vec<&str> = part.split('|').collect();
                        if f.len() != 4 {
                            continue;
                        }
                        if let (Ok(rows), Ok(gen)) = (f[2].parse::<u64>(), f[3].parse::<u64>()) {
                            watermarks.push(Watermark {
                                table: f[0].to_string(),
                                date: f[1].to_string(),
                                rows,
                                gen,
                            });
                        }
                    }
                }
                _ => {}
            }
        }
        let n = query_bytes?;
        let query_sql = rest.get(..n)?.to_string();
        if name.is_empty() {
            return None;
        }
        if physical.is_empty() {
            physical = name.clone();
        }
        Some(MatViewDef {
            name,
            query_sql,
            sources,
            populated,
            current_physical: physical,
            auto_refresh_secs,
            key_columns,
            watermarks,
            invalid,
            last_refresh_ms,
        })
    }

    /// Load persisted matview records (`<root>/.matviews/*.meta`)
    /// into the registry. Unreadable/malformed entries are skipped
    /// with a warning (discovery must not brick on a stray file,
    /// mirroring views). Must run BEFORE disk-table discovery so
    /// discovery can map `current_physical` tables onto their
    /// logical names and clean staging orphans.
    pub(crate) fn load_matviews(&self) {
        let mut reg = self.matviews.write().unwrap_or_else(|p| p.into_inner());
        reg.clear();
        let Some(dir) = self.matviews_dir() else {
            return;
        };
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("meta") {
                continue;
            }
            match std::fs::read_to_string(&path) {
                Ok(text) => match Self::parse_matview_def(&text) {
                    Some(def) => {
                        reg.insert(def.name.clone(), def);
                    }
                    None => eprintln!(
                        "warning: skipping malformed materialized view record {}",
                        path.display()
                    ),
                },
                Err(e) => eprintln!(
                    "warning: skipping unreadable materialized view record {}: {e}",
                    path.display()
                ),
            }
        }
    }

    /// All materialized view names (normalized), sorted.
    #[allow(dead_code)] // catalog/debug surface; pg_matviews uses defs
    pub(crate) fn matview_names(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .matviews
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect();
        out.sort();
        out
    }

    /// The record for matview `name` (normalized), if any.
    pub(crate) fn matview_def(&self, name: &str) -> Option<MatViewDef> {
        self.matviews
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(&name.to_ascii_lowercase())
            .cloned()
    }

    /// Whether a materialized view named `name` (normalized) exists.
    pub(crate) fn matview_exists(&self, name: &str) -> bool {
        self.matviews
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(&name.to_ascii_lowercase())
    }

    /// Materialized views whose defining query reads `table`
    /// (DROP TABLE dependency refusal; ALTER hooks).
    pub(crate) fn matviews_depending_on(&self, table: &str) -> Vec<String> {
        let key = table.to_ascii_lowercase();
        self.matviews
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|(_, d)| d.sources.iter().any(|s| s == &key))
            .map(|(n, _)| n.clone())
            .collect()
    }

    /// Snapshot of every registered definition (auto-refresh scans,
    /// catalog views).
    pub(crate) fn all_matview_defs(&self) -> Vec<MatViewDef> {
        self.matviews
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .cloned()
            .collect()
    }

    /// Persist (disk engines) and register `def`. The file write
    /// is atomic (temp + rename + fsync); on in-memory engines
    /// this is registry-only.
    pub(crate) fn store_matview_def(&self, def: &MatViewDef) -> Result<()> {
        if let Some(dir) = self.matviews_dir() {
            std::fs::create_dir_all(&dir)?;
            let path = dir.join(format!("{}.meta", def.name));
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".tmp");
            let tmp = std::path::PathBuf::from(tmp_os);
            {
                use std::io::Write as _;
                let mut f = std::fs::OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&tmp)?;
                f.write_all(Self::render_matview_def(def).as_bytes())?;
                f.sync_all()?;
            }
            std::fs::rename(&tmp, &path)?;
            crate::partition::sync_dir_best_effort(&dir);
        }
        self.matviews
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(def.name.clone(), def.clone());
        Ok(())
    }

    /// Remove the registry record (and persisted file) for `name`.
    /// Returns the record, if it existed. Does not touch tables.
    pub(crate) fn remove_matview_def(&self, name: &str) -> Option<MatViewDef> {
        let removed = self
            .matviews
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&name.to_ascii_lowercase());
        if removed.is_some() {
            if let Some(dir) = self.matviews_dir() {
                let path = dir.join(format!("{}.meta", name.to_ascii_lowercase()));
                let _ = std::fs::remove_file(&path);
                let mut tmp_os = path.as_os_str().to_owned();
                tmp_os.push(".tmp");
                let _ = std::fs::remove_file(std::path::PathBuf::from(tmp_os));
                crate::partition::sync_dir_best_effort(&dir);
            }
        }
        removed
    }

    /// Remove a physical table's files (disk) — the post-publish /
    /// post-drop cleanup for superseded staging generations.
    /// Best-effort: a leftover is discovery-cleaned staging.
    fn cleanup_physical_table(&self, handle: &TableHandle) {
        if handle.is_in_memory() {
            return;
        }
        if let Some(root) = self.backend().root() {
            let root = root.to_path_buf();
            let _ = handle.remove_disk_partitions(&root);
            let _ = std::fs::remove_file(root.join(format!("{}.cluster", handle.name())));
            let _ = std::fs::remove_file(root.join(format!("{}.primarykey", handle.name())));
            let _ = std::fs::remove_file(root.join(format!("{}.primarykey.tmp", handle.name())));
            crate::partition::sync_dir_best_effort(&root);
        }
    }

    /// Publish `def` (standalone execution and WAL/Raft apply):
    /// persist the record FIRST (the crash commit point — a
    /// restart maps `current_physical` onto the logical name),
    /// then atomically swap the catalog handle so readers see
    /// either the whole old generation or the whole new one.
    /// The superseded physical table is unlinked afterwards
    /// (in-flight readers keep their pinned snapshots; on Linux
    /// their mmaps stay valid after unlink).
    pub(crate) fn apply_matview_publish(&self, def: &MatViewDef) -> Result<()> {
        let physical_handle = if def.current_physical == def.name {
            self.lookup_table(&def.name).ok()
        } else {
            self.lookup_table(&def.current_physical)
                .ok()
                .or_else(|| self.lookup_table(&def.name).ok())
        };
        self.store_matview_def(def)?;
        let Some(handle) = physical_handle else {
            return Ok(());
        };
        if def.current_physical != def.name {
            let old = self.swap_table_handle(&def.name, Arc::clone(&handle));
            if let Some(old) = old {
                if old.name() != def.current_physical {
                    self.cleanup_physical_table(&old);
                }
            }
            // The staging name must not stay registered beside the
            // logical name (discovery maps by record, but a live
            // `lookup_table(staging)` by a racing statement would
            // otherwise keep serving the same rows under a junk
            // name until restart).
            let _ = self.remove_table(&def.current_physical);
        } else if !self.table_exists(&def.name) {
            self.register_table(handle);
        }
        Ok(())
    }

    /// Apply a DROP MATERIALIZED VIEW (standalone and replica):
    /// registry record, catalog entry and physical files go.
    pub(crate) fn apply_drop_matview(&self, name: &str) -> Result<()> {
        let def = self.remove_matview_def(name);
        if let Some(handle) = self.remove_table(name) {
            self.cleanup_physical_table(&handle);
        }
        if let Some(def) = def {
            if def.current_physical != def.name {
                if let Some(handle) = self.remove_table(&def.current_physical) {
                    self.cleanup_physical_table(&handle);
                }
            }
        }
        Ok(())
    }

    /// Apply ALTER MATERIALIZED VIEW … RENAME TO (standalone and
    /// replica): the catalog handle moves to the new logical key
    /// (its physical name/file set is unchanged — an invisible
    /// storage detail), the record is re-keyed and re-persisted,
    /// dependent matviews' source lists follow.
    pub(crate) fn apply_rename_matview(&self, old: &str, new: &str) -> Result<()> {
        let old_key = old.to_ascii_lowercase();
        let new_key = new.to_ascii_lowercase();
        let mut def = match self.remove_matview_def(&old_key) {
            Some(d) => d,
            None => {
                return Err(Error::TableNotFound(format!(
                    "materialized view {old_key:?} does not exist"
                )));
            }
        };
        match self.catalog().write() {
            Ok(mut cat) => {
                if let Some(handle) = cat.remove(&old_key) {
                    cat.insert(new_key.clone(), handle);
                }
            }
            Err(p) => {
                let mut cat = p.into_inner();
                if let Some(handle) = cat.remove(&old_key) {
                    cat.insert(new_key.clone(), handle);
                }
            }
        }
        def.name = new_key.clone();
        // Secondary indexes follow the logical name (their
        // definitions key on the table name).
        self.retarget_indexes_for_rename(&old_key, &new_key);
        self.store_matview_def(&def)?;
        self.matview_on_source_renamed(&old_key, &new_key);
        Ok(())
    }

    /// Retarget secondary-index definitions from one logical table
    /// name to another (matview rename; plain-table rename has its
    /// own machinery in `schema_alter` and never reaches here).
    fn retarget_indexes_for_rename(&self, old: &str, new: &str) {
        self.rename_indexes_for_table(old, new);
    }

    /// A source table was renamed: dependent definitions follow
    /// (source lists and the defining-query text), so refreshes
    /// keep reading the same table under its new name.
    pub(crate) fn matview_on_source_renamed(&self, old: &str, new: &str) {
        let dependents = self.matviews_depending_on(old);
        for name in dependents {
            if name == new {
                continue; // the renamed view itself (already moved)
            }
            let Some(mut def) = self.matview_def(&name) else {
                continue;
            };
            for s in def.sources.iter_mut() {
                if s == old {
                    *s = new.to_string();
                }
            }
            def.query_sql = replace_table_token(&def.query_sql, old, new);
            if let Err(e) = self.store_matview_def(&def) {
                eprintln!("warning: persist matview {name:?} after source rename: {e}");
            }
        }
    }

    /// A source table was ALTERed (non-rename): re-plan every
    /// dependent defining query; one that no longer plans marks
    /// its view invalid with the planner's error (reads keep
    /// serving the last good contents; REFRESH reports it).
    pub(crate) fn matview_on_source_altered(&self, table: &str) {
        for name in self.matviews_depending_on(table) {
            let Some(mut def) = self.matview_def(&name) else {
                continue;
            };
            let invalid = match self.parse_one(&def.query_sql) {
                Ok((stmt, extras)) => match self.plan_parsed(&stmt, extras) {
                    Ok(_) => None,
                    Err(e) => Some(e.to_string()),
                },
                Err(e) => Some(e.to_string()),
            };
            if let Some(reason) = invalid {
                def.invalid = Some(format!(
                    "materialized view {name:?} is stale/invalid: defining query no longer plans after ALTER of {table:?}: {reason}"
                ));
                if let Err(e) = self.store_matview_def(&def) {
                    eprintln!("warning: persist invalid matview {name:?}: {e}");
                }
            }
        }
    }

    /// Mark `name` invalid (refresh-time detection) and persist.
    pub(crate) fn matview_mark_invalid(&self, name: &str, reason: String) {
        if let Some(mut def) = self.matview_def(name) {
            def.invalid = Some(reason);
            if let Err(e) = self.store_matview_def(&def) {
                eprintln!("warning: persist invalid matview {name:?}: {e}");
            }
        }
    }

    /// Capture fresh watermarks for `sources` (one entry per
    /// existing partition date per source).
    pub(crate) fn capture_watermarks(&self, sources: &[String]) -> Result<Vec<Watermark>> {
        let mut out = Vec::new();
        for src in sources {
            let handle = match self.lookup_table(src) {
                Ok(h) => h,
                Err(Error::TableNotFound(_)) => continue,
                Err(e) => return Err(e),
            };
            for date in handle.list_dates()? {
                if let Some((rows, gen)) = handle.matview_watermark(date)? {
                    out.push(Watermark {
                        table: src.clone(),
                        date: date.to_string(),
                        rows,
                        gen,
                    });
                }
            }
        }
        Ok(out)
    }

    /// Persisted-record lookup by physical table name (discovery):
    /// the logical matview name whose current generation is
    /// `physical`, if any.
    pub(crate) fn matview_logical_for_physical(&self, physical: &str) -> Option<String> {
        // Registry keys are normalized lowercase; physical names
        // are stored as created (already normalized by CREATE).
        self.matviews
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .find(|(_, d)| d.current_physical == physical)
            .map(|(n, _)| n.clone())
    }

    /// Drop the in-memory-only partition map of a mem matview
    /// handle when `def` says the view is unpopulated… (kept for
    /// symmetry with disk cleanup; currently unused).
    #[allow(dead_code)]
    pub(crate) fn mem_partition_rows(&self, name: &str) -> BTreeMap<Date, usize> {
        match self.lookup_table(name) {
            Ok(h) => match h.mem_guard() {
                Some(g) => g
                    .iter()
                    .map(|(d, cols)| (*d, cols.first().map_or(0, MemColumn::len)))
                    .collect(),
                None => BTreeMap::new(),
            },
            Err(_) => BTreeMap::new(),
        }
    }
}
