use super::*;

impl Engine {
    /// Directory holding persisted view definitions
    /// (`<root>/.views/`), `None` on in-memory engines.
    pub(crate) fn views_dir(&self) -> Option<std::path::PathBuf> {
        self.backend().root().map(|r| r.join(".views"))
    }

    /// Load persisted views (`<root>/.views/<name>.sql`) into the
    /// registry. Unreadable entries are skipped with a warning
    /// (discovery must not brick on a stray file, mirroring table
    /// discovery).
    pub(crate) fn load_views(&self) {
        let Some(dir) = self.views_dir() else {
            return;
        };
        // Clear first (snapshot-swap reload): a tree without a
        // `.views/` dir means zero views, not stale ones.
        self.views
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return;
        };
        let mut views = self.views.write().unwrap_or_else(|p| p.into_inner());
        for entry in entries.flatten() {
            let path = entry.path();
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if path.extension().and_then(|s| s.to_str()) != Some("sql") {
                continue;
            }
            match std::fs::read_to_string(&path) {
                Ok(sql) => {
                    views.insert(stem.to_string(), sql);
                }
                Err(e) => {
                    crate::log_line!("warning: skipping unreadable view {stem:?} during load: {e}");
                }
            }
        }
    }

    /// All defined view names (normalized), sorted. Catalog views build
    /// their `pg_class` / `information_schema.views` rows from this.
    pub(crate) fn view_names(&self) -> Vec<String> {
        let mut out: Vec<String> = self
            .views
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .keys()
            .cloned()
            .collect();
        out.sort();
        out
    }

    /// Leading-comment marker carrying a view's explicit column list
    /// (R5-3) inside its stored SQL text, so the list survives the
    /// `.views/<name>.sql` files and the `CreateView` replication
    /// record without a format change.
    const VIEW_COLS_PREFIX: &'static str = "--esuyo-view-cols:";

    /// Percent-escape one column name for the view-cols header
    /// (`%`, `,`, CR and LF are the structural characters).
    fn view_cols_escape(name: &str) -> String {
        let mut out = String::with_capacity(name.len());
        for ch in name.chars() {
            match ch {
                '%' => out.push_str("%25"),
                ',' => out.push_str("%2C"),
                '\r' => out.push_str("%0D"),
                '\n' => out.push_str("%0A"),
                _ => out.push(ch),
            }
        }
        out
    }

    /// Inverse of [`Self::view_cols_escape`]; unknown escapes pass
    /// through literally.
    fn view_cols_unescape(text: &str) -> String {
        let mut out = String::with_capacity(text.len());
        let mut chars = text.chars();
        while let Some(ch) = chars.next() {
            if ch == '%' {
                let a = chars.next();
                let b = chars.next();
                match (a, b) {
                    (Some('2'), Some('5')) => out.push('%'),
                    (Some('2'), Some('C')) => out.push(','),
                    (Some('0'), Some('D')) => out.push('\r'),
                    (Some('0'), Some('A')) => out.push('\n'),
                    _ => {
                        out.push('%');
                        if let Some(x) = a {
                            out.push(x);
                        }
                        if let Some(x) = b {
                            out.push(x);
                        }
                    }
                }
            } else {
                out.push(ch);
            }
        }
        out
    }

    /// Split stored view SQL into its explicit column list (empty
    /// when the header is absent) and the defining query text.
    fn split_view_columns(stored: &str) -> (Vec<String>, &str) {
        let Some(rest) = stored.strip_prefix(Self::VIEW_COLS_PREFIX) else {
            return (Vec::new(), stored);
        };
        let Some(nl) = rest.find('\n') else {
            return (Vec::new(), stored);
        };
        let header = &rest[..nl];
        let cols = if header.is_empty() {
            Vec::new()
        } else {
            header
                .split(',')
                .map(Self::view_cols_unescape)
                .collect::<Vec<String>>()
        };
        (cols, &rest[nl + 1..])
    }

    /// Encode `columns` (when non-empty) as a leading
    /// `--esuyo-view-cols:...` comment line over `query_sql` (R5-3).
    pub(crate) fn encode_view_columns_sql(columns: &[String], query_sql: &str) -> String {
        if columns.is_empty() {
            return query_sql.to_string();
        }
        let header = columns
            .iter()
            .map(|c| Self::view_cols_escape(c))
            .collect::<Vec<String>>()
            .join(",");
        format!("{}{header}\n{query_sql}", Self::VIEW_COLS_PREFIX)
    }

    /// The explicit column list of view `name` (normalized), empty
    /// when the view was created without one (or does not exist).
    pub(crate) fn view_columns(&self, name: &str) -> Vec<String> {
        let raw = {
            let views = self.views.read().unwrap_or_else(|p| p.into_inner());
            views.get(name).cloned()
        };
        match raw {
            Some(stored) => Self::split_view_columns(&stored).0,
            None => Vec::new(),
        }
    }

    /// The defining query SQL for view `name` (normalized), if any.
    /// The explicit-column-list header (R5-3), when present, is
    /// stripped: callers get the bare defining query.
    pub(crate) fn view_query(&self, name: &str) -> Option<String> {
        let raw = {
            let views = self.views.read().unwrap_or_else(|p| p.into_inner());
            views.get(name).cloned()
        }?;
        Some(Self::split_view_columns(&raw).1.to_string())
    }

    /// Whether a view named `name` (normalized) exists.
    pub(crate) fn view_exists(&self, name: &str) -> bool {
        self.views
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(name)
    }

    /// Create or replace view `name` with defining query `query_sql`,
    /// persisting it to `<root>/.views/<name>.sql` on disk engines
    /// (atomic temp-file + rename + fsync, like `.primarykey`).
    pub(crate) fn store_view(&self, name: &str, query_sql: &str) -> Result<()> {
        // View names do not pass through `validate_name`, so the raw
        // name lands in `<name>.sql` / `<name>.sql.tmp` unchecked
        // (#581 round 2 enumeration). Refuse names whose longest
        // derived file (`.sql.tmp`, 8 bytes) would exceed NAME_MAX,
        // with the same clear length error as table/column names,
        // instead of an OS io error part-way through CREATE VIEW.
        // Every name that works today (≤247 bytes) stays legal.
        if name.len() + ".sql.tmp".len() > crate::types::NAME_MAX_LEN {
            return Err(Error::NameTooLong(name.to_string()));
        }
        if let Some(dir) = self.views_dir() {
            crate::partition::create_dir_all_synced(&dir)?;
            let path = dir.join(format!("{name}.sql"));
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
                f.write_all(query_sql.as_bytes())?;
                f.sync_all()?;
            }
            std::fs::rename(&tmp, &path)?;
            crate::partition::sync_dir(&dir)?;
        }
        self.views
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(name.to_string(), query_sql.to_string());
        Ok(())
    }

    /// Drop view `name` (normalized) if present, removing its
    /// persisted file on disk engines. Returns whether it existed.
    pub(crate) fn remove_view(&self, name: &str) -> bool {
        let removed = self
            .views
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .remove(name)
            .is_some();
        if let Some(dir) = self.views_dir() {
            let path = dir.join(format!("{name}.sql"));
            let _ = std::fs::remove_file(&path);
            let mut tmp_os = path.as_os_str().to_owned();
            tmp_os.push(".tmp");
            let _ = std::fs::remove_file(std::path::PathBuf::from(tmp_os));
            crate::partition::sync_dir_best_effort(&dir);
        }
        removed
    }
}
