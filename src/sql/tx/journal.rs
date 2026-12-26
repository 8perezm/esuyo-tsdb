use super::*;

// ---------------------------------------------------------------------------
// Standalone COPY journal writer (design §2.2; recovery lives in
// `partition::recover_copy_journals`, run by `Database::recover_all`)
// ---------------------------------------------------------------------------

/// Path of a standalone COPY journal: `<root>/.tx/copy-<txid>`.
#[allow(dead_code)] // used by the A3 standalone COPY frontend
pub(crate) fn copy_journal_path(root: &Path, txid: u64) -> PathBuf {
    root.join(".tx").join(format!("copy-{txid}"))
}

/// Append-mode writer for one standalone COPY journal. `BEGIN` is
/// fsynced at creation; per-partition `Touch` records are appended
/// and fsynced before the first in-place chunk to a newly touched
/// partition; `COMMIT` is appended and fsynced after column
/// fsyncs. Abort deletes the file (a crash between truncate and
/// delete replays the same truncation idempotently, §2.6).
#[allow(dead_code)] // constructed by the A3 standalone COPY frontend
pub struct CopyJournal {
    file: File,
    pub(super) path: PathBuf,
    pub(super) txid: u64,
}

#[allow(dead_code)] // driven by the A3 standalone COPY frontend
impl CopyJournal {
    pub fn create(root: &Path, txid: u64, table: &str, schema_version: u64) -> Result<Self> {
        let dir = root.join(".tx");
        partition::create_dir_all_synced(&dir)?;
        let path = copy_journal_path(root, txid);
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)?;
        partition::journal_append_record(
            &mut file,
            &partition::journal_encode_begin(txid, table, schema_version),
        )?;
        file.sync_all()?;
        partition::sync_dir(&dir)?;
        Ok(CopyJournal { file, path, txid })
    }

    pub fn touch(&mut self, date: Date, placement: TxPlacement, start_row: u64) -> Result<()> {
        partition::journal_append_record(
            &mut self.file,
            &partition::journal_encode_touch(self.txid, date, placement.tag(), start_row),
        )?;
        self.file.sync_all()?;
        Ok(())
    }

    pub fn commit(
        &mut self,
        table: &str,
        schema_version: u64,
        partitions: &[TxPartitionCommit],
    ) -> Result<()> {
        let parts: Vec<(Date, u8, u64, u64)> = partitions
            .iter()
            .map(|p| (p.date, p.placement.tag(), p.start_row, p.row_count))
            .collect();
        partition::journal_append_record(
            &mut self.file,
            &partition::journal_encode_commit(self.txid, table, schema_version, &parts),
        )?;
        self.file.sync_all()?;
        Ok(())
    }

    /// Abort: delete the journal file (staging/tail cleanup is the
    /// caller's `tx_abort_local` job). The removal is dir-synced so
    /// a rolled-back COMMIT cannot reappear after a crash and be
    /// redone over the rollback.
    pub fn discard(self) -> Result<()> {
        let CopyJournal { file, path, .. } = self;
        drop(file);
        std::fs::remove_file(&path)?;
        // F2 (durability audit): STRICT dir sync (was best-effort,
        // contradicting this fn's own contract). If the unlink is
        // lost in a power failure, a discarded journal resurrects
        // and its COMMIT redoes over the rollback the client was
        // told about — the outcome must be decided by this sync.
        if let Some(dir) = path.parent() {
            partition::sync_dir(dir)?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Multi-table standalone commit groups (explicit transactions):
// per-table journals above decide nothing on their own when the
// transactions belong to a group. The commit writes an INTENT file
// (`txg-<gid>`, one txid per line) and fsyncs it BEFORE any journal
// COMMIT; after every journal COMMIT is fsynced it writes the
// DECIDED marker (`txg-<gid>.decided`). Recovery
// (`partition::recover_copy_journals`) rolls grouped journals
// forward only when the decided marker exists, and discards them
// (even with a journal COMMIT present) when it does not — so a
// crash at any point publishes all tables or none. Ungrouped
// journals (COPY) are unaffected.
// ---------------------------------------------------------------------------

/// Path of a commit-group intent file: `<root>/.tx/txg-<gid>`.
pub(crate) fn tx_group_intent_path(root: &Path, gid: u64) -> PathBuf {
    root.join(".tx").join(format!("txg-{gid}"))
}

/// Path of a commit-group decided marker: `<root>/.tx/txg-<gid>.decided`.
pub(crate) fn tx_group_decided_path(root: &Path, gid: u64) -> PathBuf {
    root.join(".tx").join(format!("txg-{gid}.decided"))
}

/// Write one group file (intent or decided marker) listing `txids`,
/// one per line, fsynced with its directory.
pub(crate) fn write_tx_group(root: &Path, gid: u64, txids: &[u64], decided: bool) -> Result<()> {
    use std::io::Write as _;
    let dir = root.join(".tx");
    partition::create_dir_all_synced(&dir)?;
    let path = if decided {
        tx_group_decided_path(root, gid)
    } else {
        tx_group_intent_path(root, gid)
    };
    let mut content = String::new();
    for txid in txids {
        content.push_str(&txid.to_string());
        content.push('\n');
    }
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&path)?;
    file.write_all(content.as_bytes())?;
    file.sync_all()?;
    partition::sync_dir(&dir)?;
    Ok(())
}

/// Delete a group's intent + decided files (best effort, dir-synced).
pub(crate) fn remove_tx_group_files(root: &Path, gid: u64) {
    for path in [
        tx_group_intent_path(root, gid),
        tx_group_decided_path(root, gid),
    ] {
        let _ = std::fs::remove_file(&path);
    }
    partition::sync_dir_best_effort(&root.join(".tx"));
}
