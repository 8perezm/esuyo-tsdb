use super::*;

/// Write the standalone transaction journal `<root>/.tx/txdml-<txid>`
/// containing one framed encoded `TxDmlCommit`. The file is fsynced
/// and the directory entry synced before returning: this is the
/// standalone point of no return; crash recovery replays it through
/// the same `apply_tx_dml_commit` used by WAL followers.
pub(super) fn write_txdml_journal(
    root: &std::path::Path,
    commit: &crate::repl::record::TxDmlCommit,
) -> Result<std::path::PathBuf> {
    let tx_dir = root.join(".tx");
    crate::partition::create_dir_all_synced(&tx_dir)?;
    let path = tx_dir.join(format!("txdml-{}", commit.txid));
    let payload = crate::repl::record::encode_payload(
        &crate::repl::record::RecordKind::TxDmlCommit(commit.clone()),
    )?;
    {
        let mut f = std::fs::File::create(&path)?;
        crate::partition::journal_append_record(&mut f, &payload)?;
        f.sync_all()?;
    }
    crate::partition::sync_dir(&tx_dir).map_err(|e| {
        Error::OutcomeUnknown(format!(
            "transaction {} journal was written but its directory sync failed ({e}); \
             recovery will complete it on next open",
            commit.txid
        ))
    })?;
    Ok(path)
}

/// Arm the deferred-unlink fault for the next standalone explicit
/// commit on this thread (fault-inject / tests only).
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // fault-inject API: used by tests only
pub(crate) fn arm_txdml_unlink_deferral() {
    TXDML_UNLINK_DEFER_NEXT.with(|c| c.set(true));
}

/// Simulate a crash: forget every pending-unlink marker. Files whose
/// unlink was deferred (and never finished by the post-unlink dir
/// sync) stay on disk and will be replayed by recovery.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // fault-inject API: used by tests only
pub(crate) fn clear_txdml_deferred_unlinks() {
    TXDML_UNLINK_DEFER_NEXT.with(|c| c.set(false));
    TXDML_DEFERRED_UNLINKS.with(|v| v.borrow_mut().clear());
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn txdml_unlink_should_defer(path: &std::path::Path) -> bool {
    let defer = TXDML_UNLINK_DEFER_NEXT.with(|c| {
        let d = c.get();
        c.set(false);
        d
    });
    if defer {
        TXDML_DEFERRED_UNLINKS.with(|v| v.borrow_mut().push(path.to_path_buf()));
    }
    defer
}

/// Finish a standalone journal unlink: make the removal durable with
/// a directory sync. Under the fault injector, deferred unlinks in
/// `dir` are really removed here (the sync is what makes them stick).
pub(super) fn finish_txdml_unlink(dir: &std::path::Path) {
    #[cfg(any(test, feature = "fault-inject"))]
    TXDML_DEFERRED_UNLINKS.with(|v| {
        let mut pending = v.borrow_mut();
        let mut keep = Vec::new();
        for p in pending.drain(..) {
            if p.parent() == Some(dir) {
                let _ = std::fs::remove_file(&p);
            } else {
                keep.push(p);
            }
        }
        *pending = keep;
    });
    crate::partition::sync_dir_best_effort(dir);
}
