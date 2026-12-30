use super::*;

// ---------------------------------------------------------------------
// Raft meta file (vote / purged / committed / membership / snapshot),
// a sibling of the data root so snapshot root-swaps never touch it.
// ---------------------------------------------------------------------

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct RaftMeta {
    pub(super) vote: Option<Vote<u64>>,
    pub(super) purged: Option<LogId<u64>>,
    pub(super) committed: Option<LogId<u64>>,
    pub(super) membership: Option<StoredMembership<u64, BasicNode>>,
    pub(super) snapshot: Option<LogId<u64>>,
    /// Last snapshot known fully installed (root swap + WAL reset
    /// completed). Unlike `snapshot` (persisted before the swap so
    /// a crash mid-install recovers the membership), this is proof
    /// the local data files actually are that snapshot.
    #[serde(default)]
    pub(super) snapshot_installed: Option<LogId<u64>>,
    /// #304: SHA-256 hex digest over every byte of the persisted
    /// snapshot package file built by THIS node, recorded in the
    /// same durable meta write that records `snapshot` (the
    /// snapshot's last log id). The restarted-leader fast path
    /// serves a persisted package only when this digest AND
    /// `snapshot_pkg_last_log_id` AND the package file name
    /// (`snapshot_pkg_id`) all match the recorded identity exactly;
    /// seq/filename/CRC agreement alone is never trusted, so a
    /// CRC-valid package from another cluster (or a renamed,
    /// truncated or bit-flipped copy) is ignored, never served.
    #[serde(default)]
    pub(super) snapshot_pkg_digest: Option<String>,
    /// #304: the `last_log_id` the digest above was recorded for.
    #[serde(default)]
    pub(super) snapshot_pkg_last_log_id: Option<LogId<u64>>,
    /// #304: the snapshot id of the persisted package, i.e. the
    /// file stem of `<root>/.snapshots/<snapshot_pkg_id>.pkg`.
    #[serde(default)]
    pub(super) snapshot_pkg_id: Option<String>,
    /// Damaged-log fence: set by startup reconciliation when the
    /// local WAL/state combination is irreconcilable (see
    /// `reconcile_damaged_log_at_startup`). A fenced node boots
    /// with an empty log but must not vote or campaign until the
    /// leader heals it (snapshot install or committed-apply catch
    /// -up), so its empty log can never help elect a stale leader
    /// or let it lead on divergent data.
    #[serde(default)]
    pub(super) fenced: bool,
    /// Highest log id this node had provably committed (or covered
    /// by purge/snapshot) before a damaged-log reset fenced it.
    /// `committed` itself is cleared by the reset (Openraft must
    /// not seed a commit index its empty log cannot back), so the
    /// remembered commit point lives here while fenced: it is the
    /// threshold a candidate's log must cover before this node may
    /// grant it a vote (see `fenced_may_vote`). Cleared when the
    /// fence lifts. Absent on nodes fenced by older binaries
    /// (legacy: such a node never votes, exactly as before).
    #[serde(default)]
    pub(super) fenced_committed: Option<LogId<u64>>,
    // Issue #405 step 405-1: there is deliberately no term->leader
    // side map. WAL frame v3 carries the proposing leader id in
    // every frame, so every reconstructed `LogId` takes its leader
    // from the frame/record/header value — never fabricated.
}

pub(crate) struct RaftMetaFile {
    pub(super) path: PathBuf,
    pub(super) inner: Mutex<RaftMeta>,
    /// Group-commit state for disk persists (#332 round 3): the
    /// fsync wave in `persist_locked` runs WITHOUT `inner` held
    /// (see `persist_through`); concurrent updaters coalesce onto
    /// one wave instead of queueing a full fsync+rename+dir-sync
    /// each — under io saturation a single wave parks for seconds
    /// in D-state, and serial per-caller waves parked every
    /// core-awaited storage join (vote/term-leader/commit persists)
    /// behind N sequential waves, freezing election ticks.
    pub(super) persist_state: Mutex<PersistState>,
    persist_cond: std::sync::Condvar,
    counter: std::sync::atomic::AtomicU64,
    /// `save_committed` calls since the last durable persist (tiered
    /// persistence, Phase 7b): committed index advances on every
    /// commit, but only the in-memory value is read back on the hot
    /// path; the file is rewritten every 128 saves (and on any other
    /// `update`, which persists the whole meta including committed).
    /// A restart therefore replays at most 127 already-applied entries
    /// idempotently through the positional apply.
    pub(super) committed_since_persist: std::sync::atomic::AtomicU64,
}

/// Test-only persist-latency injector (see `persist_latest`).
#[cfg(test)]
pub(super) static TEST_PERSIST_DELAY_MS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Serializes the delay-injector tests against each other:
/// the injector is process-global, so parallel tests would clobber
/// each other's delay.
#[cfg(test)]
pub(super) static TEST_PERSIST_GATE: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Test-only count of group-commit waves started, per meta file
/// (#564): each `persist_latest` wave that runs the injected
/// delay increments its file's count once. Keyed by path because
/// the delay itself is process-global: in a whole-`--lib` run,
/// parallel raft tests also run waves through the delay, and a
/// single global count would attribute their waves to the burst
/// test (recorded waves=7 there). Group-commit evidence is the
/// wave COUNT for this file (event evidence), not a wall-clock
/// bound a loaded host cannot meet.
#[cfg(test)]
pub(super) static TEST_PERSIST_WAVES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<PathBuf, u64>>,
> = std::sync::LazyLock::new(|| std::sync::Mutex::new(std::collections::HashMap::new()));

#[cfg(test)]
pub(super) fn test_persist_waves_reset(path: &Path) {
    if let Ok(mut m) = TEST_PERSIST_WAVES.lock() {
        m.insert(path.to_path_buf(), 0);
    }
}

#[cfg(test)]
pub(super) fn test_persist_waves_for(path: &Path) -> u64 {
    TEST_PERSIST_WAVES
        .lock()
        .map(|m| m.get(path).copied().unwrap_or(0))
        .unwrap_or(0)
}

/// Group-commit bookkeeping for `RaftMetaFile` persists: seqs are
/// assigned in `persist_through` call order; a wave snapshots the
/// in-memory meta at wave start and, on completion, advances
/// `done` to the requested seq it covered and records that wave's
/// outcome for waiters.
#[derive(Default)]
pub(super) struct PersistState {
    requested: u64,
    done: u64,
    /// Highest wave seq whose persist SUCCEEDED (#332 round 4):
    /// waiters covered by a successful wave return Ok from this
    /// alone, never from a shared `last_error` a later wave may
    /// have overwritten after their wave completed.
    persisted_through: u64,
    pub(super) active: bool,
    last_error: Option<String>,
}

/// Test-only count of blocking-pool submissions made by
/// `save_committed`. A not-due commit must not submit at all.
#[cfg(test)]
pub(super) static TEST_SAVE_COMMITTED_BLOCKING_SPAWNS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

impl RaftMetaFile {
    pub(super) fn open(state: &ReplState) -> std::io::Result<Arc<Self>> {
        let path = meta_path(state);
        let meta = if path.exists() {
            let bytes = std::fs::read(&path)?;
            serde_json::from_slice::<RaftMeta>(&bytes)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?
        } else {
            RaftMeta::default()
        };
        Ok(Arc::new(RaftMetaFile {
            path,
            inner: Mutex::new(meta),
            persist_state: Mutex::new(PersistState::default()),
            persist_cond: std::sync::Condvar::new(),
            counter: std::sync::atomic::AtomicU64::new(0),
            committed_since_persist: std::sync::atomic::AtomicU64::new(0),
        }))
    }

    pub(super) fn snapshot(&self) -> RaftMeta {
        match self.inner.lock() {
            Ok(g) => g.clone(),
            Err(p) => p.into_inner().clone(),
        }
    }

    /// Last committed log index known to the local storage, or 0 when
    /// nothing has committed yet. `save_committed` updates the in-memory
    /// value on every commit (only the disk write is tiered), so this is
    /// current without asking the Raft core. It lets the watcher report
    /// `commit_index` without `with_raft_state()`: that call sends an
    /// external request to the core, whose `flush_metrics()` sends on the
    /// same metrics watch channel the watcher waits on, creating a
    /// self-sustaining wake ping-pong that pegged every idle node.
    pub(super) fn committed_index(&self) -> u64 {
        match self.inner.lock() {
            Ok(g) => g.committed.map(|l| l.index).unwrap_or(0),
            Err(p) => p.into_inner().committed.map(|l| l.index).unwrap_or(0),
        }
    }

    fn persist_locked(&self, meta: &RaftMeta) -> std::io::Result<()> {
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                let _ = std::fs::create_dir_all(parent);
            }
        }
        let body = serde_json::to_vec(meta)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let tmp = self
            .path
            .with_extension(format!("tmp-{}-{n}", std::process::id()));
        {
            let mut opts = std::fs::OpenOptions::new();
            opts.create(true).write(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut f = opts.open(&tmp)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
            }
            f.write_all(&body)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.path)?;
        // F-04: journal the rename so the purge marker is
        // power-loss durable before WAL compaction proceeds.
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                crate::partition::sync_dir(parent).map_err(|e| match e {
                    Error::Io(io) => io,
                    other => std::io::Error::other(other.to_string()),
                })?;
            }
        }
        Ok(())
    }

    /// Persist the latest meta WITHOUT holding `inner` across the
    /// fsync wave, group-committed (#332 round 3): under io
    /// saturation the `sync_all` + rename + dir-sync in
    /// `persist_locked` can park in D-state (`jbd2_log_wait_commit`)
    /// for seconds-to-minutes. Previously every `update()` caller
    /// waited for its OWN serialized wave behind `persist_mu`, so
    /// a burst of vote/term-leader/commit persists parked each
    /// core-awaited storage join behind N sequential waves and
    /// starved election ticks cluster-wide (round-3 trace: single
    /// waves measured 0.8–10.4 s on a bench host). Now the first caller
    /// becomes the persister for one wave; concurrent callers take
    /// a seq and wait on `persist_cond` for a wave covering it.
    /// One wave snapshots the newest in-memory meta, so the file
    /// always ends with the newest meta any completed caller
    /// produced, and a caller still only returns `Ok` after a
    /// persist covering its own update has completed (its update
    /// was applied under `inner` before it took its seq, and the
    /// covering wave snapshots `inner` after that seq was issued).
    fn persist_latest(&self) -> std::io::Result<()> {
        let my_seq = {
            let mut s = match self.persist_state.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            s.requested += 1;
            s.requested
        };
        self.persist_through(my_seq)
    }

    /// Wait until a persist wave covering `my_seq` has completed,
    /// becoming the persister if no wave is active. Surfacing the
    /// covering wave's error preserves the old contract: a failed
    /// fsync/dir-sync fails every caller it covered, and the next
    /// update retries with a fresh wave.
    fn persist_through(&self, my_seq: u64) -> std::io::Result<()> {
        loop {
            let wave_seq = {
                let mut s = match self.persist_state.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                if s.persisted_through >= my_seq {
                    return Ok(());
                }
                if s.done >= my_seq {
                    return match &s.last_error {
                        None => Ok(()),
                        Some(m) => Err(std::io::Error::other(m.clone())),
                    };
                }
                if s.active {
                    s = match self.persist_cond.wait(s) {
                        Ok(g) => g,
                        Err(p) => p.into_inner(),
                    };
                    continue;
                }
                s.active = true;
                s.requested
            };
            // Persister: if this thread panics mid-wave, release
            // the active flag so waiters retry as the next
            // persister instead of hanging on the condvar forever.
            struct PersistActiveGuard<'a>(&'a RaftMetaFile);
            impl Drop for PersistActiveGuard<'_> {
                fn drop(&mut self) {
                    let mut s = match self.0.persist_state.lock() {
                        Ok(g) => g,
                        Err(p) => p.into_inner(),
                    };
                    s.active = false;
                    drop(s);
                    self.0.persist_cond.notify_all();
                }
            }
            let _guard = PersistActiveGuard(self);
            // Test-only injected latency simulates a
            // minutes-long fsync park (0 in non-test builds).
            #[cfg(test)]
            {
                let ms = TEST_PERSIST_DELAY_MS.load(std::sync::atomic::Ordering::Relaxed);
                if ms > 0 {
                    if let Ok(mut m) = TEST_PERSIST_WAVES.lock() {
                        *m.entry(self.path.clone()).or_default() += 1;
                    }
                    std::thread::sleep(std::time::Duration::from_millis(ms));
                }
            }
            let meta = self.snapshot();
            let res = self.persist_locked(&meta);
            let err_msg = match &res {
                Ok(()) => None,
                Err(e) => Some(e.to_string()),
            };
            {
                let mut s = match self.persist_state.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                s.done = wave_seq;
                if err_msg.is_none() {
                    s.persisted_through = s.persisted_through.max(wave_seq);
                }
                s.last_error = err_msg;
                s.active = false;
            }
            self.persist_cond.notify_all();
            if wave_seq >= my_seq {
                return res;
            }
        }
    }

    pub(super) fn update<F: FnOnce(&mut RaftMeta)>(&self, f: F) -> std::io::Result<()> {
        {
            let mut g = match self.inner.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            f(&mut g);
        }
        let res = self.persist_latest();
        if res.is_ok() {
            self.committed_since_persist
                .store(0, std::sync::atomic::Ordering::Relaxed);
        }
        res
    }

    /// Tiered `save_committed` (Phase 7b), in-memory half: update
    /// the value and the since-persist counter, and report whether
    /// a disk persist is due (every 128th call, or when the
    /// committed index clears). This half touches no disk: it
    /// holds `inner` only for the assignment, and `inner` is never
    /// held across an fsync (`persist_latest` clones the snapshot
    /// and drops `inner` before `persist_locked`), so it is safe
    /// to run inline on an async worker. Vote/term-leader updates
    /// still persist immediately via [`Self::update`].
    fn note_committed(&self, committed: Option<LogId<u64>>) -> bool {
        let mut g = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        g.committed = committed;
        drop(g);
        let n = self
            .committed_since_persist
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        committed.is_none() || n.is_multiple_of(128)
    }

    /// Tiered `save_committed`, disk half: persist the latest meta
    /// (off-lock, see `persist_latest`). The since-persist counter
    /// is reset only after a successful persist, so a failed
    /// persist leaves the count intact for the next due save.
    fn persist_committed_due(&self) -> std::io::Result<()> {
        let res = self.persist_latest();
        if res.is_ok() {
            self.committed_since_persist
                .store(0, std::sync::atomic::Ordering::Relaxed);
        }
        res
    }
}

fn meta_path(state: &ReplState) -> PathBuf {
    let root = state.root();
    if !root.as_os_str().is_empty() {
        if let (Some(parent), Some(name)) = (root.parent(), root.file_name()) {
            return parent.join(format!("{}.raft_meta.json", name.to_string_lossy()));
        }
        return root.join(".raft_meta.json");
    }
    // In-memory engine with an explicit WAL dir: sibling of the wal dir.
    let wal = state.wal_dir();
    match (wal.parent(), wal.file_name()) {
        (Some(p), Some(n)) => p.join(format!("{}.raft_meta.json", n.to_string_lossy())),
        _ => PathBuf::from("raft_meta.json"),
    }
}

// ---------------------------------------------------------------------
// Entry <-> WAL record conversion
// ---------------------------------------------------------------------

pub(super) fn make_log_id(term: u64, leader_node: u64, index: u64) -> LogId<u64> {
    LogId::new(CommittedLeaderId::new(term, leader_node), index)
}

pub(super) fn entry_to_record(
    entry: &RaftEntry,
) -> std::result::Result<LogRecord, StorageError<u64>> {
    let kind = match &entry.payload {
        EntryPayload::Blank => RecordKind::Noop,
        EntryPayload::Normal(data) => {
            if data.0.is_empty() {
                return Err(io_subject(
                    openraft::ErrorSubject::Log(entry.log_id),
                    openraft::ErrorVerb::Write,
                    "empty RaftData payload".to_string(),
                ));
            }
            let kind_byte = data.0[0];
            decode_payload(kind_byte, &data.0[1..]).map_err(|e| {
                io_subject(
                    openraft::ErrorSubject::Log(entry.log_id),
                    openraft::ErrorVerb::Write,
                    format!("bad Normal payload: {e}"),
                )
            })?
        }
        EntryPayload::Membership(m) => {
            let bytes = serde_json::to_vec(m).map_err(|e| {
                io_subject(
                    openraft::ErrorSubject::Log(entry.log_id),
                    openraft::ErrorVerb::Write,
                    format!("membership serialize: {e}"),
                )
            })?;
            RecordKind::RaftMembership { bytes }
        }
    };
    Ok(LogRecord::new_with_leader(
        entry.log_id.index.saturating_add(1),
        entry.log_id.leader_id.term,
        entry.log_id.leader_id.node_id,
        kind,
    ))
}

pub(super) fn record_to_entry(
    rec: &LogRecord,
) -> std::result::Result<RaftEntry, StorageError<u64>> {
    let log_id = make_log_id(rec.term, rec.leader, rec.seq.saturating_sub(1));
    let payload = match &rec.kind {
        RecordKind::Noop => EntryPayload::Blank,
        RecordKind::RaftMembership { bytes } => {
            let m: Membership<u64, BasicNode> = serde_json::from_slice(bytes).map_err(|e| {
                io_subject(
                    openraft::ErrorSubject::Log(log_id),
                    openraft::ErrorVerb::Read,
                    format!("membership deserialize: {e}"),
                )
            })?;
            EntryPayload::Membership(m)
        }
        other => {
            let body = encode_payload(other).map_err(|e| {
                io_subject(
                    openraft::ErrorSubject::Log(log_id),
                    openraft::ErrorVerb::Read,
                    format!("encode record: {e}"),
                )
            })?;
            let mut data = Vec::with_capacity(1 + body.len());
            data.push(kind_byte_of(other));
            data.extend_from_slice(&body);
            EntryPayload::Normal(RaftData(data))
        }
    };
    Ok(RaftEntry { log_id, payload })
}

/// Build a log entry directly from a stored WAL frame's bytes
/// (`[len u32][crc u32][term u64][leader u64][seq u64][kind u8|flag][payload]`, v3),
/// skipping the decode-payload → re-encode-payload round trip of
/// [`record_to_entry`]: for `Normal` kinds the Raft entry payload is
/// `[kind u8][payload]`, which is exactly the frame's kind+payload
/// slice with the version flag masked off. Returns `None` for
/// anything the fast path does not prove equivalent to the decode
/// path (short/mismatched length, CRC mismatch, header seq != the
/// indexed seq the caller asked for, `Noop` is handled, membership
/// kinds need the parsed [`Membership`] the decode path produces) —
/// the caller then falls back to `read_at` + `record_to_entry` for
/// that seq, preserving the old semantics (including its errors)
/// byte-for-byte. Length and CRC are validated exactly as
/// `decode_frame` does, so a corrupt frame never takes the fast path.
pub(super) fn raw_frame_to_entry(frame: &[u8], expected_seq: u64) -> Option<RaftEntry> {
    if frame.len() < 33 {
        return None;
    }
    let len = u32::from_le_bytes(frame[0..4].try_into().ok()?) as usize;
    if frame.len() != 4 + len || len < 29 {
        return None;
    }
    let crc_stored = u32::from_le_bytes(frame[4..8].try_into().ok()?);
    if super::super::log::crc32c(&frame[8..]) != crc_stored {
        return None;
    }
    if frame[32] & super::super::log::FRAME_VERSION_V3_FLAG == 0 {
        return None;
    }
    let term = u64::from_le_bytes(frame[8..16].try_into().ok()?);
    let leader = u64::from_le_bytes(frame[16..24].try_into().ok()?);
    let seq = u64::from_le_bytes(frame[24..32].try_into().ok()?);
    if seq != expected_seq {
        return None;
    }
    let kind_byte = frame[32] & 0x3F;
    // A CRC-valid frame can still carry an unknown kind (forged payload,
    // or a future version whose kind byte decoding changed). The slow
    // path rejects those at `decode_payload`; refuse them here too so a
    // bad frame never leaves the leader as a Raft entry (where the
    // failure would surface on every follower instead).
    if kind_byte == 0 || kind_byte > KIND_DELETE_ABORT {
        return None;
    }
    let log_id = make_log_id(term, leader, seq.saturating_sub(1));
    let payload = match kind_byte {
        KIND_NOOP => EntryPayload::Blank,
        KIND_RAFT_MEMBERSHIP => return None,
        _ => {
            let mut data = frame[32..].to_vec();
            data[0] = kind_byte;
            EntryPayload::Normal(RaftData(data))
        }
    };
    Some(RaftEntry { log_id, payload })
}

pub(super) fn io_subject(
    subject: openraft::ErrorSubject<u64>,
    verb: openraft::ErrorVerb,
    msg: String,
) -> StorageError<u64> {
    StorageError::from_io_error(subject, verb, std::io::Error::other(msg))
}

pub(super) fn map_storage_err(
    e: Error,
    subject: openraft::ErrorSubject<u64>,
    verb: openraft::ErrorVerb,
) -> StorageError<u64> {
    match e {
        Error::Io(ioe) => StorageError::from_io_error(subject, verb, ioe),
        other => io_subject(subject, verb, other.to_string()),
    }
}

fn get_wal(state: &ReplState) -> std::result::Result<Arc<Wal>, StorageError<u64>> {
    state.wal().ok_or_else(|| {
        io_subject(
            openraft::ErrorSubject::Store,
            openraft::ErrorVerb::Read,
            "WAL not open on this node".to_string(),
        )
    })
}

fn last_log_id_of(
    state: &ReplState,
    meta: &RaftMeta,
) -> std::result::Result<Option<LogId<u64>>, StorageError<u64>> {
    let wal = match state.wal() {
        Some(w) => w,
        None => return Ok(meta.purged.or(meta.snapshot)),
    };
    let last = wal.last_seq();
    if last == 0 {
        return Ok(meta.purged.or(meta.snapshot));
    }
    let index = last.saturating_sub(1);
    if let Some((term, leader)) = wal.term_leader_at(last) {
        return Ok(Some(make_log_id(term, leader, index)));
    }
    // Degenerate hole (index has no entry for a seq `last_seq` claims):
    // a persisted whole LogId at this index is the only truthful
    // remaining source. With neither, fail loud — issue #405 forbids
    // inventing a leader (no `(current term, 0)` fabrication).
    for persisted in [meta.purged, meta.snapshot].into_iter().flatten() {
        if persisted.index == index {
            return Ok(Some(persisted));
        }
    }
    Err(io_subject(
        openraft::ErrorSubject::LogIndex(index),
        openraft::ErrorVerb::Read,
        format!(
            "no frame or persisted LogId for last WAL seq {last}: leader unknown, refusing to fabricate"
        ),
    ))
}

/// The highest log id whose entries are provably reflected in the
/// state machine and may safely be reported as purged: the maximum
/// (by index) of the persisted purge marker, a fully installed
/// snapshot, and — for the install crash window — a snapshot whose
/// WAL floor already sits exactly at its base (WAL reset step
/// completed, purged marker not yet persisted).
///
/// Openraft only ever purges up to a snapshot's last log id, and a
/// snapshot is built only after the column files are flushed
/// (`create_snapshot`) or installed from verified, synced files, so
/// every entry at or below this coverage is durable in the state
/// machine. `applied_state` relies on that invariant to clamp a
/// stale persisted applied watermark (see there).
pub(super) fn purged_log_id_of(
    state: &ReplState,
    meta: &RaftMeta,
) -> std::result::Result<Option<LogId<u64>>, StorageError<u64>> {
    let mut best = meta.purged;
    if let Some(s) = meta.snapshot_installed {
        if best.map(|b| s.index > b.index).unwrap_or(true) {
            best = Some(s);
        }
    }
    if let Some(s) = meta.snapshot {
        // Snapshot installed (WAL reset to the snapshot seq) but the
        // purged marker not yet persisted (crash window in
        // install_snapshot): the wal floor then sits exactly one
        // past the snapshot, i.e. raft index == first_seq - 2. This
        // must be considered even when an older purged marker
        // exists; taking the max by index does so.
        if let Some(wal) = state.wal() {
            let first = wal.first_seq();
            if first >= 2 && s.index == first - 2 && best.map(|b| s.index > b.index).unwrap_or(true)
            {
                best = Some(s);
            }
        }
    }
    Ok(best)
}

/// Scan retained WAL entries for the newest membership at or below
/// `upto`, seeded with the persisted membership. Used at startup and
/// snapshot build so a crash between column-apply and meta persist
/// still recovers the right membership from the log itself.
pub(super) fn scan_membership(
    state: &ReplState,
    meta: &RaftMeta,
    upto: u64,
) -> StoredMembership<u64, BasicNode> {
    let mut best: StoredMembership<u64, BasicNode> = meta.membership.clone().unwrap_or_default();
    let wal = match state.wal() {
        Some(w) => w,
        None => return best,
    };
    // `upto` is a WAL seq; scan wal seqs after the persisted
    // membership's wal seq (= raft index + 1).
    let from = match best.log_id() {
        Some(l) => l.index.saturating_add(2).max(wal.first_seq()),
        None => wal.first_seq(),
    };
    // One file open per segment, not one per record. A restarted node
    // with an uncompacted WAL can have tens of thousands of records
    // above its persisted membership; `Wal::read_at` reopens the
    // segment each time and took ~129 s for ~12.7k records on the
    // soak host (harness timeout: 40 s). The scan only needs the
    // membership frames, but it still has to walk every record to find
    // them, so make that walk cheap. Any decode error is ignored here
    // (as before) to keep startup tolerant of a torn tail.
    let _ = wal.for_each_in_range(from, upto.min(wal.last_seq()), |rec| {
        if let RecordKind::RaftMembership { bytes } = &rec.kind {
            if let Ok(m) = serde_json::from_slice::<Membership<u64, BasicNode>>(bytes) {
                best = StoredMembership::new(
                    Some(make_log_id(rec.term, rec.leader, rec.seq.saturating_sub(1))),
                    m,
                );
            }
        }
    });
    best
}

// ---------------------------------------------------------------------
// Log store
// ---------------------------------------------------------------------

pub struct RaftLogStore {
    pub(super) state: Arc<ReplState>,
    pub(super) meta: Arc<RaftMetaFile>,
}

impl RaftLogStore {
    pub(crate) fn new(state: Arc<ReplState>, meta: Arc<RaftMetaFile>) -> Self {
        RaftLogStore { state, meta }
    }

    fn reader(&self) -> RaftLogReaderImpl {
        RaftLogReaderImpl {
            state: Arc::clone(&self.state),
            meta: Arc::clone(&self.meta),
        }
    }
}

pub struct RaftLogReaderImpl {
    pub(super) state: Arc<ReplState>,
    pub(super) meta: Arc<RaftMetaFile>,
}

impl RaftLogReaderImpl {
    fn fetch_range(
        &self,
        start: u64,
        end_exclusive: u64,
    ) -> std::result::Result<Vec<RaftEntry>, StorageError<u64>> {
        let wal = match self.state.wal() {
            Some(w) => w,
            None => return Ok(Vec::new()),
        };
        let meta = self.meta.snapshot();
        // Range is in Raft indexes; WAL seq = index + 1. The first
        // retained wal seq is max(purged raft index + 2, wal floor).
        // The purge floor must be the same coverage `get_log_state`
        // reports (including the snapshot-install crash window), or
        // startup re-apply and the reader disagree on the window.
        let purged = purged_log_id_of(&self.state, &meta)?;
        let purged_floor_wal = purged.map(|l| l.index.saturating_add(2)).unwrap_or(1);
        let floor = purged_floor_wal.max(wal.first_seq());
        let from = start.saturating_add(1).max(floor);
        let to = end_exclusive
            .saturating_add(1)
            .min(wal.last_seq().saturating_add(1));
        if from >= to {
            return Ok(Vec::new());
        }
        // One span read for the whole range (one file open per
        // segment) instead of an open+seek+decode per entry, and
        // entries are sliced straight from the stored frame bytes
        // (see `raw_frame_to_entry`): this fetch runs on the leader
        // for every follower stream on every replication round, so
        // the old per-entry open + payload decode + re-encode sat
        // directly on the commit path. Anything the fast path does
        // not prove equivalent falls back to the per-entry decode
        // path below, with identical results and errors.
        let frames = wal.read_range_raw(from, to - 1).map_err(|e| {
            map_storage_err(
                e,
                openraft::ErrorSubject::LogIndex(from),
                openraft::ErrorVerb::Read,
            )
        })?;
        let mut out = Vec::with_capacity(frames.len());
        for (i, frame) in frames.iter().enumerate() {
            let seq = from + i as u64;
            match raw_frame_to_entry(frame, seq) {
                Some(entry) => out.push(entry),
                None => match wal.read_at(seq) {
                    Ok(Some(rec)) => out.push(record_to_entry(&rec)?),
                    Ok(None) => break,
                    Err(e) => {
                        return Err(map_storage_err(
                            e,
                            openraft::ErrorSubject::LogIndex(seq),
                            openraft::ErrorVerb::Read,
                        ))
                    }
                },
            }
        }
        Ok(out)
    }
}

/// Approximate length of a log entry's JSON wire form, for the
/// AppendEntries batch bound in `limited_get_log_entries`. Replaces
/// a full `serde_json::to_vec(entry)` per entry per poll (which
/// base64-encodes every payload just to measure it, then discards
/// the bytes). This is a heuristic cap, not a protocol limit: the
/// estimate only needs the right order of magnitude — `Normal`
/// payloads are base64 strings (4⌈n/3⌉ chars) inside a small
/// LogId/payload envelope, so payload length × 4/3 + a fixed
/// allowance tracks the real serialized size closely. Membership
/// entries are rare and small; measure those exactly.
pub(super) fn estimated_entry_wire_len(entry: &RaftEntry) -> usize {
    const ENVELOPE: usize = 128;
    match &entry.payload {
        EntryPayload::Normal(data) => data.0.len().saturating_mul(4) / 3 + ENVELOPE,
        EntryPayload::Blank => ENVELOPE,
        EntryPayload::Membership(m) => {
            serde_json::to_vec(m).map_or(ENVELOPE, |v| v.len()) + ENVELOPE
        }
    }
}

impl RaftLogReader<TypeConfig> for RaftLogReaderImpl {
    async fn try_get_log_entries<
        RB: std::ops::RangeBounds<u64> + Clone + std::fmt::Debug + openraft::OptionalSend,
    >(
        &mut self,
        range: RB,
    ) -> std::result::Result<Vec<RaftEntry>, StorageError<u64>> {
        let start = match range.start_bound() {
            Bound::Included(&s) => s,
            Bound::Excluded(&s) => s.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&e) => e.saturating_add(1),
            Bound::Excluded(&e) => e,
            Bound::Unbounded => u64::MAX,
        };
        self.fetch_range(start, end)
    }

    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> std::result::Result<Vec<RaftEntry>, StorageError<u64>> {
        // Bound the serialized batch (count and bytes): a newly
        // elected leader's streams start from `prev = None` and
        // would otherwise send the WHOLE log — many large insert
        // entries — as one AppendEntries RPC. That RPC's
        // serialize + transmit + follower parse/WAL-append exceeds
        // the heartbeat-bound RPC TTL under load; openraft's outer
        // timeout cancels it mid-flight, the follower's ack never
        // reaches the leader, `matched` never advances and commit
        // freezes (the visibility test measured exactly this
        // livelock: terms climbing, commit stuck, SM never
        // applying). Bounded batches let each ack land within the
        // TTL so progress accumulates entry by entry. The stream
        // advances `next_index` by the last entry returned, so a
        // short return is in-contract for `limited_*`.
        const MAX_BATCH_BYTES: usize = 256 * 1024;
        const MAX_BATCH_ENTRIES: usize = 32;
        let prof = RaftProfileTimer::new();
        // Fetch at most one batch's worth up front (the count bound
        // below): reading hundreds of WAL entries (one file open +
        // decode + re-encode per entry) only to truncate to 32
        // after measuring each serialized form wasted most of a
        // catch-up poll.
        let capped = end.min(start.saturating_add(MAX_BATCH_ENTRIES as u64));
        let mut entries = self.fetch_range(start, capped)?;
        let mut total: usize = 0;
        let mut keep = entries.len();
        for (i, entry) in entries.iter().enumerate() {
            total += estimated_entry_wire_len(entry);
            if total > MAX_BATCH_BYTES {
                // Keep at least one entry even if it alone busts
                // the byte budget: a single entry must be
                // sendable for progress to be possible at all.
                keep = i.max(1);
                break;
            }
        }
        entries.truncate(keep);
        prof.record(RAFT_PROFILE_LEADER_FETCH);
        Ok(entries)
    }
}

impl RaftLogReader<TypeConfig> for RaftLogStore {
    async fn try_get_log_entries<
        RB: std::ops::RangeBounds<u64> + Clone + std::fmt::Debug + openraft::OptionalSend,
    >(
        &mut self,
        range: RB,
    ) -> std::result::Result<Vec<RaftEntry>, StorageError<u64>> {
        let mut reader = self.reader();
        reader.try_get_log_entries(range).await
    }

    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> std::result::Result<Vec<RaftEntry>, StorageError<u64>> {
        let mut reader = self.reader();
        reader.limited_get_log_entries(start, end).await
    }
}

impl RaftLogStorage<TypeConfig> for RaftLogStore {
    type LogReader = RaftLogReaderImpl;

    async fn get_log_state(
        &mut self,
    ) -> std::result::Result<openraft::LogState<TypeConfig>, StorageError<u64>> {
        let meta = self.meta.snapshot();
        let last = last_log_id_of(&self.state, &meta)?;
        let purged = purged_log_id_of(&self.state, &meta)?;
        Ok(openraft::LogState {
            last_purged_log_id: purged,
            last_log_id: last.or(purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.reader()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> std::result::Result<(), StorageError<u64>> {
        let v = *vote;
        // Off the async worker: the meta persist fsyncs, and under
        // io saturation parks in D-state — on a runtime worker that
        // starves the Raft core itself. (Issue #405: the vote no
        // longer seeds any term->leader map; frame v3 carries the
        // leader id, so a pre-vote can never poison a LogId.)
        let meta = Arc::clone(&self.meta);
        tokio::task::spawn_blocking(move || meta.update(|m| m.vote = Some(v)))
            .await
            .map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Vote,
                    openraft::ErrorVerb::Write,
                    std::io::Error::other(format!("meta persist task panicked: {e}")),
                )
            })?
            .map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Vote,
                    openraft::ErrorVerb::Write,
                    e,
                )
            })
    }

    async fn read_vote(&mut self) -> std::result::Result<Option<Vote<u64>>, StorageError<u64>> {
        Ok(self.meta.snapshot().vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<u64>>,
    ) -> std::result::Result<(), StorageError<u64>> {
        // Tiered persistence (see `RaftMetaFile::note_committed`):
        // most calls are a brief in-memory update with no disk
        // work, so they return inline without a blocking-pool hop.
        // Only a due persist (every 128th call, or a clear) fsyncs,
        // and that runs on a blocking thread via `spawn_blocking`
        // so the fsync parks off the async worker; the caller
        // still awaits it before returning.
        if !self.meta.note_committed(committed) {
            return Ok(());
        }
        #[cfg(test)]
        TEST_SAVE_COMMITTED_BLOCKING_SPAWNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let meta = Arc::clone(&self.meta);
        tokio::task::spawn_blocking(move || meta.persist_committed_due())
            .await
            .map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Store,
                    openraft::ErrorVerb::Write,
                    std::io::Error::other(format!("meta persist task panicked: {e}")),
                )
            })?
            .map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Store,
                    openraft::ErrorVerb::Write,
                    e,
                )
            })
    }

    async fn read_committed(
        &mut self,
    ) -> std::result::Result<Option<LogId<u64>>, StorageError<u64>> {
        Ok(self.meta.snapshot().committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: openraft::storage::LogFlushed<TypeConfig>,
    ) -> std::result::Result<(), StorageError<u64>>
    where
        I: IntoIterator<Item = RaftEntry> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        let entries: Vec<RaftEntry> = entries.into_iter().collect();
        // Issue #405: no term->leader persist before the WAL write —
        // frame v3 stamps each entry's leader node id (from its
        // `LogId`, via `entry_to_record`) into the frame itself, so a
        // restarted node reconstructs identical LogIds from the WAL
        // alone and the per-append meta persist wave is gone.
        let wal = match get_wal(&self.state) {
            Ok(w) => w,
            Err(e) => {
                callback.log_io_completed(Err(std::io::Error::other(e.to_string())));
                return Err(e);
            }
        };
        let first_log_id = entries.first().map(|en| en.log_id);
        // WAL append + fsync on a blocking thread: running it inline
        // parks an async worker for the full sync duration, which
        // under load starves heartbeat/RPC timers on the shared
        // runtime and blows the heartbeat-bound AppendEntries TTL.
        let prof_total = RaftProfileTimer::new();
        let append_res = {
            let wal = Arc::clone(&wal);
            tokio::task::spawn_blocking(move || -> std::result::Result<(), Error> {
                let prof_wal = RaftProfileTimer::new();
                // Remember the pre-append tail so a failed append (e.g. an
                // fsync failure after the frames were written) can be
                // rolled back: fail-stop must never leave an unacked,
                // unsynced batch in the log where a restarted node could
                // later commit it. Entries already present before this
                // call (append_at Ok(false)) are untouched.
                let prev_last = wal.last_seq();
                let mut failure: Option<Error> = None;
                let mut appended_through: u64 = 0;
                for entry in &entries {
                    let rec = match entry_to_record(entry) {
                        Ok(r) => r,
                        Err(se) => {
                            failure = Some(Error::Io(std::io::Error::other(se.to_string())));
                            break;
                        }
                    };
                    match wal.append_at(&rec) {
                        Ok(true) => appended_through = rec.seq,
                        Ok(false) => {}
                        Err(e) => {
                            failure = Some(e);
                            break;
                        }
                    }
                }
                // Every quorum-counted entry must be fsynced before the
                // callback (and therefore any AppendEntries success or
                // commit advancement) reports it durable. Skip the
                // wait when this call appended nothing new (empty
                // append, or a replication retry whose entries are
                // all duplicates): those bytes were already fsynced
                // by the call that first appended them, and a
                // redundant sync on every retry delays the ack past
                // the heartbeat-bound RPC TTL under load, stalling
                // commit advancement.
                //
                // The wait goes through the group-commit flusher
                // (`wait_synced_through`), NOT an explicit `wal.sync()`:
                // `append_at` already notified the flusher, which
                // fsyncs off-lock, so an explicit sync here took a
                // SECOND fsync of the same bytes while holding the WAL
                // inner lock (blocking appends and replication reads
                // behind it). Waiting on the flusher's synced_seq
                // costs exactly one fsync wave, coalesces with any
                // concurrent appends' fsync, and still surfaces
                // fsync faults promptly (fail-stop, below). Under
                // `WalSync::Always` the inline sync in `append_at`
                // already covered the tail, so the wait returns at
                // once.
                prof_wal.record(RAFT_PROFILE_LOG_APPEND_WAL);
                if failure.is_none() && appended_through > 0 {
                    let prof_sync = RaftProfileTimer::new();
                    if let Err(e) = wal.wait_synced_through(appended_through) {
                        failure = Some(e);
                    }
                    prof_sync.record(RAFT_PROFILE_LOG_APPEND_SYNCWAIT);
                }
                if let Some(e) = failure {
                    if wal.last_seq() > prev_last {
                        // F4: never swallow a truncate error here. The
                        // WAL must not be left in a partially truncated
                        // state while the original error is returned as
                        // if the cleanup succeeded.
                        if let Err(te) = wal.truncate_after(prev_last) {
                            return Err(Error::Io(std::io::Error::other(format!(
                                "raft log truncate cleanup failed: {te}; original failure: {e}"
                            ))));
                        }
                    }
                    return Err(e);
                }
                Ok(())
            })
            .await
        };
        prof_total.record(RAFT_PROFILE_LOG_APPEND_TOTAL);
        let append_res = match append_res {
            Ok(r) => r,
            Err(join_err) => Err(Error::Io(std::io::Error::other(format!(
                "raft log append task panicked: {join_err}"
            )))),
        };
        match append_res {
            Ok(()) => {
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(e) => {
                crate::log_line!(
                    "esuyo-server: raft log append failed (first log_id={first_log_id:?}): {e}"
                );
                let ioe = match &e {
                    Error::Io(ioe) => std::io::Error::new(
                        ioe.kind(),
                        format!("raft log append/sync failed: {ioe}"),
                    ),
                    other => std::io::Error::other(format!("raft log append/sync failed: {other}")),
                };
                let subject = first_log_id
                    .map(openraft::ErrorSubject::Log)
                    .unwrap_or(openraft::ErrorSubject::Logs);
                let se = StorageError::from_io_error(subject, openraft::ErrorVerb::Write, ioe);
                callback.log_io_completed(Err(std::io::Error::other(se.to_string())));
                Err(se)
            }
        }
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> std::result::Result<(), StorageError<u64>> {
        let wal = get_wal(&self.state)?;
        // Already-purged region: nothing retained to truncate.
        if let Some(w) = self.state.wal() {
            if log_id.index + 1 < w.first_seq() {
                return Ok(());
            }
        }
        // Keep raft indexes < log_id.index == wal seqs <= log_id.index
        // (wal seq = raft index + 1), i.e. truncate_after(log_id.index)
        // in wal-seq terms; log_id.index == 0 clears the whole log.
        // Blocking WAL fs work runs on a blocking thread: running it
        // inline parks an async worker (the Raft core task) for the
        // full unlink/fsync duration.
        let joined = tokio::task::spawn_blocking(move || wal.truncate_after(log_id.index)).await;
        match joined {
            Ok(r) => r.map_err(|e| {
                map_storage_err(
                    e,
                    openraft::ErrorSubject::Log(log_id),
                    openraft::ErrorVerb::Delete,
                )
            }),
            Err(e) => Err(map_storage_err(
                Error::Io(std::io::Error::other(format!("truncate task failed: {e}"))),
                openraft::ErrorSubject::Log(log_id),
                openraft::ErrorVerb::Delete,
            )),
        }
    }

    async fn purge(&mut self, log_id: LogId<u64>) -> std::result::Result<(), StorageError<u64>> {
        // Blocked applied_seq clamp (design §5.2): never purge at or
        // past the earliest seq of a still-open TX — restart replay
        // must rebuild the tx registry from the log. Snapshot-gated
        // purge targets are normally `<= applied` (already blocked),
        // so this is defensive: refuse (pretend success; a later
        // purge after the tx resolves reclaims the space).
        let blocked = self.state.blocked_before_seq();
        if blocked > 0 && log_id.index.saturating_add(1) >= blocked {
            return Ok(());
        }
        let wal = get_wal(&self.state)?;
        // Phase 7f: persist the purged marker BEFORE compacting the
        // WAL. The old order (compact, then persist) had a crash
        // window: a kill between the two left meta.purged behind the
        // WAL floor, and the restarted node failed startup with
        // "expected log entries [purged+1, last], got [None, None)"
        // (observed on a reused repro dir: purge to 391 compacted,
        // kill landed before meta.purged=391 persisted, restart read
        // meta.purged=327 against a WAL floored at 393). Meta ahead
        // of the WAL is the safe direction: the records are still
        // there on restart and a later purge reclaims them.
        //
        // The applied watermark must be durable BEFORE the entries
        // it covers are destroyed, for the same reason: the
        // persisted `.repl_state` applied_seq otherwise lags the
        // in-memory value for a whole stable term (it is only
        // fsynced opportunistically), and a SIGKILLed node would
        // restart reporting an applied index below the purge
        // point. Openraft then tries to re-apply
        // `(applied, committed]` from a WAL whose floor has moved
        // past those entries and fail-stops startup with
        // "Failed to get log entries, expected index: [N, N+64),
        // got [None, None)" — permanently, on every relaunch.
        // The purge target is snapshot-gated by Openraft
        // (purge_upto <= snapshot_last_log_id <= applied), and the
        // startup-cleanup caller purges to `applied_state`, so
        // persisting at least the target watermark never claims
        // entries the state machine does not hold; the clamp in
        // `applied_state` covers state already damaged this way.
        // Blocking side effects (state fsync, tree sync, meta
        // fsync, WAL compaction unlinks) on a blocking thread, in
        // that order: inline they park the Raft core's async
        // worker for the full fsync duration.
        let state = Arc::clone(&self.state);
        let meta = Arc::clone(&self.meta);
        let joined = tokio::task::spawn_blocking(move || {
            state
                .set_applied_persisted(log_id.index.saturating_add(1))
                .map_err(|e| {
                    map_storage_err(
                        e,
                        openraft::ErrorSubject::Log(log_id),
                        openraft::ErrorVerb::Write,
                    )
                })?;
            // Purge raft indexes <= log_id.index == wal seqs <= index+1:
            // compact_before deletes wal seqs < index+2. #234: the
            // snapshot gate alone does not prove the local column
            // files are power-loss durable (the snapshot copy reads
            // page-cache bytes; a power loss can still lose the
            // column tail while the WAL is already purged). Sync
            // the data tree and certify up to the purge target
            // first, then clamp the deletion to
            // `retention_floor_cap` like every other path.
            // No sidecar refresh here (see
            // `sync_tree_and_mark_synced_to`): creating
            // `.checksums` files only on this node would break
            // the byte-identical-tree invariant snapshot-installed
            // followers are compared against.
            //
            // #400: the sync must also come BEFORE the purged
            // marker is recorded. That marker is the coverage
            // `applied_state` clamps the reported applied index UP
            // to, trusting it as proof entries survived; recording
            // it before the sync certifies the target would let a
            // crash+power-loss in between skip re-delivery of
            // entries whose column tail never reached disk. A
            // failed sync therefore pretends success without
            // recording coverage or compacting (a later purge
            // retries; the WAL records stay for re-delivery, and
            // the meanwhile-persisted applied watermark above the
            // old synced floor is clamped back down at startup by
            // `applied_state`). The marker still precedes the
            // compaction below, preserving the marker-ahead-of-WAL
            // crash window the phase-7f comment above requires.
            if !state.sync_tree_and_mark_synced_to(log_id.index.saturating_add(1)) {
                return Ok(());
            }
            let lid = log_id;
            meta.update(|m| m.purged = Some(lid)).map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Log(log_id),
                    openraft::ErrorVerb::Write,
                    e,
                )
            })?;
            let before = log_id
                .index
                .saturating_add(2)
                .min(state.retention_floor_cap());
            wal.compact_before(before).map_err(|e| {
                map_storage_err(
                    e,
                    openraft::ErrorSubject::Log(log_id),
                    openraft::ErrorVerb::Delete,
                )
            })
        })
        .await;
        match joined {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e),
            Err(e) => Err(map_storage_err(
                Error::Io(std::io::Error::other(format!("purge task failed: {e}"))),
                openraft::ErrorSubject::Log(log_id),
                openraft::ErrorVerb::Delete,
            )),
        }
    }
}
