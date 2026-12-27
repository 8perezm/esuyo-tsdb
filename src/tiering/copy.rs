use super::*;

pub(super) fn path_contains_tab_newline(path: &Path) -> bool {
    let s = path.to_string_lossy();
    s.contains('\t') || s.contains('\n') || s.contains('\r')
}

/// Map destination permission/read-only errors to a clear
/// `TierUnavailable` (pg SQLSTATE 58030) instead of a raw EACCES (R3).
pub(super) fn map_move_permission_error(e: Error, target: &str, date: Date) -> Error {
    match e {
        Error::Io(io)
            if io.kind() == std::io::ErrorKind::PermissionDenied
                || matches!(io.raw_os_error(), Some(1) | Some(13) | Some(30)) =>
        {
            tier_unavailable(format!(
                "tier {target:?} cannot store partition {date}: destination is not \
                 writable or unavailable ({io})"
            ))
        }
        other => other,
    }
}

/// Whether a relative path inside a date tree is an append-only base
/// column file (safe to catch up by copying only the tail). Dot-files
/// and `CURRENT` are metadata (overlays, pointers, schema, generation
/// pointer, segments, staging) and are always re-copied in full.
fn is_append_only_data_rel(rel: &Path) -> bool {
    for comp in rel.components() {
        let s = comp.as_os_str().to_string_lossy();
        if s.starts_with('.') || s == crate::partition::CURRENT_FILE {
            return false;
        }
    }
    true
}

fn copy_file_full(src: &Path, dst: &Path, meta: &fs::Metadata) -> Result<u64> {
    let mut input = File::open(src)?;
    let mut output = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(dst)?;
    output.set_permissions(meta.permissions())?;
    let mut buf = [0u8; 256 * 1024];
    let mut copied = 0u64;
    loop {
        let n = input.read(&mut buf)?;
        if n == 0 {
            break;
        }
        output.write_all(&buf[..n])?;
        copied = copied.saturating_add(n as u64);
    }
    output.sync_all()?;
    Ok(copied)
}

fn copy_file_tail(
    src: &Path,
    dst: &Path,
    meta: &fs::Metadata,
    have: u64,
    src_len: u64,
) -> Result<u64> {
    if src_len < have {
        return copy_file_full(src, dst, meta);
    }
    if src_len == have {
        // Ensure permission bits match without rewriting bytes.
        fs::set_permissions(dst, meta.permissions())?;
        return Ok(0);
    }
    let mut input = File::open(src)?;
    let mut output = OpenOptions::new().write(true).open(dst)?;
    output.set_permissions(meta.permissions())?;
    input.seek(SeekFrom::Start(have))?;
    output.seek(SeekFrom::Start(have))?;
    let mut buf = [0u8; 256 * 1024];
    let mut remaining = src_len - have;
    let mut copied = 0u64;
    while remaining > 0 {
        let want = (buf.len() as u64).min(remaining) as usize;
        let n = input.read(&mut buf[..want])?;
        if n == 0 {
            break;
        }
        output.write_all(&buf[..n])?;
        remaining -= n as u64;
        copied = copied.saturating_add(n as u64);
    }
    output.sync_all()?;
    Ok(copied)
}

fn sync_dir_incremental(sdir: &Path, ddir: &Path, rel: &Path, copied: &mut u64) -> Result<()> {
    let s_meta = fs::symlink_metadata(sdir)?;
    if !ddir.is_dir() {
        if ddir.exists() {
            remove_file_if_exists(ddir)?;
        }
        fs::create_dir_all(ddir)?;
    }
    fs::set_permissions(ddir, s_meta.permissions())?;
    let mut src_names: HashSet<OsString> = HashSet::new();
    let mut entries: Vec<fs::DirEntry> = fs::read_dir(sdir)?.flatten().collect();
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let name = entry.file_name();
        src_names.insert(name.clone());
        let sp = entry.path();
        let dp = ddir.join(&name);
        let rel_p = rel.join(&name);
        let meta = fs::symlink_metadata(&sp)?;
        if meta.is_dir() {
            if dp.exists() && !dp.is_dir() {
                remove_file_if_exists(&dp)?;
            }
            sync_dir_incremental(&sp, &dp, &rel_p, copied)?;
        } else if meta.is_file() {
            if fs::symlink_metadata(&dp).is_ok_and(|m| m.is_dir()) {
                remove_dir_all_if_exists(&dp)?;
            }
            let existing_len = fs::symlink_metadata(&dp)
                .ok()
                .filter(|m| m.is_file())
                .map(|m| m.len());
            let append_only = is_append_only_data_rel(&rel_p);
            match existing_len {
                Some(have) if append_only => {
                    *copied =
                        copied.saturating_add(copy_file_tail(&sp, &dp, &meta, have, meta.len())?);
                }
                Some(_) => {
                    // Metadata / rewritten files (and shrunk base files)
                    // are re-copied in full: pointers and overlays may
                    // change in place.
                    *copied = copied.saturating_add(copy_file_full(&sp, &dp, &meta)?);
                }
                None => {
                    *copied = copied.saturating_add(copy_file_full(&sp, &dp, &meta)?);
                }
            }
        } else {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "unsupported special file {} in tier move source",
                    sp.display()
                ),
            )));
        }
    }
    // Mirror deletions: drop destination entries absent from the source
    // (superseded generation dirs, renamed temp files, deleted metadata).
    if let Ok(rd) = fs::read_dir(ddir) {
        for entry in rd.flatten() {
            if src_names.contains(&entry.file_name()) {
                continue;
            }
            let p = entry.path();
            if p.is_dir() {
                remove_dir_all_if_exists(&p)?;
            } else {
                remove_file_if_exists(&p)?;
            }
        }
    }
    Ok(())
}

/// Catch up a staging copy taken while writers were still active: copy
/// tails of append-only base files, re-copy every metadata file in
/// full, add new files/dirs and mirror removals. Must run under the
/// finalization writer fence (source stable). This is the R1 short
/// finalization work.
pub(super) fn sync_tree_incremental(
    src: &Path,
    dst: &Path,
    target_tier: &str,
    date: Date,
) -> Result<u64> {
    let mut copied = 0u64;
    if !dst.is_dir() {
        // Prefix copy never created the staging dir (e.g. an empty
        // source tree created before the first flush): full copy.
        copied = copy_tree_rate_limited(src, dst, 0)?;
        return Ok(copied);
    }
    sync_dir_incremental(src, dst, Path::new(""), &mut copied)
        .map_err(|e| map_move_permission_error(e, target_tier, date))?;
    // #497: fsyncing the copied files is not enough. The catch-up may
    // create files/dirs (or mirror deletions) inside staging dirs
    // whose entries were last synced by the prefix copy, before those
    // entries existed. A power loss after the staging rename +
    // COMMIT could then lose a catch-up-created file that the move
    // has already acked (and whose source copy is deleted). Sync
    // every staging directory bottom-up, like the prefix copy does,
    // before the caller publishes the tree.
    let mut dirs: Vec<(usize, PathBuf)> = Vec::new();
    let mut stack = vec![dst.to_path_buf()];
    while let Some(dir) = stack.pop() {
        dirs.push((dir.components().count(), dir.clone()));
        if let Ok(rd) = fs::read_dir(&dir) {
            for entry in rd.flatten() {
                if entry.file_type().is_ok_and(|t| t.is_dir()) {
                    stack.push(entry.path());
                }
            }
        }
    }
    dirs.sort_by_key(|a| std::cmp::Reverse(a.0));
    for (_, dir) in dirs {
        crate::partition::sync_dir(&dir)?;
    }
    Ok(copied)
}

/// Whether `name` is a transient/staging entry inside a partition tree
/// that may be created, renamed or deleted by active writers/layout
/// code while the prefix copy walks the source. The prefix copy skips
/// these; the finalization catch-up under the writer fence mirrors the
/// final source tree exactly, so no live state depends on copying a
/// transient file.
pub(super) fn is_transient_move_entry(name: &str) -> bool {
    name == ".tx"
        || name.ends_with(".tmp")
        || name.ends_with(".tmp-tier")
        || name.starts_with(".seal-")
        || name.starts_with(".compress-tmp-")
        || name.starts_with(".compress-patched-")
        || name.starts_with(".alter-tmp-")
        || name.starts_with(".alter-decoded-")
        || name.starts_with(".seal-decoded-")
        || name.starts_with(".vacuum-tmp-")
        || name.starts_with(".vacuum-decoded-")
        || name.starts_with(".seg-")
        || name.starts_with(".copy-tmp-")
        || name.starts_with(".repair-")
}

/// Remaining delay before `total` copied bytes are on schedule at
/// `rate` bytes/sec, given `elapsed` since the copy started. Pure
/// state (bytes admitted vs the byte schedule), so the pacing
/// contract — including low caps, where one chunk is worth seconds —
/// is testable without wall-clock timing (issue #268). Zero when
/// already on or ahead of schedule, and when `rate` is 0 (no cap).
pub(super) fn rate_limit_delay(total: u64, rate: u64, elapsed: Duration) -> Duration {
    if rate == 0 {
        return Duration::ZERO;
    }
    Duration::from_secs_f64(total as f64 / rate as f64).saturating_sub(elapsed)
}

/// Copy a directory tree file-by-file (never rename across devices),
/// fsyncing every file and the directories bottom-up. Rate limiting:
/// with `rate > 0`, sleeps so the average throughput stays near the
/// cap; always yields while INSERT streams are active (owner rule:
/// inserts take priority over the mover).
pub(super) fn copy_tree_rate_limited(src: &Path, dst: &Path, rate: u64) -> Result<u64> {
    let mut dirs: Vec<PathBuf> = Vec::new();
    fs::create_dir_all(dst)?;
    // M3: preserve the source date-directory (and every nested
    // directory/file) permission bits instead of widening them under
    // the process umask.
    if let Ok(src_meta) = fs::symlink_metadata(src) {
        fs::set_permissions(dst, src_meta.permissions())?;
    }
    dirs.push(dst.to_path_buf());
    let mut total: u64 = 0;
    let started = Instant::now();
    let mut stack: Vec<(PathBuf, PathBuf)> = vec![(src.to_path_buf(), dst.to_path_buf())];
    while let Some((sdir, ddir)) = stack.pop() {
        let mut entries: Vec<PathBuf> = Vec::new();
        match fs::read_dir(&sdir) {
            Ok(rd) => {
                for entry in rd {
                    match entry {
                        Ok(e) => entries.push(e.path()),
                        // R1: writers (INSERT/UPDATE/rollback) are active
                        // during the prefix copy and atomically replace
                        // temp files/dirs. An entry that vanishes between
                        // readdir and next() is not an error; the
                        // finalization catch-up mirrors the final tree.
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(e) => return Err(e.into()),
                    }
                }
            }
            // A nested temp/staging directory removed mid-walk: skip it
            // (the catch-up mirrors its disappearance). The top-level
            // source date directory must still exist.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && sdir != src => continue,
            Err(e) => return Err(e.into()),
        }
        entries.sort();
        for sp in entries {
            let name = sp.file_name().ok_or_else(|| {
                Error::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("bad path {}", sp.display()),
                ))
            })?;
            if is_transient_move_entry(&name.to_string_lossy()) {
                continue;
            }
            let dp = ddir.join(name);
            let meta = match fs::symlink_metadata(&sp) {
                Ok(m) => m,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            if meta.is_dir() {
                fs::create_dir_all(&dp)?;
                fs::set_permissions(&dp, meta.permissions())?;
                dirs.push(dp.clone());
                stack.push((sp, dp));
            } else if meta.is_file() {
                let mut input = match File::open(&sp) {
                    Ok(f) => f,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e.into()),
                };
                let mut output = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&dp)?;
                output.set_permissions(meta.permissions())?;
                let mut buf = [0u8; 256 * 1024];
                loop {
                    let n = input.read(&mut buf)?;
                    if n == 0 {
                        break;
                    }
                    output.write_all(&buf[..n])?;
                    total = total.saturating_add(n as u64);
                    // M14: always yield to active INSERT streams, even
                    // when a rate cap is configured.
                    if crate::delete_sched::inserts_active() {
                        std::thread::yield_now();
                    }
                    if rate > 0 {
                        // R2: honour the configured cap even when the
                        // required sleep per chunk exceeds 200 ms: loop
                        // in short slices until the byte schedule catches
                        // up (still yielding to INSERT streams).
                        loop {
                            let remaining = rate_limit_delay(total, rate, started.elapsed());
                            if remaining.is_zero() {
                                break;
                            }
                            std::thread::sleep(remaining.min(Duration::from_millis(50)));
                            if crate::delete_sched::inserts_active() {
                                std::thread::yield_now();
                            }
                        }
                    }
                }
                output.sync_all()?;
                tier_fault_checkpoint(TIER_FAULT_MID_COPY)?;
                tier_fault_checkpoint(TIER_FAULT_MID_COPY_REAL)?;
            } else {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "unsupported special file {} in tier move source",
                        sp.display()
                    ),
                )));
            }
        }
    }
    // Directory fsyncs bottom-up (children before parents).
    for dir in dirs.iter().rev() {
        crate::partition::sync_dir(dir)?;
    }
    Ok(total)
}
