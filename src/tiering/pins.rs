use super::*;

// ---------------------------------------------------------------------
// Flush hooks: live `Table` writer caches register a hook so a move
// can sync+drop the cached writer for the moving date before copying
// (a buffered append landing in the source after the copy would be
// lost). Weak: a dropped table's hook reports dead and is pruned.

/// A live-table flush hook (see [`TierRegistry::register_flush_hook`]).
pub trait FlushHook: Send + Sync {
    /// Sync + drop the cached writer for `date`, if any.
    fn flush_date(&self, date: Date) -> Result<()>;
    /// Whether the owning table is still alive.
    fn alive(&self) -> bool;
}

/// A cheaper move-finalization flush hook: flush userspace writer
/// buffers and drop the cached writer for `date` WITHOUT fsyncing the
/// source column files (the destination catch-up copy fsyncs those).
/// R1: called before the legacy [`FlushHook`]s inside the short writer
/// fence, so a catalog table's legacy sync hook finds the writer
/// already removed and does no fsyncs; tables without a buffer hook
/// keep the legacy sync behaviour. Weak: pruned when the owner dies.
pub trait MoveBufferHook: Send + Sync {
    /// Flush userspace buffers + drop the cached writer for `date`.
    fn drop_writer_buffers(&self, date: Date) -> Result<()>;
    /// Whether the owning table is still alive.
    fn alive(&self) -> bool;
}

// ---------------------------------------------------------------------
/// Reader pin on one (date, tier) location. [`TierPin::clone`] shares
/// the pin (snapshot clones of a [`crate::Partition`] keep the pin);
/// the last drop releases it and wakes a mover waiting to delete the
/// source copy.
#[derive(Clone)]
pub struct TierPin {
    inner: Option<Arc<PinInner>>,
}

pub(super) struct PinInner {
    registry: Arc<TierRegistry>,
    pub(super) date: Date,
    pub(super) tier: String,
}

impl std::fmt::Debug for TierPin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.tier() {
            Some(tier) => f.debug_tuple("TierPin").field(&tier).finish(),
            None => write!(f, "TierPin(None)"),
        }
    }
}

impl TierPin {
    fn none() -> Self {
        TierPin { inner: None }
    }
    /// The pinned tier, if any.
    pub fn tier(&self) -> Option<&str> {
        self.inner.as_ref().map(|i| i.tier.as_str())
    }
}

impl Drop for PinInner {
    fn drop(&mut self) {
        let drained = {
            let mut pins = crate::lock(&self.registry.pins);
            let key = (self.date, self.tier.clone());
            let mut drained = false;
            if let Some(count) = pins.get_mut(&key) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    pins.remove(&key);
                    drained = true;
                }
            }
            drained
        };
        self.registry.pins_cv.notify_all();
        // Last reader of a superseded location: complete a deferred
        // source deletion (its journal is still COMMIT-pending).
        if drained {
            self.registry
                .try_complete_pending_delete(self.date, &self.tier);
        }
    }
}

impl TierRegistry {
    /// Live date -> tier placement snapshot.
    pub fn locations(&self) -> BTreeMap<Date, String> {
        self.locations
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Tier holding `date` right now (`hot` when unrecorded).
    pub fn tier_of(&self, date: Date) -> String {
        self.locations
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&date)
            .cloned()
            .unwrap_or_else(|| HOT_TIER.to_string())
    }

    /// Date-directory root for `date` in its current tier.
    ///
    /// Fails closed with [`Error::TierUnavailable`] (#343) when the
    /// tier recorded for `date` is not configured in this registry:
    /// silently returning the hot root would let a write land in the
    /// hot tree while the partition lives in the named tier. Normal
    /// opens cannot reach this state ([`Self::load`] refuses a
    /// placement whose tier is not configured), but a registry
    /// manipulated programmatically must never fall back to hot.
    pub fn date_root(&self, date: Date) -> Result<PathBuf> {
        Ok(self.tier_root_of_date(date)?.join(date.to_string()))
    }

    /// Tier root (not the date dir) currently holding `date`.
    /// Same fail-closed rule as [`Self::date_root`].
    pub fn tier_root_of_date(&self, date: Date) -> Result<PathBuf> {
        let tier = self.tier_of(date);
        self.tier_root(&tier).ok_or_else(|| {
            tier_unavailable(format!(
                "tier {tier:?} (holding partition {date}) is not configured; \
                 refusing to fall back to the hot root {}",
                self.hot_root.display()
            ))
        })
    }

    /// Per-date location epoch (writer staleness check).
    pub fn epoch(&self, date: Date) -> u64 {
        self.epochs
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&date)
            .copied()
            .unwrap_or(0)
    }

    /// Whether a MOVE of `date` is queued in its finalization fence
    /// (waiting for active writers to drain). Test-only probe for
    /// deterministic layout-vs-move race tests (#250).
    #[cfg(test)]
    pub(crate) fn move_wanted_for_test(&self, date: Date) -> bool {
        crate::lock(&self.write_state).move_wanted.contains(&date)
    }

    /// Test-only: put `date` into the finalization fence exactly as
    /// `MoveGuard::begin_finalize_within` does (sets `move_wanted`
    /// and wakes queued writers), without a mover thread, so a test
    /// can hold a write guard on another thread and prove what a
    /// nested/fresh-thread `begin_write` does against the fence
    /// (#382 round 13 lock-order probe).
    #[cfg(test)]
    pub(crate) fn force_move_wanted_for_test(&self, date: Date) {
        crate::lock(&self.write_state).move_wanted.insert(date);
        self.write_cv.notify_all();
    }

    /// Test-only counterpart of [`Self::force_move_wanted_for_test`]:
    /// clears the fence flag and wakes queued writers, as a mover
    /// timeout/finish would.
    #[cfg(test)]
    pub(crate) fn clear_move_wanted_for_test(&self, date: Date) {
        crate::lock(&self.write_state).move_wanted.remove(&date);
        self.write_cv.notify_all();
    }

    /// Register a live-table writer flush hook (pruned when dead).
    pub fn register_flush_hook(&self, hook: Arc<dyn FlushHook>) {
        crate::lock(&self.flush_hooks).push(hook);
    }

    fn run_flush_hooks(&self, date: Date) -> Result<()> {
        let mut hooks = crate::lock(&self.flush_hooks);
        hooks.retain(|h| h.alive());
        for hook in hooks.iter() {
            hook.flush_date(date)?;
        }
        Ok(())
    }

    /// Register a buffer-only move-finalization hook (R1): flushes
    /// userspace buffers into the page cache without fsyncing source
    /// files; the destination catch-up fsyncs the copied bytes.
    pub fn register_move_buffer_hook(&self, hook: Arc<dyn MoveBufferHook>) {
        crate::lock(&self.move_buffer_hooks).push(hook);
    }

    fn run_move_buffer_hooks(&self, date: Date) -> Result<()> {
        let hooks: Vec<Arc<dyn MoveBufferHook>> = {
            let mut hooks = crate::lock(&self.move_buffer_hooks);
            hooks.retain(|h| h.alive());
            hooks.clone()
        };
        for hook in hooks {
            hook.drop_writer_buffers(date)?;
        }
        Ok(())
    }

    /// Flush + drop writers for `date` before the move copies/walks
    /// the source tree. R1: buffer-only hooks run first (no source
    /// fsync, no long `writers`-lock hold blocking concurrent INSERTs);
    /// the legacy sync hook then finds no writer for a catalog table
    /// and falls back to syncing only for tables without a buffer hook.
    pub(super) fn flush_writers_for_move(&self, date: Date) -> Result<()> {
        self.run_move_buffer_hooks(date)?;
        self.run_flush_hooks(date)
    }

    /// Atomically resolve `date`'s current tier directory and pin that
    /// exact (date, tier) location (M8). The location lock is held
    /// across selecting the path and incrementing the pin, so a
    /// concurrent move's location switch cannot slip between them.
    pub fn resolve_and_pin(self: &Arc<Self>, date: Date) -> Result<(PathBuf, TierPin)> {
        let locations = self
            .locations
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tier = locations
            .get(&date)
            .cloned()
            .unwrap_or_else(|| HOT_TIER.to_string());
        let root = {
            let tiers = self
                .tiers
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            tiers.get(&tier).cloned().ok_or_else(|| {
                tier_unavailable(format!(
                    "tier {tier:?} (holding partition {date}) is not configured"
                ))
            })?
        };
        if !root.is_dir() {
            return Err(tier_unavailable(format!(
                "tier {tier:?} root {} is missing or unavailable (partition {date})",
                root.display()
            )));
        }
        let path = root.join(date.to_string());
        {
            let mut pins = crate::lock(&self.pins);
            *pins.entry((date, tier.clone())).or_insert(0) += 1;
        }
        drop(locations);
        Ok((
            path,
            TierPin {
                inner: Some(Arc::new(PinInner {
                    registry: Arc::clone(self),
                    date,
                    tier,
                })),
            },
        ))
    }

    /// Pin the current location of `date` for a reader. The returned
    /// guard (cloned into snapshot partitions) keeps the mover from
    /// deleting that copy until the last pin drops. (Kept for callers
    /// that only need the pin; `resolve_and_pin` is preferred.)
    pub fn pin_current(self: &Arc<Self>, date: Date) -> TierPin {
        match self.resolve_and_pin(date) {
            Ok((_, pin)) => pin,
            Err(_) => {
                let tier = self.tier_of(date);
                {
                    let mut pins = crate::lock(&self.pins);
                    *pins.entry((date, tier.clone())).or_insert(0) += 1;
                }
                TierPin {
                    inner: Some(Arc::new(PinInner {
                        registry: Arc::clone(self),
                        date,
                        tier,
                    })),
                }
            }
        }
    }

    /// Pin one specific `(date, tier)` location, identified by the
    /// tier root holding the captured copy (#446). Manifest
    /// certification captures a partition by path (`<root>/<date>/<t>`)
    /// and then reads its files off-lock; pinning the captured
    /// location keeps a concurrent MOVE from deleting that copy
    /// mid-certification (the move switches location freely and
    /// defers the source deletion until the pin drops). `None` when
    /// `root` is not a configured tier root.
    pub fn pin_for_root(self: &Arc<Self>, date: Date, root: &Path) -> Option<TierPin> {
        let target = canonical_or_absolute(root);
        let tier = self
            .tiers()
            .into_iter()
            .find(|(_, r)| canonical_or_absolute(r) == target)?
            .0;
        {
            let mut pins = crate::lock(&self.pins);
            *pins.entry((date, tier.clone())).or_insert(0) += 1;
        }
        Some(TierPin {
            inner: Some(Arc::new(PinInner {
                registry: Arc::clone(self),
                date,
                tier,
            })),
        })
    }

    /// An empty pin (no tiering / no registry).
    pub fn no_pin() -> TierPin {
        TierPin::none()
    }

    pub(super) fn pin_count(&self, date: Date, tier: &str) -> usize {
        crate::lock(&self.pins)
            .get(&(date, tier.to_string()))
            .copied()
            .unwrap_or(0)
    }

    pub(super) fn wait_pins_zero(&self, date: Date, tier: &str, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut pins = crate::lock(&self.pins);
        loop {
            if pins.get(&(date, tier.to_string())).copied().unwrap_or(0) == 0 {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (guard, _) = self
                .pins_cv
                .wait_timeout(pins, deadline - now)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            pins = guard;
        }
    }

    /// Whether the calling thread currently holds any TierWriteGuard
    /// for this registry. Used to defer layout-touching work (pending
    /// seal/close drain) until the outer write guards are released,
    /// respecting the lock order layout-guard-before-write-guard.
    pub(crate) fn holds_any_write_guard_on_thread(&self) -> bool {
        let ptr = self as *const TierRegistry as usize;
        HELD_WRITE_GUARDS.with(|h| h.borrow().keys().any(|(p, _)| *p == ptr))
    }

    /// Enter the per-date write fence (H1/N2/R1). Returns a guard that
    /// keeps the date's active-write count > 0 until dropped. During
    /// the copy phase of a MOVE writers are free to continue; only the
    /// short finalization phase (`move_wanted`/`moving`) blocks them,
    /// and the move waits for `active == 0` before catching up/switching.
    /// Fails closed if the date's tier root is missing.
    pub fn begin_write(self: &Arc<Self>, date: Date) -> Result<TierWriteGuard> {
        if self.hot_only {
            // No non-hot tier exists, so no move can fence this
            // date (the tier set is immutable after load): skip
            // the fence state, thread-local bookkeeping, and the
            // tier-root `is_dir` check on every append.
            return Ok(TierWriteGuard {
                registry: Arc::clone(self),
                date,
                key: (0, date),
                inert: true,
            });
        }
        let key = (Arc::as_ptr(self) as usize, date);
        let already = HELD_WRITE_GUARDS.with(|h| h.borrow().get(&key).copied().unwrap_or(0) > 0);
        let mut st = crate::lock(&self.write_state);
        if !already {
            loop {
                if !st.moving.contains(&date) && !st.move_wanted.contains(&date) {
                    // Check the live tier root before entering; a write
                    // must never recreate a missing/unmounted tier root.
                    let _ = self.available_tier_root(date)?;
                    *st.active.entry(date).or_insert(0) += 1;
                    break;
                }
                st = self
                    .write_cv
                    .wait(st)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        } else {
            // Nested same-thread guard: the outer guard already passed
            // the fence and the mover is waiting on our active count.
            *st.active.entry(date).or_insert(0) += 1;
        }
        drop(st);
        HELD_WRITE_GUARDS.with(|h| {
            *h.borrow_mut().entry(key).or_insert(0) += 1;
        });
        Ok(TierWriteGuard {
            registry: Arc::clone(self),
            date,
            key,
            inert: false,
        })
    }

    /// Block until no move is finalizing/switching `date`.
    pub fn wait_not_moving(&self, date: Date) {
        let mut st = crate::lock(&self.write_state);
        while st.moving.contains(&date) || st.move_wanted.contains(&date) {
            st = self
                .write_cv
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// True when the tier set fixed at load contains only the hot
    /// tier: no move can ever fence or relocate a date, so tier-aware
    /// scans/lookups can take the plain hot-root path (identical to
    /// a registry-less table) instead of paying per-call lock reads
    /// and root sweeps on the append path.
    pub(crate) fn is_hot_only(&self) -> bool {
        self.hot_only
    }

    /// Whether any tier move (copy, finalization, or source cleanup) is
    /// currently in flight. The throttled periodic WAL checkpoint uses
    /// this to defer its filesystem-wide `syncfs` while a large MOVE has
    /// filled the page cache (R1): a whole-filesystem sync there stalls
    /// the writer that triggered it for hundreds of ms, while the next
    /// write after the move completes still checkpoints.
    pub fn any_move_in_progress(&self) -> bool {
        !crate::lock(&self.write_state).move_in_progress.is_empty()
    }

    /// Enter the snapshot fence (M9): waits until no move is in flight,
    /// then keeps new moves from starting until the guard drops.
    pub fn begin_snapshot(self: &Arc<Self>) -> SnapshotFenceGuard {
        let mut st = crate::lock(&self.write_state);
        while !st.move_in_progress.is_empty() {
            st = self
                .write_cv
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        st.snapshots += 1;
        SnapshotFenceGuard {
            registry: Arc::clone(self),
        }
    }

    pub(super) fn begin_move(&self, date: Date) -> Result<MoveGuard<'_>> {
        let mut st = crate::lock(&self.write_state);
        if !st.move_in_progress.insert(date) {
            return Err(tier_error(format!(
                "a move of partition {date} is already in progress; retry"
            )));
        }
        // Layout operations already running must finish before we take
        // the copy snapshot; new ones wait on `move_in_progress`. The
        // snapshot fence lets any in-flight snapshot walk finish.
        while st.layouts.get(&date).copied().unwrap_or(0) > 0 || st.snapshots > 0 {
            st = self
                .write_cv
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        drop(st);
        Ok(MoveGuard {
            registry: self,
            date,
            done: false,
        })
    }

    pub(super) fn note_error(&self, e: &str) {
        let mut metrics = crate::lock(&self.metrics);
        metrics.moves_failed += 1;
        *crate::lock(&self.last_error) = Some(e.to_string());
    }
}

/// Guard returned by [`TierRegistry::begin_write`]: keeps the date's
/// active-write count non-zero until the append/commit completes.
pub struct TierWriteGuard {
    registry: Arc<TierRegistry>,
    pub(super) date: Date,
    key: (usize, Date),
    /// Hot-only registry fast path: the guard holds no fence
    /// state and its drop is a no-op.
    inert: bool,
}

impl Drop for TierWriteGuard {
    fn drop(&mut self) {
        if self.inert {
            return;
        }
        HELD_WRITE_GUARDS.with(|h| {
            let mut map = h.borrow_mut();
            if let Some(n) = map.get_mut(&self.key) {
                *n = n.saturating_sub(1);
                if *n == 0 {
                    map.remove(&self.key);
                }
            }
        });
        let mut st = crate::lock(&self.registry.write_state);
        if let Some(n) = st.active.get_mut(&self.date) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                st.active.remove(&self.date);
            }
        }
        drop(st);
        self.registry.write_cv.notify_all();
    }
}

/// Guard returned by [`TierRegistry::begin_layout`]: excludes a MOVE of
/// the date while a layout-mutating operation runs (SEAL, COMPRESS,
/// VACUUM, ALTER, RENAME, REPAIR).
pub struct TierLayoutGuard {
    pub(super) registry: Arc<TierRegistry>,
    pub(super) date: Date,
    pub(super) key: (usize, Date),
    pub(super) detached: bool,
}

impl TierLayoutGuard {
    /// Hand this guard off to another thread (a background worker):
    /// clear the creator thread's reentrancy count now and drop only
    /// the registry's layout count when the guard is eventually
    /// dropped on the worker.
    pub(crate) fn into_detached(mut self) -> Self {
        self.clear_creator_tls();
        self
    }

    fn clear_creator_tls(&mut self) {
        if self.detached {
            return;
        }
        self.detached = true;
        HELD_LAYOUTS.with(|h| {
            let mut map = h.borrow_mut();
            if let Some(n) = map.get_mut(&self.key) {
                *n = n.saturating_sub(1);
                if *n == 0 {
                    map.remove(&self.key);
                }
            }
        });
    }
}

impl Drop for TierLayoutGuard {
    fn drop(&mut self) {
        if !self.detached {
            HELD_LAYOUTS.with(|h| {
                let mut map = h.borrow_mut();
                if let Some(n) = map.get_mut(&self.key) {
                    *n = n.saturating_sub(1);
                    if *n == 0 {
                        map.remove(&self.key);
                    }
                }
            });
        }
        let mut st = crate::lock(&self.registry.write_state);
        if let Some(n) = st.layouts.get_mut(&self.date) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                st.layouts.remove(&self.date);
            }
        }
        drop(st);
        self.registry.write_cv.notify_all();
    }
}

/// Guard returned by [`TierRegistry::begin_snapshot`]: blocks new
/// moves until the snapshot/backup walk finishes (M9).
pub struct SnapshotFenceGuard {
    registry: Arc<TierRegistry>,
}

impl Drop for SnapshotFenceGuard {
    fn drop(&mut self) {
        let mut st = crate::lock(&self.registry.write_state);
        st.snapshots = st.snapshots.saturating_sub(1);
        drop(st);
        self.registry.write_cv.notify_all();
    }
}

pub(super) struct MoveGuard<'a> {
    registry: &'a TierRegistry,
    pub(super) date: Date,
    done: bool,
}

impl<'a> MoveGuard<'a> {
    /// Enter the short finalization writer fence: queue new writers,
    /// wait for in-flight writers to drain, then block writers while
    /// `moving` holds the date. Never holds `moving` while waiting on
    /// `active`, so a writer can always release its guard.
    pub(super) fn begin_finalize(&mut self) -> Result<()> {
        self.begin_finalize_within(Duration::from_secs(30))
    }

    /// Bounded variant of finalization entry: if in-flight writers do
    /// not drain within `timeout`, the move fails cleanly (writers
    /// queued on `move_wanted` are released, no write is lost or
    /// admitted into the fence) instead of waiting forever. The
    /// caller surfaces the error as retryable; `move_in_progress` is
    /// cleared by the guard's release path as for any other failure.
    pub(super) fn begin_finalize_within(&mut self, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        let mut st = crate::lock(&self.registry.write_state);
        st.move_wanted.insert(self.date);
        self.registry.write_cv.notify_all();
        while st.active.get(&self.date).copied().unwrap_or(0) > 0 {
            let now = Instant::now();
            if now >= deadline {
                let active = st.active.get(&self.date).copied().unwrap_or(0);
                st.move_wanted.remove(&self.date);
                drop(st);
                self.registry.write_cv.notify_all();
                return Err(tier_error(format!(
                    "move finalization timed out after {timeout:?} waiting for \
                     {active} writer(s) on partition {} to drain; retry",
                    self.date
                )));
            }
            let (guard, _) = self
                .registry
                .write_cv
                .wait_timeout(st, deadline - now)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            st = guard;
        }
        st.moving.insert(self.date);
        st.move_wanted.remove(&self.date);
        drop(st);
        self.registry.write_cv.notify_all();
        Ok(())
    }

    /// Release the writer fence after the location switch; the move
    /// marker (`move_in_progress`) stays until source deletion/journal
    /// removal so another move of the same date still waits.
    pub(super) fn open_writer_fence(&mut self) {
        let mut st = crate::lock(&self.registry.write_state);
        st.moving.remove(&self.date);
        st.move_wanted.remove(&self.date);
        drop(st);
        self.registry.write_cv.notify_all();
    }

    pub(super) fn release(&mut self) {
        if !self.done {
            let mut st = crate::lock(&self.registry.write_state);
            st.moving.remove(&self.date);
            st.move_wanted.remove(&self.date);
            st.move_in_progress.remove(&self.date);
            drop(st);
            self.registry.write_cv.notify_all();
        }
        self.done = true;
    }
}

impl Drop for MoveGuard<'_> {
    fn drop(&mut self) {
        self.release();
    }
}
