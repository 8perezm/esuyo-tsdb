use super::*;

#[derive(Debug, Default, Clone, Copy)]
pub(super) struct TierMetrics {
    pub(super) moves_completed: u64,
    pub(super) moves_failed: u64,
    pub(super) bytes_moved: u64,
}

/// Outcome counters snapshot for metrics / introspection.
#[derive(Debug, Clone, Default)]
pub struct TierStats {
    /// `(tier, root, free_bytes)` per configured tier (hot included).
    pub tiers: Vec<(String, PathBuf, u64)>,
    /// `(tier, bytes)` summed over live partitions per tier.
    pub bytes_by_tier: Vec<(String, u64)>,
    pub moves_completed: u64,
    pub moves_failed: u64,
    pub bytes_moved: u64,
    /// Dates with a move currently in flight (the move queue depth).
    pub moves_in_flight: usize,
    pub last_error: Option<String>,
}

/// One live partition (one date) as reported by introspection.
#[derive(Debug, Clone)]
pub struct TierPartitionInfo {
    pub date: Date,
    pub tier: String,
    pub bytes: u64,
    /// Table directory names present in the date tree.
    pub tables: Vec<String>,
}

/// Options for one move (see [`TierRegistry::move_date`]).
#[derive(Clone, Copy)]
pub struct MoveOptions<'a> {
    /// Copy speed cap in bytes/sec; 0 = unlimited. The background
    /// policy mover always passes the configured engine rate; the
    /// copy also yields to active INSERT streams.
    pub rate_bytes_per_sec: u64,
    /// How long to wait for source-location reader pins to drain
    /// before deferring the source deletion to recovery/next cleanup.
    pub pin_wait: Duration,
    /// Optional authorization re-check invoked inside the
    /// finalization fence, after writers drain and before catch-up
    /// and the location switch. The statement-level privilege gate
    /// runs before the copy; a foreign table gaining rows on the
    /// date during the copy would otherwise be relocated by the
    /// catch-up (TOCTOU). Inside the fence the date's writer set
    /// is stable, so a denial here aborts the move before any
    /// switch (staging/journal cleaned up as for any pre-commit
    /// failure). The policy mover passes `None` (operator
    /// authority under a superuser-set policy).
    pub finalize_check: Option<&'a (dyn Fn(Date) -> Result<()> + Send + Sync)>,
}

impl Default for MoveOptions<'_> {
    fn default() -> Self {
        MoveOptions {
            rate_bytes_per_sec: 0,
            pin_wait: Duration::from_secs(10),
            finalize_check: None,
        }
    }
}

/// Result of one [`TierRegistry::move_date`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MoveOutcome {
    /// True when the date was already in the target tier (no-op).
    pub already_there: bool,
    /// Bytes copied (0 when already there).
    pub bytes_copied: u64,
    /// True when the source copy still exists because readers pinned
    /// it past the wait; a later cleanup deletes it.
    pub source_pending_delete: bool,
}

/// The shared tier registry: tier roots, the live date->tier map,
/// move fencing/pinning, policy, and metrics. One per [`crate::Database`],
/// shared (`Arc`) with every [`crate::Table`] it creates.
///
/// Lock ordering (N2 / R1), always acquired in this order:
///   layout guard (per-date) -> TierWriteGuard / tx pin (per-date,
///   ascending date order) -> table commit guard -> PK guard -> seal.
/// A MOVE takes `move_in_progress` for the whole move (which blocks new
/// layout guards and snapshots, not writers), then for the short
/// finalization phase sets `move_wanted` and waits for `active == 0`
/// *before* inserting `moving` (never holding `moving` while waiting),
/// flushes writer caches, catches up the copy and switches location,
/// then releases `moving` before any pin wait / source deletion.
#[derive(Default)]
pub(super) struct WriteState {
    /// Dates with a MOVE in flight for the whole operation (copy +
    /// finalization). Rejects concurrent moves of the same date,
    /// blocks layout ops and the snapshot fence; writers may continue.
    pub(super) move_in_progress: HashSet<Date>,
    /// Short finalization fence: writers wait while this contains the
    /// date (set only after `active` drained to zero).
    pub(super) moving: HashSet<Date>,
    /// Fairness signal: set before waiting for active writers to drain
    /// so new writers queue instead of extending the drain forever.
    pub(super) move_wanted: HashSet<Date>,
    /// Per-date count of writers/transactions inside their write path.
    /// A MOVE waits until this reaches zero in the finalization phase so
    /// no write can straddle catch-up/location switch.
    pub(super) active: HashMap<Date, usize>,
    /// Per-date count of in-flight layout operations (SEAL / COMPRESS /
    /// VACUUM / ALTER / RENAME / REPAIR). A MOVE waits for zero before
    /// taking its snapshot; layout ops wait while a MOVE is in flight.
    pub(super) layouts: HashMap<Date, usize>,
    /// Snapshots currently walking tier roots; moves wait for zero and
    /// new snapshots wait while any move is in flight (M9).
    pub(super) snapshots: usize,
}

/// #438: background-mover lifecycle, guarded by one lock so start
/// and stop serialize. `generation` is bumped on every spawn; a
/// mover thread captures its generation and only ever asks whether
/// a stop was requested for THAT generation, and only records
/// itself finished for that generation. Once `stop_mover_bounded`
/// has begun (`shutdown_started`), `ensure_mover_started` is a
/// no-op on this registry instance — `SET TIER POLICY` still
/// persists the policy and returns its usual `SET` result, but no
/// mover thread starts here. A fresh `TierRegistry::load` (engine
/// re-open in the same process) gets a fresh `MoverCtl` with
/// `shutdown_started == false`, so its mover starts normally.
#[derive(Default)]
pub(super) struct MoverCtl {
    /// The mover thread, kept so shutdown can join it (bounded by
    /// polling `finished_generation`, never an unbounded join).
    pub(super) handle: Option<std::thread::JoinHandle<()>>,
    /// Latest spawned generation (0 = never started).
    pub(super) generation: u64,
    /// Last generation whose thread recorded its exit.
    pub(super) finished_generation: u64,
    /// Generation a stop was requested for (0 = none).
    pub(super) stop_generation: u64,
    /// A stop has begun: no new mover may start on this instance.
    pub(super) shutdown_started: bool,
}

pub struct TierRegistry {
    pub(super) hot_root: PathBuf,
    /// Tier name -> root (includes `hot` -> hot_root).
    pub(super) tiers: std::sync::RwLock<BTreeMap<String, PathBuf>>,
    pub(super) locations: std::sync::RwLock<BTreeMap<Date, String>>,
    /// Per-date switch counter (bumped on every location switch;
    /// writers opened under an older epoch are stale).
    pub(super) epochs: std::sync::RwLock<HashMap<Date, u64>>,
    /// Writer/move/snapshot fence state (see [`WriteState`]).
    pub(super) write_state: Mutex<WriteState>,
    pub(super) write_cv: Condvar,
    pub(super) pins: Mutex<HashMap<(Date, String), usize>>,
    pub(super) pins_cv: Condvar,
    pub(super) policy: std::sync::RwLock<Vec<(String, u64)>>,
    pub(super) flush_hooks: Mutex<Vec<Arc<dyn FlushHook>>>,
    pub(super) move_buffer_hooks: Mutex<Vec<Arc<dyn MoveBufferHook>>>,
    pub(super) metrics: Mutex<TierMetrics>,
    pub(super) last_error: Mutex<Option<String>>,
    /// False for a read-only open: moves are refused (another process
    /// owns the data dir).
    pub(super) writable: AtomicBool,
    /// True when the tier set fixed at load contains only the hot
    /// tier: no MOVE can ever fence a date, so `begin_write` hands
    /// out inert guards (see its doc comment).
    pub(super) hot_only: bool,
    /// #433: whether a policy pass is executing right now.
    pub(super) mover_pass_active: AtomicBool,
    /// #438: mover lifecycle state behind ONE lock. Start
    /// (`ensure_mover_started`) and stop (`stop_mover_bounded`, the
    /// shutdown path) both take this lock and mutate this struct, so
    /// a start that began before a stop cannot clear that stop, and
    /// a start that arrives after a stop began is a no-op for this
    /// registry instance. See [`MoverCtl`].
    pub(super) mover_ctl: Mutex<MoverCtl>,
    pub(super) move_seq: AtomicU64,
    /// #505: optional apply-poison probe installed by the engine
    /// (`true` = node poisoned, mover passes must skip). The
    /// registry itself has no replication state; standalone
    /// registries leave this unset and can never be poisoned.
    pub(super) poison_check: std::sync::RwLock<Option<Arc<dyn Fn() -> bool + Send + Sync>>>,
}

impl std::fmt::Debug for TierRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TierRegistry")
            .field("hot_root", &self.hot_root)
            .field("tiers", &self.tiers())
            .field("locations", &self.locations())
            .finish_non_exhaustive()
    }
}

impl TierRegistry {
    /// Load (or create) the registry for a database at `hot_root`,
    /// persisting the merged tier configuration at the end.
    ///
    /// `configured` tiers come from the command line / engine options:
    /// a configured root that does not exist yet is created; a root
    /// recorded in the persisted `.tiers` (and NOT reconfigured here)
    /// that is missing REFUSES the open — booting without it would
    /// silently hide every partition placed there. Configured tiers
    /// override persisted ones by name and are persisted back.
    ///
    /// Production opens go through [`Self::load_deferred`] instead
    /// (#524): a refused open (e.g. a tier root owned by another
    /// live server) must leave nothing persisted, so the caller
    /// persists only after every refusal check has passed.
    pub fn load(
        hot_root: &Path,
        configured: &[(String, PathBuf)],
        writable: bool,
    ) -> Result<Arc<Self>> {
        let registry = Self::load_deferred(hot_root, configured, writable)?;
        registry.persist_tiers()?;
        Ok(registry)
    }

    /// Like [`Self::load`] but WITHOUT persisting `.tiers`: every
    /// validation runs and any missing explicitly-configured tier
    /// directory is created, yet the merged configuration is written
    /// only when the caller later invokes [`Self::persist_tiers`] —
    /// `Database` does so after the tier owner locks are taken, so a
    /// refused tier add leaves no durable configuration behind (#524).
    pub(crate) fn load_deferred(
        hot_root: &Path,
        configured: &[(String, PathBuf)],
        writable: bool,
    ) -> Result<Arc<Self>> {
        let persisted = load_persisted_tiers(hot_root);
        let mut tiers: BTreeMap<String, PathBuf> = BTreeMap::new();
        tiers.insert(HOT_TIER.to_string(), hot_root.to_path_buf());
        for (name, root) in &persisted {
            // M1: a persisted relative root would resolve relative to
            // whatever cwd the server is started from — refuse it unless
            // the same tier is explicitly reconfigured absolute below.
            if !root.is_absolute() {
                let overridden = configured
                    .iter()
                    .any(|(n, _)| normalize_tier_name(n).ok().as_deref() == Some(name.as_str()));
                if overridden {
                    continue;
                }
                return Err(tier_error(format!(
                    "persisted tier {name:?} root {} is relative; tier roots must be \
                     absolute. Reconfigure with --tier {name}=<absolute path>",
                    root.display()
                )));
            }
            let resolved = absolute_tier_root(root)?;
            tiers.insert(name.clone(), resolved);
        }
        let mut explicitly_configured: HashSet<String> = HashSet::new();
        for (name, root) in configured {
            let name = normalize_tier_name(name)?;
            if name == HOT_TIER {
                if canonical_or_absolute(root) != canonical_or_absolute(hot_root) {
                    return Err(tier_error(format!(
                        "tier \"hot\" must be the data dir {}; got {}",
                        hot_root.display(),
                        root.display()
                    )));
                }
                continue;
            }
            let resolved = absolute_tier_root(root)?;
            if path_contains_tab_newline(&resolved) {
                return Err(tier_error(format!(
                    "tier root {} contains a tab/newline (unsafe for the .tiers file)",
                    resolved.display()
                )));
            }
            tiers.insert(name.clone(), resolved);
            explicitly_configured.insert(name);
        }
        // #524: validate EVERY root (and the persisted placements)
        // before creating any directory: a refused tier add must
        // leave nothing persisted — no `.tiers` write (deferred to
        // `persist_tiers`) and no tier directory created for an
        // earlier, valid tier of the same refused add.
        let locations = load_persisted_locations(hot_root);
        for (date, tier) in &locations {
            if !tiers.contains_key(tier) {
                return Err(tier_unavailable(format!(
                    "partition {date} is placed in tier {tier:?} but that tier is not \
                     configured in {} (refusing to hide it); configure --tier {tier}=<root> \
                     or restore the tier configuration",
                    hot_root.join(TIERS_FILE).display()
                )));
            }
        }
        // Validate every non-hot root.
        let hot_canon = canonical_or_absolute(hot_root);
        let mut seen_roots: Vec<(PathBuf, String)> = Vec::new();
        let overlaps_hot =
            |c: &Path| c == hot_canon || is_within(c, &hot_canon) || is_within(&hot_canon, c);
        for (name, root) in tiers.iter().filter(|(n, _)| n.as_str() != HOT_TIER) {
            let canon = absolute_tier_root(root)?;
            if overlaps_hot(&canon) {
                return Err(tier_error(format!(
                    "tier {name:?} root {} overlaps the hot root {} (tiers must be disjoint trees)",
                    root.display(),
                    hot_root.display()
                )));
            }
            // #514: tiers of one server must be disjoint trees, not
            // merely unequal — a tier nested inside (or wrapping)
            // another tier of the same server is the same one-owner
            // violation one level down.
            if let Some((other_canon, other)) = seen_roots
                .iter()
                .find(|(c, _)| c == &canon || is_within(&canon, c) || is_within(c, &canon))
            {
                return Err(tier_error(format!(
                    "tiers {other:?} ({}) and {name:?} ({}) overlap (tiers must be disjoint trees)",
                    other_canon.display(),
                    root.display()
                )));
            }
            seen_roots.push((canon.clone(), name.clone()));
            if !root.is_dir() && !explicitly_configured.contains(name) {
                return Err(tier_unavailable(format!(
                    "tier {name:?} root {} is missing (recorded in {}); refusing to open: \
                     partitions placed in this tier would be invisible. Restore the \
                     directory or remove the tier from {} and move its partitions back first",
                    root.display(),
                    hot_root.join(TIERS_FILE).display(),
                    hot_root.join(TIERS_FILE).display()
                )));
            }
        }
        // All validations passed: create any missing explicitly
        // configured tier root (the only mutation of a load).
        for (name, root) in tiers.iter().filter(|(n, _)| n.as_str() != HOT_TIER) {
            if !root.is_dir() {
                let canon = absolute_tier_root(root)?;
                if let Some(parent) = root.parent() {
                    if !parent.as_os_str().is_empty() {
                        fs::create_dir_all(parent)?;
                    }
                }
                fs::create_dir_all(root)?;
                // M2: re-check after creation (a symlink could have
                // appeared / the resolved path could have changed).
                let re = absolute_tier_root(root)?;
                if re != canon || overlaps_hot(&re) {
                    // #524: drop the directory just created (only
                    // succeeds while it is still empty).
                    let _ = fs::remove_dir(root);
                    return Err(tier_error(format!(
                        "tier {name:?} root {} changed or overlaps the hot root during \
                         creation (refusing symlinked/nested tier roots)",
                        root.display()
                    )));
                }
                if let Some(parent) = root.parent() {
                    if !parent.as_os_str().is_empty() {
                        crate::partition::sync_dir(parent).ok();
                    }
                }
                crate::partition::sync_dir(root).ok();
            }
        }
        let policy = load_persisted_policy(hot_root);
        let hot_only = tiers.len() == 1;
        let registry = Arc::new(TierRegistry {
            hot_root: hot_root.to_path_buf(),
            tiers: std::sync::RwLock::new(tiers),
            locations: std::sync::RwLock::new(locations),
            epochs: std::sync::RwLock::new(HashMap::new()),
            write_state: Mutex::new(WriteState::default()),
            write_cv: Condvar::new(),
            pins: Mutex::new(HashMap::new()),
            pins_cv: Condvar::new(),
            policy: std::sync::RwLock::new(policy),
            flush_hooks: Mutex::new(Vec::new()),
            move_buffer_hooks: Mutex::new(Vec::new()),
            metrics: Mutex::new(TierMetrics::default()),
            last_error: Mutex::new(None),
            writable: AtomicBool::new(writable),
            hot_only,
            mover_pass_active: AtomicBool::new(false),
            mover_ctl: Mutex::new(MoverCtl::default()),
            move_seq: AtomicU64::new(0),
            poison_check: std::sync::RwLock::new(None),
        });
        Ok(registry)
    }

    /// Persist the merged non-hot tier configuration to `.tiers`
    /// (rewrites the file when CLI flags extended it; identical
    /// content is a cheap no-op rewrite at open only when it
    /// changed). No-op for a read-only registry. Callers opening a
    /// database invoke this only after every tier-add refusal check
    /// has passed (#524), so a refused add persists nothing.
    pub(crate) fn persist_tiers(&self) -> Result<()> {
        if !self.is_writable() {
            return Ok(());
        }
        let merged: BTreeMap<String, PathBuf> = self
            .tiers()
            .into_iter()
            .filter(|(n, _)| n != HOT_TIER)
            .collect();
        if !merged.is_empty() || self.hot_root.join(TIERS_FILE).exists() {
            self.persist_tiers_file(&merged)?;
        }
        Ok(())
    }

    fn persist_tiers_file(&self, tiers: &BTreeMap<String, PathBuf>) -> Result<()> {
        let mut body =
            String::from("# esuyo storage tiers (name<TAB>root); hot tier is the data dir\n");
        for (name, root) in tiers {
            body.push_str(&format!("{name}\t{}\n", root.display()));
        }
        atomic_write_file(&self.hot_root.join(TIERS_FILE), body.as_bytes())?;
        DISK_TIER_GEN.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    /// Hot (data-dir) root.
    pub fn hot_root(&self) -> &Path {
        &self.hot_root
    }

    /// Whether moves may run (writer-mode open).
    pub fn is_writable(&self) -> bool {
        self.writable.load(Ordering::SeqCst)
    }

    /// All tiers, hot first-class in the map (`hot` -> data dir).
    pub fn tiers(&self) -> Vec<(String, PathBuf)> {
        self.tiers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(n, r)| (n.clone(), r.clone()))
            .collect()
    }

    /// Root of tier `name` (`hot` always resolves to the data dir).
    pub fn tier_root(&self, name: &str) -> Option<PathBuf> {
        let name = name.to_ascii_lowercase();
        self.tiers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&name)
            .cloned()
    }

    /// Distinct tier roots (hot + configured) for discovery sweeps.
    pub fn all_roots(&self) -> Vec<PathBuf> {
        let mut roots: Vec<PathBuf> = self.tiers().into_iter().map(|(_, r)| r).collect();
        roots.sort();
        roots.dedup();
        roots
    }

    /// Live date directories across every tier using the live
    /// placement map (tier-aware partition enumeration helper).
    pub fn live_date_dirs(&self) -> BTreeMap<Date, PathBuf> {
        let tiers: BTreeMap<String, PathBuf> = self.tiers().into_iter().collect();
        let locations = self.locations();
        live_date_dirs_from(&tiers, &locations)
    }

    /// Live partition directories `(date, path)` of `table` across all
    /// tiers, ascending by date.
    pub fn live_table_partition_dirs(&self, table: &str) -> Vec<(Date, PathBuf)> {
        self.live_date_dirs()
            .into_iter()
            .filter_map(|(date, date_dir)| {
                let part = date_dir.join(table);
                part.is_dir().then_some((date, part))
            })
            .collect()
    }

    /// Every live table partition dir `(date, table, path)` across all
    /// tiers, ascending by date then table name.
    pub fn live_partition_dirs(&self) -> Vec<(Date, String, PathBuf)> {
        let mut out = Vec::new();
        for (date, date_dir) in self.live_date_dirs() {
            let Ok(rd) = fs::read_dir(&date_dir) else {
                continue;
            };
            let mut tables: Vec<(String, PathBuf)> = Vec::new();
            for entry in rd.flatten() {
                let path = entry.path();
                if !path.is_dir() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().into_owned();
                if !name.starts_with('.') {
                    tables.push((name, path));
                }
            }
            tables.sort_by(|a, b| a.0.cmp(&b.0));
            for (name, path) in tables {
                out.push((date, name, path));
            }
        }
        out
    }

    /// Layout guard for one date: waits while a MOVE of `date` is in
    /// flight and keeps new moves from taking their copy snapshot until
    /// dropped. Reentrant on the same thread.
    pub fn begin_layout(self: &Arc<Self>, date: Date) -> TierLayoutGuard {
        let key = (Arc::as_ptr(self) as usize, date);
        let already = HELD_LAYOUTS.with(|h| h.borrow().get(&key).copied().unwrap_or(0) > 0);
        let mut st = crate::lock(&self.write_state);
        if !already {
            while st.move_in_progress.contains(&date) {
                st = self
                    .write_cv
                    .wait(st)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }
        *st.layouts.entry(date).or_insert(0) += 1;
        drop(st);
        HELD_LAYOUTS.with(|h| {
            *h.borrow_mut().entry(key).or_insert(0) += 1;
        });
        TierLayoutGuard {
            registry: Arc::clone(self),
            date,
            key,
            detached: false,
        }
    }

    /// Best-effort [`Self::begin_layout`]: returns `None` instead of
    /// waiting when a MOVE of `date` is in flight. Used by background
    /// auto-seal/auto-vacuum schedulers that must not block under a
    /// table commit guard or writer guard (lock order); explicit and
    /// replicated layout operations use the blocking variant.
    pub fn try_begin_layout(self: &Arc<Self>, date: Date) -> Option<TierLayoutGuard> {
        let key = (Arc::as_ptr(self) as usize, date);
        let already = HELD_LAYOUTS.with(|h| h.borrow().get(&key).copied().unwrap_or(0) > 0);
        let mut st = crate::lock(&self.write_state);
        if !already && st.move_in_progress.contains(&date) {
            return None;
        }
        *st.layouts.entry(date).or_insert(0) += 1;
        drop(st);
        HELD_LAYOUTS.with(|h| {
            *h.borrow_mut().entry(key).or_insert(0) += 1;
        });
        Some(TierLayoutGuard {
            registry: Arc::clone(self),
            date,
            key,
            detached: false,
        })
    }

    /// Acquire layout guards for a set of dates in ascending order.
    pub fn begin_layout_dates(self: &Arc<Self>, dates: &[Date]) -> Vec<TierLayoutGuard> {
        let mut unique: Vec<Date> = dates.to_vec();
        unique.sort();
        unique.dedup();
        unique.into_iter().map(|d| self.begin_layout(d)).collect()
    }

    /// Validate a target tier name (M13) and return its normalized
    /// form, or a clear unknown-tier error listing configured tiers.
    pub fn require_tier(&self, name: &str) -> Result<String> {
        let tier = normalize_tier_name(name).unwrap_or_else(|_| name.trim().to_ascii_lowercase());
        if self.tier_root(&tier).is_none() {
            return Err(tier_error(format!(
                "unknown tier {tier:?} (configured: {})",
                self.tiers()
                    .iter()
                    .map(|(n, _)| n.clone())
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
        Ok(tier)
    }

    /// The tier root currently holding `date`, failing closed with a
    /// clear `TierUnavailable` when the tier root is missing/unmounted.
    pub(super) fn available_tier_root(&self, date: Date) -> Result<(String, PathBuf)> {
        let tier = self.tier_of(date);
        let Some(root) = self.tier_root(&tier) else {
            return Err(tier_unavailable(format!(
                "tier {tier:?} (holding partition {date}) is not configured"
            )));
        };
        if !root.is_dir() {
            return Err(tier_unavailable(format!(
                "tier {tier:?} root {} is missing or unavailable (partition {date})",
                root.display()
            )));
        }
        Ok((tier, root))
    }

    /// All live partitions (one entry per date known to the map or
    /// found on disk in a tier root), with per-date byte sizes.
    pub fn list_partitions(&self) -> Vec<TierPartitionInfo> {
        let mut dates: BTreeSet<Date> = self
            .locations()
            .keys()
            .copied()
            .filter(|d| !is_schema_stamp_date(*d))
            .collect();
        for root in self.all_roots() {
            if let Ok(rd) = fs::read_dir(&root) {
                for entry in rd.flatten() {
                    if entry.path().is_dir() {
                        if let Ok(date) = Date::parse(&entry.file_name().to_string_lossy()) {
                            if !is_schema_stamp_date(date) {
                                dates.insert(date);
                            }
                        }
                    }
                }
            }
        }
        let mut out = Vec::new();
        for date in dates {
            let tier = self.tier_of(date);
            let root = self
                .tier_root(&tier)
                .unwrap_or_else(|| self.hot_root.clone());
            let dir = root.join(date.to_string());
            // A mapped date whose live dir vanished (missing tier
            // media) still lists — with 0 bytes — so the damage is
            // visible instead of the partition silently disappearing.
            let mut tables = Vec::new();
            if let Ok(rd) = fs::read_dir(&dir) {
                for entry in rd.flatten() {
                    if entry.path().is_dir() && entry.path().join(".schema").exists() {
                        tables.push(entry.file_name().to_string_lossy().into_owned());
                    }
                }
            }
            tables.sort();
            out.push(TierPartitionInfo {
                date,
                tier,
                bytes: dir_bytes(&dir),
                tables,
            });
        }
        out
    }

    /// Metrics/introspection snapshot.
    pub fn stats(&self) -> TierStats {
        let partitions = self.list_partitions();
        let mut by_tier: BTreeMap<String, u64> = BTreeMap::new();
        for p in &partitions {
            let slot = by_tier.entry(p.tier.clone()).or_insert(0);
            *slot = slot.saturating_add(p.bytes);
        }
        let metrics = *crate::lock(&self.metrics);
        TierStats {
            tiers: self
                .tiers()
                .into_iter()
                .map(|(n, r)| {
                    let free = free_bytes(&r).unwrap_or(0);
                    (n, r, free)
                })
                .collect(),
            bytes_by_tier: by_tier.into_iter().collect(),
            moves_completed: metrics.moves_completed,
            moves_failed: metrics.moves_failed,
            bytes_moved: metrics.bytes_moved,
            moves_in_flight: crate::lock(&self.write_state).move_in_progress.len(),
            last_error: crate::lock(&self.last_error).clone(),
        }
    }

    /// The configured policy ((tier, max_age_days), ascending days).
    pub fn policy(&self) -> Vec<(String, u64)> {
        self.policy
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}
