use super::*;

/// Guard installing both the in-memory shadow view and the disk DML
/// overlay view for one statement.
pub(crate) struct ExplicitTxViewGuard {
    pub(super) _shadow: ShadowViewGuard,
    pub(super) _disk: DiskOverlayGuard,
}

/// Staged state of one session's open explicit transaction.
#[derive(Default)]
pub(crate) struct ExplicitTxState {
    /// Staged writes per table (canonical table name).
    pub(super) tables: BTreeMap<String, StagedTable>,
    /// In-memory session shadow handles (canonical lower-case table
    /// name -> private MemTable clone that all of this session's
    /// reads and writes resolve to while the block is open). Shared
    /// with the statement thread-local view guard so lookups see a
    /// shadow the moment it is created.
    pub(super) shadows: Arc<std::sync::Mutex<BTreeMap<String, Arc<TableHandle>>>>,
    pub(super) shadow_meta: BTreeMap<String, ShadowMeta>,
    /// Disk DML overlay: staged tombstones and sparse update patches
    /// per table/partition, shared with the statement thread-local
    /// view so snapshot reads see the session's own writes.
    pub(super) disk: Arc<std::sync::Mutex<BTreeMap<String, DiskTableOverlay>>>,
    pub(super) rows: u64,
    pub(super) bytes: u64,
    pub(super) savepoints: Vec<SavepointSnapshot>,
    /// Descriptions of statements that ran immediately inside this
    /// block (UPDATE/DELETE/DDL/…, plus any staged rows published
    /// early in front of them). A ROLLBACK or a COMMIT of a failed
    /// block reports these as still applied.
    pub(super) non_tx_effects: Vec<String>,
    /// WARNING notices queued for the wire layer to send after the
    /// current statement (drained by the pg layer).
    pub(super) notices: Vec<String>,
    /// A statement failed inside this block: PostgreSQL then reports
    /// `idle in transaction (aborted)` until COMMIT/ROLLBACK (N12).
    pub(super) aborted: bool,
    /// Live row count of every user table when the block began. A
    /// ROLLBACK uses this to correct `n_live_tup` for UPDATE/DELETE that
    /// ran immediately (they published staged rows and cannot be undone
    /// in storage, but must not overstate the estimate).
    pub(super) live_at_begin: BTreeMap<String, usize>,
    /// Tables touched by immediate statements (UPDATE/DELETE/keyed
    /// INSERT) in this block, with the table handle identity and
    /// layout generation captured at statement start. COMMIT validates
    /// they still match the catalog (review N2).
    pub(super) touched: Vec<(String, Arc<TableHandle>, u64)>,
    /// Replicated-only detached dictionary for this block: frozen
    /// live base (shared arena + watermark at BEGIN) plus a tx-local
    /// overlay arena holding every symbol string staged by this
    /// block, interned at staging time. Statement snapshots, staged
    /// overlay conversions and staged UPDATE patch cells all resolve
    /// through the dual snapshot (`dict_snapshot`: current live for
    /// untagged ids, TAGGED arena ids for staged strings),
    /// whose arena ids are stable for the block's whole life — the leader never assigns
    /// live ids ahead of the commit record's log position, so node
    /// dictionaries cannot diverge (COMPRESS layout-CRC fail-stop).
    /// `None` on standalone engines; the commit record carries raw
    /// strings and apply interns them in log order on every node.
    pub(super) dict_base: Option<(std::sync::Arc<crate::symbol::SharedSymbols>, usize)>,
    pub(super) dict_arena: Option<std::sync::Arc<crate::symbol::SharedSymbols>>,
}

impl ExplicitTxState {
    /// Dual snapshot: CURRENT live dictionary (caller
    /// supplies its parts, taken fresh per statement) for untagged
    /// committed ids + this block's tx arena for tagged detached
    /// ids, or `None` when this block has no detached dictionary.
    /// The frozen `dict_base` is retained only to test base
    /// membership in `explicit_tx_dict_ids`; it is no longer the
    /// snapshot's live part (using the frozen base there would alias
    /// staged ids to unrelated live symbols).
    pub(super) fn dict_snapshot(
        &self,
        live_shared: &std::sync::Arc<crate::symbol::SharedSymbols>,
        live_len: usize,
    ) -> Option<std::sync::Arc<SymSnapshot>> {
        self.dict_base.as_ref()?;
        let arena = self.dict_arena.as_ref()?;
        if arena.is_empty() {
            // This block has staged no
            // symbol strings into its detached arena, so no tagged
            // ids exist in this block and every read can use the
            // plain committed snapshot (fresh live watermark, so
            // symbols committed after BEGIN still resolve) with
            // zero overhead — dense grouping, O(1) canonicalisation
            // and dictionary-encoded result columns all stay on.
            // Semantically identical to the empty dual snapshot
            // (`dual_merged` makes the same reduction); the arena
            // is append-only, so once the block stages a symbol
            // later snapshots here take the dual path again.
            return Some(std::sync::Arc::new(SymSnapshot::from_shared(
                std::sync::Arc::clone(live_shared),
                live_len,
            )));
        }
        Some(std::sync::Arc::new(SymSnapshot::dual_merged(
            std::sync::Arc::clone(live_shared),
            live_len,
            std::sync::Arc::clone(arena),
        )))
    }
}
