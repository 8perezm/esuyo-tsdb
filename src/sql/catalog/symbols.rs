use super::*;

// ---------------------------------------------------------------------------
// Symbol dictionary (in-memory backend) and snapshots (both backends)
// ---------------------------------------------------------------------------

/// Mutable symbol dictionary for in-memory engines (interning on INSERT).
/// Backed by the shared append-only arena, so snapshots are O(1).
pub struct MemSymbols {
    shared: Arc<crate::symbol::SharedSymbols>,
}

impl MemSymbols {
    /// An empty dictionary.
    pub fn new() -> Self {
        MemSymbols {
            shared: Arc::new(crate::symbol::SharedSymbols::new()),
        }
    }

    /// Intern `symbol`, returning its index.
    pub fn intern(&self, symbol: &str) -> Result<u32> {
        self.shared.intern(symbol)
    }

    /// Resolve a symbol string to its index, if interned.
    pub fn resolve(&self, symbol: &str) -> Option<u32> {
        self.shared.resolve(symbol)
    }

    /// Immutable snapshot for one query (taken once, shared by all tasks;
    /// symbols interned mid-query by a concurrent writer simply do not
    /// resolve in that query — snapshot semantics). O(1): shares the
    /// append-only arena plus a length watermark.
    pub fn snapshot(&self) -> Arc<SymSnapshot> {
        Arc::new(SymSnapshot::from_shared(
            Arc::clone(&self.shared),
            self.shared.len(),
        ))
    }

    /// O(1) snapshot ingredients (shared arena + length watermark),
    /// mirroring `Database::symbol_snapshot_parts`.
    pub fn parts(&self) -> (Arc<crate::symbol::SharedSymbols>, usize) {
        (Arc::clone(&self.shared), self.shared.len())
    }
}

impl Default for MemSymbols {
    fn default() -> Self {
        Self::new()
    }
}

/// Immutable string->index / index->string view of a symbol dictionary,
/// captured once per query.
///
/// The snapshot is O(1) to take regardless of dictionary size: it holds
/// an `Arc` to the shared append-only arena (chunked `Arc<str>`s plus a
/// persistent hash map maintained incrementally on intern) and a length
/// watermark taken at snapshot time. Interning new symbols stays
/// O(new symbols); readers never block writers beyond a brief arena
/// lock, and always see a consistent prefix of the dictionary.
/// Tag bit marking a detached (arena/overlay) symbol id in a dual
/// snapshot. Untagged ids are live database
/// ids; tagged ids are `ARENA_TAG | overlay_index`. The two id spaces
/// overlap numerically (`base_len` is where both continue), so without
/// the tag a single snapshot cannot resolve both correctly — the tag
/// makes the wrong resolution unrepresentable: [`SymSnapshot::get_str`]
/// and [`SymSnapshot::resolve`] are the only id↔text conversions, and
/// both dispatch on the tag. Detached ids never reach disk or WAL
/// records (records carry strings; apply interns in log order).
pub(crate) const ARENA_TAG: u32 = 1 << 31;

pub struct SymSnapshot {
    shared: Arc<crate::symbol::SharedSymbols>,
    /// Database dictionary watermark: ids `< len` are database ids.
    pub(super) len: usize,
    /// Dual mode: untagged ids resolve in `shared` up to
    /// `len` (the CURRENT live watermark at snapshot creation, not a
    /// frozen BEGIN base), tagged ids resolve in `overlay`. In
    /// non-dual merged mode, overlay index `i` surfaces as `len + i`.
    dual: bool,
    /// Detached overlay arena holding virtual-catalog strings that
    /// must never enter the database dictionary (query-driven
    /// interning would diverge node dictionaries — see
    /// `pg_compat::refresh`). Overlay index `i` surfaces in this
    /// snapshot's merged id space as `len + i`; database strings
    /// always resolve to their database id first. `None` on every
    /// ordinary (non-catalog) query.
    overlay: Option<Arc<crate::symbol::SharedSymbols>>,
    /// Frozen overlay length (the overlay arena is never mutated
    /// after the merged snapshot is built).
    overlay_len: usize,
}

impl SymSnapshot {
    /// Build a snapshot from a symbol list in index order.
    pub fn from_list(list: Vec<String>) -> Self {
        let len = list.len();
        SymSnapshot {
            shared: Arc::new(crate::symbol::SharedSymbols::from_list(&list)),
            len,
            dual: false,
            overlay: None,
            overlay_len: 0,
        }
    }

    /// O(1) snapshot over a shared arena with an explicit watermark.
    pub fn from_shared(shared: Arc<crate::symbol::SharedSymbols>, len: usize) -> Self {
        SymSnapshot {
            shared,
            len,
            dual: false,
            overlay: None,
            overlay_len: 0,
        }
    }

    /// Merged snapshot: database ids `0..base_len` from `base_shared`
    /// (watermarked at `base_len`), then overlay-only strings at
    /// `base_len + overlay_index`. The overlay arena must be fully
    /// built before this call and never mutated afterwards.
    pub fn merged(
        base_shared: Arc<crate::symbol::SharedSymbols>,
        base_len: usize,
        overlay: Arc<crate::symbol::SharedSymbols>,
    ) -> Self {
        let overlay_len = overlay.len();
        SymSnapshot {
            shared: base_shared,
            len: base_len,
            dual: false,
            overlay: Some(overlay),
            overlay_len,
        }
    }

    /// Dual snapshot: `shared`/`live_len` are the CURRENT
    /// live dictionary (fresh watermark — rows committed after a
    /// transaction's BEGIN resolve through it), while detached
    /// overlay strings resolve only via tagged ids
    /// (`ARENA_TAG | overlay_index`). `resolve` returns the live id
    /// for live-present strings and a tagged id for overlay-only
    /// strings; `get_str` dispatches on the tag. This is the single
    /// resolver for every in-block read path: committed cells carry
    /// untagged live ids, this session's staged/patched cells carry
    /// tagged arena ids, and neither can alias the other.
    pub fn dual_merged(
        live_shared: Arc<crate::symbol::SharedSymbols>,
        live_len: usize,
        overlay: Arc<crate::symbol::SharedSymbols>,
    ) -> Self {
        let overlay_len = overlay.len();
        if overlay_len == 0 {
            // An empty overlay can mint no tagged ids, so
            // the dual view is semantically identical to the plain
            // live snapshot (`resolve`/`get_str`/`len` all agree) —
            // return the plain snapshot so read paths keep their
            // O(1)/dictionary-encoded fast paths. This is the
            // in-block read case: a transaction that has staged no
            // new symbols of its own. (Taking the dual path for every
            // in-block read in this case is measurably slower.)
            // Callers that hold a snapshot across
            // statements re-derive it per statement, and an arena
            // that later grows is picked up by the next snapshot;
            // tagged ids minted earlier imply a non-empty overlay
            // here (arenas are append-only), so none can be missed.
            return SymSnapshot::from_shared(live_shared, live_len);
        }
        SymSnapshot {
            shared: live_shared,
            len: live_len,
            dual: true,
            overlay: Some(overlay),
            overlay_len,
        }
    }

    /// Whether this is a tagged dual snapshot: untagged
    /// ids are live, tagged ids (`ARENA_TAG | overlay_index`) are
    /// overlay. Dense slot arrays indexed by raw id must decline
    /// when this is true — a tagged id would index out of bounds.
    pub fn is_dual(&self) -> bool {
        self.dual
    }

    /// Whether this snapshot carries a virtual-catalog overlay.
    /// Overlay ids are meaningless in the database arena, so
    /// dictionary-encoded result columns must not carry them
    /// ([`super::value::ResultColumn::from_symbol_ids`] materialises
    /// to text instead).
    pub fn has_overlay(&self) -> bool {
        self.overlay.is_some()
    }

    /// The database watermark alone (overlay ids start here).
    pub fn base_len(&self) -> usize {
        self.len
    }

    /// Resolve a symbol string to its dictionary index. Database
    /// strings win their database id; overlay-only strings resolve
    /// into the merged space above the database watermark.
    pub fn resolve(&self, symbol: &str) -> Option<u32> {
        if let Some(idx) = self.shared.resolve_within(symbol, self.len) {
            return Some(idx);
        }
        let overlay = self.overlay.as_ref()?;
        let rel = overlay.resolve_within(symbol, self.overlay_len)?;
        if self.dual {
            return rel.checked_add(ARENA_TAG);
        }
        u32::try_from(self.len).ok()?.checked_add(rel)
    }

    /// O(1) resolvability test for a dictionary index, with exactly
    /// the semantics of `get_str(index).is_some()` but no dictionary
    /// lock or string touch: ids are dense in their
    /// spaces — plain/merged ids below `len + overlay_len`, dual
    /// untagged ids below the live watermark `len`, dual tagged ids
    /// by overlay-relative index — so the tag decode is pure
    /// arithmetic per row. Hot per-row callers (GROUP BY/SAMPLE BY
    /// canonicalisation, ORDER BY rank building) use this instead
    /// of a locked `get_str` per row; text is still fetched through
    /// `get_str`, once per distinct id.
    pub fn resolves_id(&self, index: u32) -> bool {
        if index == SYMBOL_NULL {
            return false;
        }
        if self.dual {
            if index & ARENA_TAG != 0 {
                ((index & !ARENA_TAG) as usize) < self.overlay_len
            } else {
                (index as usize) < self.len
            }
        } else {
            (index as usize) < self.len + self.overlay_len
        }
    }

    /// Resolve a dictionary index to its string (borrowed).
    pub fn get_str(&self, index: u32) -> Option<&str> {
        if index == SYMBOL_NULL {
            return None;
        }
        if self.dual && index & ARENA_TAG != 0 {
            let overlay = self.overlay.as_ref()?;
            return overlay.get_str_within(index & !ARENA_TAG, self.overlay_len);
        }
        let idx = index as usize;
        if idx < self.len {
            return self.shared.get_str_within(index, self.len);
        }
        if self.dual {
            // Untagged id at/above the live watermark: not resolvable
            // here (a later live snapshot may know it). Never fall
            // through to the overlay — that would alias the id to an
            // unrelated overlay string.
            return None;
        }
        let overlay = self.overlay.as_ref()?;
        let rel = u32::try_from(idx.checked_sub(self.len)?).ok()?;
        overlay.get_str_within(rel, self.overlay_len)
    }

    /// Resolve a dictionary index to an owned string.
    pub fn get(&self, index: u32) -> Option<String> {
        self.get_str(index).map(ToOwned::to_owned)
    }

    /// All symbols in index order (owned; only used off hot paths).
    pub fn list(&self) -> Vec<String> {
        let mut out = self.shared.collect_within(self.len);
        if let Some(overlay) = &self.overlay {
            out.extend(overlay.collect_within(self.overlay_len));
        }
        out
    }

    /// Number of symbols in the snapshot, overlay included.
    pub fn len(&self) -> usize {
        self.len + self.overlay_len
    }

    /// The shared append-only DATABASE arena behind this snapshot
    /// (for carrying dictionary-encoded result columns: arena +
    /// watermark reproduce the database part of this snapshot's view
    /// exactly). Only meaningful when [`has_overlay`](Self::has_overlay)
    /// is false — overlay ids do not exist in this arena.
    pub fn shared_arena(&self) -> Arc<crate::symbol::SharedSymbols> {
        Arc::clone(&self.shared)
    }

    /// Whether the dictionary snapshot is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0 && self.overlay_len == 0
    }
}
