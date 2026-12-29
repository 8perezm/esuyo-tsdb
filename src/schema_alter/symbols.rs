use super::*;

// ---------------------------------------------------------------------------
// Spec + execution context (planner engine, dictionary snapshot, interner)
// ---------------------------------------------------------------------------

/// One ALTER to build/publish at the fs level (design §5.1 kind 14
/// payload, plus the journal twin used standalone).
pub(crate) struct AlterSpec {
    pub txid: u64,
    pub table: String,
    pub expected_version: u64,
    pub final_schema: Vec<ColumnDef>,
    pub final_cluster_by: Option<String>,
    pub ops: Vec<AlterOp>,
    /// Explicit target schema version when this spec does not
    /// describe a single WAL ALTER step (startup stale-tier repair
    /// rolls a lagging partition forward over several versions at
    /// once). `None` keeps the usual `expected_version + 1`.
    pub target_version: Option<u64>,
}

impl AlterSpec {
    pub(super) fn final_version(&self) -> u64 {
        self.target_version.unwrap_or(self.expected_version + 1)
    }
}

/// File a staged ALTER build writes into its tmp generation (and
/// which travels with the rename into the published generation):
/// the new symbols the build materialised, in provisional-id order,
/// so a crash-replay can flush exactly those ids after the flip.
pub(crate) const ALTER_SYMBOLS_FILE: &str = ".alter-symbols";

/// State of a staged (detached) disk interner: `base` is the live
/// dictionary length when the build started; `pending[i]` is the
/// symbol provisionally assigned id `base + i`. Nothing here touches
/// the live dictionary until [`Interner::flush_staged`] runs at
/// publish time (after the raft/WAL entry has committed), in the
/// same order on every node, so a leader killed during the prebuild
/// leaves no dictionary entry behind.
pub(crate) struct StagedInternState {
    base: usize,
    pending: Vec<String>,
    by_symbol: HashMap<String, u32>,
}

/// Symbol interning for values a build materialises (symbol
/// defaults, USING outputs): the disk dictionary when the engine
/// is disk-backed, the mem dictionary otherwise. Replicated disk
/// backends use the staged variant (see [`StagedInternState`]);
/// standalone engines keep the live variants unchanged.
pub(crate) enum Interner<'a> {
    Db(&'a Database),
    Mem(Arc<MemSymbols>),
    StagedDb {
        db: &'a Database,
        state: std::sync::Arc<std::sync::Mutex<StagedInternState>>,
    },
}

impl<'a> Interner<'a> {
    /// A staged interner over `db` with provisional base `base`
    /// (the live dictionary length at build start).
    pub(super) fn staged(db: &'a Database, base: usize) -> Self {
        Interner::StagedDb {
            db,
            state: Arc::new(std::sync::Mutex::new(StagedInternState {
                base,
                pending: Vec::new(),
                by_symbol: HashMap::new(),
            })),
        }
    }

    pub fn intern(&self, symbol: &str) -> Result<u32> {
        match self {
            Interner::Db(db) => db.intern_symbol(symbol),
            Interner::Mem(mem) => mem.intern(symbol),
            Interner::StagedDb { db, state } => {
                if symbol.contains('\0') {
                    return Err(Error::InvalidSymbol(symbol.to_string()));
                }
                if let Some(existing) = db.resolve_symbol(symbol) {
                    return Ok(existing);
                }
                let mut st = state.lock().unwrap_or_else(|p| p.into_inner());
                if let Some(&existing) = st.by_symbol.get(symbol) {
                    return Ok(existing);
                }
                let idx = u32::try_from(st.base + st.pending.len()).map_err(|_| {
                    Error::InvalidSymbol("symbol dictionary exceeds u32 indexes".to_string())
                })?;
                st.by_symbol.insert(symbol.to_string(), idx);
                st.pending.push(symbol.to_string());
                Ok(idx)
            }
        }
    }

    /// `(base, pending symbols in provisional order)` for a staged
    /// interner; `None` for the live variants.
    fn staged_snapshot(&self) -> Option<(usize, Vec<String>)> {
        match self {
            Interner::StagedDb { state, .. } => {
                let st = state.lock().unwrap_or_else(|p| p.into_inner());
                Some((st.base, st.pending.clone()))
            }
            _ => None,
        }
    }

    /// Merge symbols restored from a build marker file (tmp reuse /
    /// crash replay) into the staged state. Every symbol's id is
    /// verified against the marker's own base: a symbol already
    /// staged here or already live in the dictionary must sit
    /// exactly at `base + i`, and a symbol appended here must land
    /// exactly there too. Any mismatch is a hard `CorruptLog`,
    /// never a silent remap. Markers from different partitions or
    /// generations may legitimately carry different bases (a node
    /// killed mid-publish holds a mix); each marker is checked
    /// against its own base, so a base difference alone is not an
    /// error when every id still matches its marker.
    pub(super) fn restore_staged(&self, base: usize, symbols: &[String]) -> Result<()> {
        let Interner::StagedDb { db, state } = self else {
            return Ok(());
        };
        let mut st = state.lock().unwrap_or_else(|p| p.into_inner());
        // A fresh staged state adopts the marker's base so appends
        // land on their provisional ids. When some marker symbols
        // are already live (an earlier attempt flushed them), the
        // current base already accounts for them and is kept.
        if st.pending.is_empty()
            && st.by_symbol.is_empty()
            && symbols.iter().all(|s| db.resolve_symbol(s).is_none())
        {
            st.base = base;
        }
        for (i, symbol) in symbols.iter().enumerate() {
            let want = u32::try_from(base + i)
                .map_err(|_| Error::CorruptLog("staged ALTER symbols base overflow".to_string()))?;
            if let Some(&existing) = st.by_symbol.get(symbol) {
                if existing != want {
                    return Err(Error::CorruptLog(format!(
                        "staged ALTER symbol {symbol:?} staged at {existing}, marker \
                         base {base} puts it at {want} (dictionary diverged)"
                    )));
                }
                continue;
            }
            if let Some(existing) = db.resolve_symbol(symbol) {
                if existing != want {
                    return Err(Error::CorruptLog(format!(
                        "staged ALTER symbol {symbol:?} interned at {existing}, marker \
                         base {base} puts it at {want} (dictionary diverged)"
                    )));
                }
                continue;
            }
            let got = u32::try_from(st.base + st.pending.len())
                .map_err(|_| Error::CorruptLog("staged ALTER symbols base overflow".to_string()))?;
            if got != want {
                return Err(Error::CorruptLog(format!(
                    "staged ALTER symbol {symbol:?} would be staged at {got}, marker \
                     base {base} puts it at {want} (staged base {} with {} pending)",
                    st.base,
                    st.pending.len()
                )));
            }
            st.by_symbol.insert(symbol.clone(), want);
            st.pending.push(symbol.clone());
        }
        Ok(())
    }

    /// Intern every staged symbol into the live dictionary, in
    /// provisional order, verifying each lands on its provisional
    /// id. Idempotent: a symbol flushed by an earlier (crashed)
    /// attempt resolves to the same id. No-op for live interners.
    pub fn flush_staged(&self) -> Result<()> {
        let Interner::StagedDb { db, state } = self else {
            return Ok(());
        };
        let (base, pending) = {
            let st = state.lock().unwrap_or_else(|p| p.into_inner());
            (st.base, st.pending.clone())
        };
        for (i, symbol) in pending.iter().enumerate() {
            let expected = u32::try_from(base + i)
                .map_err(|_| Error::CorruptLog("staged ALTER symbols base overflow".to_string()))?;
            let got = db.intern_symbol(symbol)?;
            if got != expected {
                return Err(Error::CorruptLog(format!(
                    "staged ALTER symbol {symbol:?} interned at {got}, expected \
                     provisional id {expected} (dictionary diverged before publish)"
                )));
            }
        }
        // The flush must be DURABLE before the publish that carries
        // these symbols is allowed to complete (handle swap, then
        // the superseded-generation sweep, then the apply returning
        // so `applied_seq` advances past this ALTER). Interning only
        // appends to the dictionary `BufWriter`: without this flush
        // a node killed after applying this ALTER but before any
        // later dictionary flush (next publish's writer flush or an
        // INSERT commit) restarts with a dictionary file that lacks
        // the symbol, while its schema files already carry the new
        // version — the ALTER record is never replayed again, so
        // the symbol is lost and the NEXT alter's provisional base
        // is short by one (silent divergence). `flush` fsyncs the
        // `sym` file and is a no-op when nothing new was interned.
        db.flush_symbols()?;
        Ok(())
    }
}

/// Parse an `.alter-symbols` marker. Current form: a `base=<n> v2`
/// header line followed by length-prefixed entries (`u32` LE byte
/// length + raw bytes, the same encoding as the v2 dictionary file),
/// so staged symbols may contain newlines (issue #214). The legacy
/// form (`base=<n>` line, then one symbol per line) is still read.
/// A missing file parses as `None`.
pub(super) fn read_alter_symbols_marker(path: &Path) -> Result<Option<(usize, Vec<String>)>> {
    let bytes = match fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(Error::Io(e)),
    };
    let split = bytes
        .iter()
        .position(|&b| b == b'\n')
        .unwrap_or(bytes.len());
    let first = String::from_utf8_lossy(&bytes[..split]).into_owned();
    let (base_text, v2) = match first.strip_prefix("base=") {
        Some(rest) => {
            let rest = rest.trim();
            match rest.strip_suffix(" v2") {
                Some(digits) => (digits.trim(), true),
                None => (rest, false),
            }
        }
        None => ("", false),
    };
    let base: usize = base_text.parse().map_err(|_| {
        Error::CorruptLog(format!(
            "bad staged ALTER symbols marker {}: first line {first:?}",
            path.display()
        ))
    })?;
    let body = &bytes[split.min(bytes.len())..];
    let body = body.strip_prefix(b"\n").unwrap_or(body);
    if !v2 {
        let text = String::from_utf8(body.to_vec()).map_err(|e| {
            Error::CorruptLog(format!(
                "bad staged ALTER symbols marker {}: {e}",
                path.display()
            ))
        })?;
        return Ok(Some((base, text.lines().map(str::to_string).collect())));
    }
    let mut symbols = Vec::new();
    let mut offset = 0usize;
    while offset < body.len() {
        if body.len() - offset < 4 {
            return Err(Error::CorruptLog(format!(
                "bad staged ALTER symbols marker {}: torn entry length",
                path.display()
            )));
        }
        let len = u32::from_le_bytes(body[offset..offset + 4].try_into().unwrap()) as usize;
        offset += 4;
        if len > body.len() - offset {
            return Err(Error::CorruptLog(format!(
                "bad staged ALTER symbols marker {}: torn entry payload",
                path.display()
            )));
        }
        let symbol = std::str::from_utf8(&body[offset..offset + len]).map_err(|e| {
            Error::CorruptLog(format!(
                "bad staged ALTER symbols marker {}: {e}",
                path.display()
            ))
        })?;
        symbols.push(symbol.to_string());
        offset += len;
    }
    Ok(Some((base, symbols)))
}

/// Write the ctx's staged pending list as `<dir>/.alter-symbols`
/// (fsynced). No-op for live interners.
pub(super) fn write_alter_symbols_marker(dir: &Path, interner: &Interner) -> Result<()> {
    let Some((base, pending)) = interner.staged_snapshot() else {
        return Ok(());
    };
    let mut bytes = format!("base={base} v2\n").into_bytes();
    for symbol in &pending {
        let len = u32::try_from(symbol.len()).map_err(|_| {
            Error::InvalidSymbol("symbol dictionary exceeds u32 indexes".to_string())
        })?;
        bytes.extend_from_slice(&len.to_le_bytes());
        bytes.extend_from_slice(symbol.as_bytes());
    }
    let mut f = File::create(dir.join(ALTER_SYMBOLS_FILE))?;
    f.write_all(&bytes)?;
    f.sync_all()?;
    Ok(())
}

/// Flush a published generation's staged-symbol marker into the
/// live dictionary (crash replay of a flipped partition whose
/// publish died before the flush). The marker is replayed through
/// a FRESH staged interner, independent of the caller's ctx: live
/// generations of different partitions can carry markers from
/// different ALTERs with different bases, and each marker's ids
/// are verified against its own base. The marker is then also
/// merged into the caller's ctx (id-verified by `restore_staged`)
/// so a publish that continues with fresh builds in the same run
/// keeps assigning provisional ids after the flushed ones.
/// No-op for mem engines or when the generation carries no marker.
pub(super) fn flush_alter_symbols_from_gen(ctx: &AlterCtx, live_dir: &Path) -> Result<()> {
    let Some((base, symbols)) = read_alter_symbols_marker(&live_dir.join(ALTER_SYMBOLS_FILE))?
    else {
        return Ok(());
    };
    let db = match &ctx.interner {
        Interner::Db(db) | Interner::StagedDb { db, .. } => *db,
        Interner::Mem(_) => return Ok(()),
    };
    let fresh = Interner::staged(db, db.symbol_count());
    fresh.restore_staged(base, &symbols)?;
    fresh.flush_staged()?;
    ctx.interner.restore_staged(base, &symbols)?;
    Ok(())
}

/// Re-flush the staged symbols recorded in `table`'s CURRENT live
/// generations, before a new ALTER's provisional base is taken.
///
/// This is the recovery path for a node that applied the previous
/// ALTER (schema files flipped, `applied_seq` past its record) but
/// lost the flushed symbols before they reached the `sym` file —
/// a kill between the in-memory flush and any later dictionary
/// flush, on a binary whose staged flush did not fsync. The
/// previous ALTER's record is never replayed again in that state,
/// and its marker still sits in the live generation (the sweep
/// that deletes it runs only inside the NEXT publish), so flushing
/// it here, in log order before the next ALTER builds, restores
/// the dictionary length every node's provisional ids were baked
/// against. A fresh ctx per partition keeps each marker's base
/// verification independent; a marker whose symbols are already
/// interned at their provisional ids resolves as a no-op, and a
/// genuine base mismatch still fails loudly (`CorruptLog` from
/// `flush_staged`) rather than remapping. The staged interner is
/// constructed explicitly (not via `AlterCtx::for_engine`, whose
/// live variant on standalone engines would make the flush a
/// no-op): standalone builds write no marker, so this is inert
/// there, and a marker found in a live generation is by
/// construction a staged build's record. No-op for mem engines.
pub(super) fn flush_live_generation_alter_symbols(
    engine: &crate::Engine,
    table: &str,
) -> Result<()> {
    let Backend::Disk { db } = engine.backend() else {
        return Ok(());
    };
    for (_, part_root) in scan_partitions(db.root(), table) {
        let ctx = AlterCtx {
            planner: engine,
            dict: engine.symbol_snapshot(),
            interner: Interner::staged(db, db.symbol_count()),
        };
        flush_alter_symbols_from_gen(&ctx, &resolve_storage_dir(&part_root))?;
    }
    Ok(())
}

/// Read the symbol values of a finished column file (SET GROUPED
/// `.gidx` builds).
pub(super) fn read_symbol_values(path: &Path, rows: usize) -> Result<Vec<u32>> {
    let def = ColumnDef {
        name: "sym".to_string(),
        ty: ColumnType::Symbol,
        id: 0,
        default: None,
        typmod: -1,
    };
    match read_typed_range(path, &def, 0, rows)? {
        TypedChunk::Symbol(v) => Ok(v),
        TypedChunk::Bool(_)
        | TypedChunk::Short(_)
        | TypedChunk::Int(_)
        | TypedChunk::Long(_)
        | TypedChunk::Real(_)
        | TypedChunk::Float(_)
        | TypedChunk::Timestamp(_)
        | TypedChunk::Numeric8 { .. }
        | TypedChunk::Numeric16 { .. }
        | TypedChunk::NumericVar { .. }
        | TypedChunk::TextVar { .. }
        | TypedChunk::Uuid(_) => Err(Error::TypeError("expected symbol-typed read".to_string())),
    }
}

/// Atomically (temp+rename+fsync) write `<root>/<table>.cluster`
/// for `cluster`, or remove it when `None` (design §4.3 step 5).
pub(super) fn write_cluster_config(root: &Path, table: &str, cluster: Option<&str>) -> Result<()> {
    let path = root.join(format!("{}.cluster", crate::types::column_file_name(table)));
    match cluster {
        None => {
            let _ = fs::remove_file(&path);
            // F5: strict — clearing CLUSTER BY decides the config
            // a reopen restores.
            crate::partition::sync_dir(root)?;
            Ok(())
        }
        Some(col) => {
            let tmp = root.join(format!(
                "{}.cluster.alter-tmp",
                crate::types::column_file_name(table)
            ));
            {
                let mut f = File::create(&tmp)?;
                f.write_all(format!("{col}\n").as_bytes())?;
                f.sync_all()?;
            }
            fs::rename(&tmp, &path)?;
            crate::partition::sync_dir(root)?;
            Ok(())
        }
    }
}

// ---------------------------------------------------------------------------
// Staged (detached) ALTER symbol interning: a replicated leader
// killed during the gated prebuild must leave no dictionary entry
// behind; the symbols flush only at publish, in provisional order.
// ---------------------------------------------------------------------------

#[cfg(test)]
mod staged_symbol_tests {
    use super::super::*;
    use crate::repl::record::AlterOp;
    use crate::types::{ColumnDef, ColumnType};

    #[test]
    fn staged_interner_never_touches_live_dict_until_flush() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open db");
        assert_eq!(db.intern_symbol("AAPL").expect("live intern"), 0);
        db.flush().expect("flush");

        let staged = Interner::staged(&db, db.symbol_count());
        assert_eq!(staged.intern("NEW1").expect("staged"), 1);
        assert_eq!(staged.intern("NEW2").expect("staged"), 2);
        assert_eq!(staged.intern("NEW1").expect("dedup"), 1);
        assert_eq!(staged.intern("AAPL").expect("live resolve"), 0);
        assert!(staged.intern("BAD\0SYM").is_err(), "NUL rejected");
        // Nothing reached the live dictionary or its file.
        assert_eq!(db.symbols(), ["AAPL"], "live dict untouched by staging");
        db.flush().expect("flush");
        assert_eq!(
            crate::symbol::parse_sym_bytes(&fs::read(dir.path().join("sym")).expect("read sym"))
                .expect("parse sym")
                .symbols,
            vec!["AAPL".to_string()],
            "sym file untouched by staging"
        );

        staged.flush_staged().expect("flush staged");
        assert_eq!(db.symbols(), ["AAPL", "NEW1", "NEW2"]);
        assert_eq!(db.resolve_symbol("NEW2"), Some(2));
        // Idempotent: a replayed flush resolves to the same ids.
        staged.flush_staged().expect("reflush staged");
        assert_eq!(db.symbols(), ["AAPL", "NEW1", "NEW2"]);
    }

    #[test]
    fn staged_flush_rejects_a_base_mismatch() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open db");
        assert_eq!(db.intern_symbol("A").expect("live intern"), 0);
        // Provisional base ahead of the live dictionary: the flush
        // would land the symbol on a different id than the baked
        // files reference — a loud error, never a silent remap.
        let staged = Interner::staged(&db, 5);
        assert_eq!(staged.intern("XN").expect("staged"), 5);
        assert!(
            matches!(staged.flush_staged(), Err(Error::CorruptLog(_))),
            "base mismatch must fail the flush"
        );
    }

    #[test]
    fn staged_marker_replay_flushes_without_the_original_ctx() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let db = Database::open(&root).expect("open db");
        assert_eq!(db.intern_symbol("A").expect("live intern"), 0);
        let gen = root.join("gen-000001");
        fs::create_dir_all(&gen).expect("gen dir");
        {
            let staged = Interner::staged(&db, db.symbol_count());
            assert_eq!(staged.intern("NEWDEF").expect("staged"), 1);
            write_alter_symbols_marker(&gen, &staged).expect("write marker");
        }
        // Simulated kill: the staging ctx is gone, nothing flushed.
        assert_eq!(db.symbols(), ["A"], "crash left no dictionary entry");

        let replay = Interner::staged(&db, db.symbol_count());
        let (base, symbols) = read_alter_symbols_marker(&gen.join(ALTER_SYMBOLS_FILE))
            .expect("read marker")
            .expect("marker present");
        assert_eq!(base, 1);
        assert_eq!(symbols, ["NEWDEF"]);
        replay.restore_staged(base, &symbols).expect("restore");
        replay.flush_staged().expect("flush after replay");
        assert_eq!(db.symbols(), ["A", "NEWDEF"]);
        assert_eq!(db.resolve_symbol("NEWDEF"), Some(1));
    }

    /// The kill-point property end to end at the fs level: a staged
    /// build that is abandoned (leader kill -9 after the prebuild,
    /// before any propose) leaves the live dictionary byte-identical,
    /// while its tmp generation references the provisional ids the
    /// marker names.
    #[test]
    fn abandoned_staged_build_leaves_live_dict_untouched() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
                 ('2026-12-11 11:00:00', 'B', 2)",
            )
            .expect("insert");
        let handle = engine.lookup_table("t").expect("handle");
        let db = match engine.backend() {
            Backend::Disk { db } => db,
            Backend::Mem { .. } => panic!("disk engine expected"),
        };
        let dict_before: Vec<String> = db.symbols();
        let base = dict_before.len();
        let ctx = AlterCtx {
            planner: &engine,
            dict: engine.symbol_snapshot(),
            interner: Interner::staged(db, base),
        };
        let mut final_schema = handle.schema().to_vec();
        final_schema.push(ColumnDef {
            name: "d".to_string(),
            ty: ColumnType::Symbol,
            id: 4,
            default: Some(ColumnDefault::Symbol("NEWDEF".to_string())),
            typmod: -1,
        });
        let spec = AlterSpec {
            txid: 777_001,
            table: "t".to_string(),
            expected_version: handle.schema_version(),
            final_schema: final_schema.clone(),
            final_cluster_by: None,
            ops: vec![AlterOp::AddColumn { id: 4 }],
            target_version: None,
        };
        let actions = classify(handle.schema(), &final_schema, &spec.ops);
        let using_plans = build_using_plans(&engine, handle.schema(), &spec.ops).expect("plans");
        let fill_plans = build_fill_plans(&engine, handle.schema(), &spec.ops).expect("plans");
        let partitions = scan_partitions(&root, "t");
        assert!(!partitions.is_empty(), "at least one partition");
        // Build against the populated partition (scan order may
        // surface an empty date dir first).
        let (date, part_root) = partitions
            .iter()
            .max_by_key(|(_, p)| {
                rows_in_storage(&resolve_storage_dir(p), handle.schema()).unwrap_or(0)
            })
            .expect("partition");
        let built = build_partition(
            &ctx,
            &spec,
            handle.table_id(),
            handle.schema(),
            &final_schema,
            &actions,
            &using_plans,
            &fill_plans,
            part_root,
            *date,
            Some(&handle),
        )
        .expect("build");
        // Abandoned build (kill before propose): live dict untouched.
        assert_eq!(
            db.symbols(),
            dict_before,
            "prebuild must not publish dictionary entries"
        );
        assert!(
            db.resolve_symbol("NEWDEF").is_none(),
            "new default symbol must not be live before publish"
        );
        // The tmp references the provisional id the marker records.
        let provisional = u32::try_from(base).expect("base fits u32");
        let col_bytes = fs::read(built.tmp.join("d")).expect("read baked column");
        assert_eq!(col_bytes.len(), 8, "two rows fill the default");
        assert_eq!(
            col_bytes,
            [provisional.to_le_bytes(), provisional.to_le_bytes()].concat(),
            "baked rows carry the provisional id (N=2 rows)"
        );
        let (mbase, msymbols) = read_alter_symbols_marker(&built.tmp.join(ALTER_SYMBOLS_FILE))
            .expect("read marker")
            .expect("marker present");
        assert_eq!(mbase, base);
        assert_eq!(msymbols, ["NEWDEF"]);
        // Publish-side flush lands the symbol on its provisional id.
        ctx.interner.flush_staged().expect("flush");
        assert_eq!(db.resolve_symbol("NEWDEF"), Some(provisional));
    }

    /// Standalone (non-replicated) engines keep live interning: the
    /// SQL path is unchanged end to end.
    #[test]
    fn standalone_alter_still_interns_live() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)")
            .expect("insert");
        engine
            .execute("ALTER TABLE t ADD COLUMN d SYMBOL DEFAULT 'SADEF' NOT NULL")
            .expect("alter");
        match engine.execute("SELECT d FROM t") {
            Ok(crate::QueryResult::Rows(rs)) => {
                assert_eq!(rs.to_text_rows(), vec![vec![Some("SADEF".into())]]);
            }
            other => panic!("unexpected result: {other:?}"),
        }
        let sym = crate::symbol::parse_sym_bytes(&fs::read(root.join("sym")).expect("read sym"))
            .expect("parse sym")
            .symbols;
        assert!(
            sym.iter().any(|s| s == "SADEF"),
            "standalone interns live: {sym:?}"
        );
    }

    /// The staged flush must be durable in the `sym` FILE, not only
    /// in the dictionary BufWriter: a kill after this ALTER applied
    /// (before any later flush) restarts from the file, and a
    /// symbol that exists only in the buffer is lost while the
    /// schema already carries the new version.
    #[test]
    fn staged_flush_is_durable_in_sym_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = Database::open(dir.path()).expect("open db");
        assert_eq!(db.intern_symbol("A").expect("live intern"), 0);
        db.flush().expect("flush");
        let staged = Interner::staged(&db, db.symbol_count());
        assert_eq!(staged.intern("NEW1").expect("staged"), 1);
        staged.flush_staged().expect("flush staged");
        // No db.flush() here: flush_staged itself must have pushed
        // the buffered append to the OS (and fsynced it).
        assert_eq!(
            crate::symbol::parse_sym_bytes(&fs::read(dir.path().join("sym")).expect("read sym"))
                .expect("parse sym")
                .symbols,
            vec!["A".to_string(), "NEW1".to_string()],
            "staged flush must leave the sym file durable"
        );
    }

    /// Heal path: a restarted node whose dictionary file lacks the
    /// previous ALTER's staged symbol (in-memory flush lost to a
    /// kill; the ALTER record itself already applied, so it is
    /// never replayed) re-flushes it from the live generation's
    /// marker before the next ALTER takes its provisional base.
    #[test]
    fn live_generation_marker_heals_missing_staged_symbol() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)")
            .expect("insert");
        let db = match engine.backend() {
            Backend::Disk { db } => db,
            Backend::Mem { .. } => panic!("disk engine expected"),
        };
        let base = db.symbol_count();
        // Simulate the lost buffered flush: the live generation
        // carries the previous ALTER's marker, the dictionary
        // (in memory and in its file) does not have the symbol.
        let partitions = scan_partitions(&root, "t");
        assert!(!partitions.is_empty(), "at least one partition");
        for (_, part_root) in &partitions {
            let live = resolve_storage_dir(part_root);
            fs::write(
                live.join(ALTER_SYMBOLS_FILE),
                format!("base={base}\nHEALED\n"),
            )
            .expect("write marker");
        }
        assert!(db.resolve_symbol("HEALED").is_none(), "symbol lost");
        flush_live_generation_alter_symbols(&engine, "t").expect("heal flush");
        assert_eq!(
            db.resolve_symbol("HEALED"),
            Some(u32::try_from(base).unwrap())
        );
        let sym = crate::symbol::parse_sym_bytes(&fs::read(root.join("sym")).expect("read sym"))
            .expect("parse sym")
            .symbols;
        assert!(
            sym.iter().any(|s| s == "HEALED"),
            "healed symbol durable: {sym:?}"
        );
        // Idempotent: a second heal resolves to the same id.
        flush_live_generation_alter_symbols(&engine, "t").expect("heal again");
        assert_eq!(
            db.resolve_symbol("HEALED"),
            Some(u32::try_from(base).unwrap())
        );
    }

    /// Marker replay is per-marker independent: replaying two live
    /// generations whose markers carry different bases through ONE
    /// shared ctx must flush each marker against its own base (the
    /// shared staged ctx used to hard-error on the second base).
    /// A stale/foreign marker still fails loudly (see the tamper
    /// cases in the cluster harness): ids are verified, never remapped.
    #[test]
    fn marker_replay_is_independent_per_marker() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
            .expect("create");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)")
            .expect("insert");
        let db = match engine.backend() {
            Backend::Disk { db } => db,
            Backend::Mem { .. } => panic!("disk engine expected"),
        };
        let base = db.symbol_count();
        // Two generations with markers of successive bases, as a
        // node killed mid-publish can legitimately hold (one
        // partition flipped by the later ALTER, the other still on
        // the earlier ALTER's generation).
        let gen_a = root.join("gen-marker-a");
        let gen_b = root.join("gen-marker-b");
        fs::create_dir_all(&gen_a).expect("gen a");
        fs::create_dir_all(&gen_b).expect("gen b");
        fs::write(
            gen_a.join(ALTER_SYMBOLS_FILE),
            format!("base={base}\nMARKER_A\n"),
        )
        .expect("marker a");
        fs::write(
            gen_b.join(ALTER_SYMBOLS_FILE),
            format!("base={}\nMARKER_B\n", base + 1),
        )
        .expect("marker b");
        let ctx = AlterCtx {
            planner: &engine,
            dict: engine.symbol_snapshot(),
            interner: Interner::staged(db, base),
        };
        flush_alter_symbols_from_gen(&ctx, &gen_a).expect("replay marker a");
        flush_alter_symbols_from_gen(&ctx, &gen_b).expect("replay marker b");
        assert_eq!(
            db.resolve_symbol("MARKER_A"),
            Some(u32::try_from(base).unwrap())
        );
        assert_eq!(
            db.resolve_symbol("MARKER_B"),
            Some(u32::try_from(base + 1).unwrap())
        );
        let sym = crate::symbol::parse_sym_bytes(&fs::read(root.join("sym")).expect("read sym"))
            .expect("parse sym")
            .symbols;
        assert!(
            sym.windows(2).any(|w| w == ["MARKER_A", "MARKER_B"]),
            "both durable: {sym:?}"
        );
        // 100 further successive marker pairs (bases base+2+2k and
        // base+3+2k), replayed through the same shared ctx: every
        // marker lands on its own base's ids, byte-identical order.
        for k in 0..100usize {
            let ga = root.join(format!("gen-loop-a-{k}"));
            let gb = root.join(format!("gen-loop-b-{k}"));
            fs::create_dir_all(&ga).expect("gen loop a");
            fs::create_dir_all(&gb).expect("gen loop b");
            fs::write(
                ga.join(ALTER_SYMBOLS_FILE),
                format!("base={}\nLOOP{k}A\n", base + 2 + 2 * k),
            )
            .expect("marker loop a");
            fs::write(
                gb.join(ALTER_SYMBOLS_FILE),
                format!("base={}\nLOOP{k}B\n", base + 3 + 2 * k),
            )
            .expect("marker loop b");
            flush_alter_symbols_from_gen(&ctx, &ga).expect("replay loop a");
            flush_alter_symbols_from_gen(&ctx, &gb).expect("replay loop b");
            assert_eq!(
                db.resolve_symbol(&format!("LOOP{k}A")),
                Some(u32::try_from(base + 2 + 2 * k).unwrap())
            );
            assert_eq!(
                db.resolve_symbol(&format!("LOOP{k}B")),
                Some(u32::try_from(base + 3 + 2 * k).unwrap())
            );
        }
        assert_eq!(db.symbol_count(), base + 202, "100 pairs flushed in order");
    }

    fn copy_dir_all(src: &Path, dst: &Path) {
        fs::create_dir_all(dst).expect("mkdir dst");
        for entry in fs::read_dir(src).expect("read_dir") {
            let entry = entry.expect("entry");
            let to = dst.join(entry.file_name());
            if entry.file_type().expect("type").is_dir() {
                copy_dir_all(&entry.path(), &to);
            } else {
                fs::copy(entry.path(), to).expect("copy file");
            }
        }
    }

    /// Idempotent-complete replay must finish a lagging partition:
    /// a kill between partition publishes leaves the catalog at the
    /// final version while one partition is still at the expected
    /// version. Replaying the ALTER record then has to publish that
    /// partition (schema + rows), not merely sweep generations —
    /// otherwise the NEXT alter fail-stops on the version mismatch
    /// and the node never converges.
    #[test]
    fn idempotent_replay_publishes_a_lagging_partition() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = crate::Engine::open(&root).expect("open engine");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-01 10:00:00', 'A', 1), \
                 ('2026-12-02 10:00:00', 'B', 2)",
            )
            .expect("insert");
        let handle = engine.lookup_table("t").expect("handle");
        let expected_version = handle.schema_version();
        let partitions = scan_partitions(&root, "t");
        assert!(
            partitions.len() >= 2,
            "seeded partitions: {}",
            partitions.len()
        );
        let lagging_root = partitions.last().expect("partition").1.clone();
        // Snapshot the lagging partition at the expected version.
        let snap = dir.path().join("snap-lagging");
        copy_dir_all(&lagging_root, &snap);
        engine
            .execute("ALTER TABLE t ADD COLUMN d SYMBOL DEFAULT 'NEWDEF' NOT NULL")
            .expect("alter");
        let handle = engine.lookup_table("t").expect("handle after alter");
        let final_schema = handle.schema().to_vec();
        let new_col_id = final_schema.last().expect("new column").id;
        let final_cluster = handle.cluster_by().map(|s| s.to_string());
        // Rewind the lagging partition to its pre-ALTER state, as a
        // kill between the two partition publishes leaves it: the
        // catalog is at the final version, this partition is not.
        fs::remove_dir_all(&lagging_root).expect("remove lagging");
        copy_dir_all(&snap, &lagging_root);
        let before = read_schema_file_full(&lagging_root.join(".schema")).expect("schema");
        assert_eq!(before.version, expected_version);
        apply_alter_table_record(
            &engine,
            999_001,
            "t",
            expected_version,
            &final_schema,
            final_cluster.as_deref(),
            &[AlterOp::AddColumn { id: new_col_id }],
            1,
        )
        .expect("idempotent replay finishes the lagging partition");
        let after = read_schema_file_full(&lagging_root.join(".schema")).expect("schema");
        assert_eq!(
            after.version,
            expected_version + 1,
            "lagging partition published by the replay"
        );
        // Rows from both partitions read back with the new column.
        match engine.execute("SELECT d FROM t") {
            Ok(crate::QueryResult::Rows(rs)) => {
                let rows = rs.to_text_rows();
                assert_eq!(rows.len(), 2, "both rows visible: {rows:?}");
                assert!(
                    rows.iter().all(|r| r[0].as_deref() == Some("NEWDEF")),
                    "new column default everywhere: {rows:?}"
                );
            }
            other => panic!("unexpected result: {other:?}"),
        }
    }
}
