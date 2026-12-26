//! One statement-context snapshot for parallel boundaries (#252).
//!
//! Expression evaluation reads a bundle of session/statement
//! thread-locals: the notify hub (`pg_notify`, staged tx
//! notifications), session id (sequence `currval` owner, notify
//! staging key), session datestyle and intervalstyle, the session
//! time zone, the session GUC state and operator memory ceiling,
//! the role identity snapshot, the wire backend pid, and the
//! per-statement memory budget/limit override. Rayon and pool
//! workers never inherit the dispatching (statement) thread's
//! thread-locals, so every parallel task boundary that can
//! evaluate expressions must capture this snapshot on the
//! statement thread ([`StmtContext::capture`]) and re-enter it per
//! task ([`StmtContext::enter`]).
//!
//! The snapshot is deliberately cheap: one capture per statement
//! (or per parallel region), and per task only `Arc` clones plus
//! thread-local swaps — no per-row allocation where avoidable.
//! Fields that are already entered with the captured value on the
//! worker thread are left untouched.

use std::sync::{Arc, Mutex};

use super::mem_budget::QueryMemory;
use super::notify::NotifyHub;
use super::roles::IdentitySnapshot;
use super::session_guc::{OperatorCeilingGuard, SessionGucState};
use super::tz::{IntervalStyle, Zone};

/// Snapshot of every thread-local expression evaluation can read
/// or write, captured on the statement thread.
pub(crate) struct StmtContext {
    hub: Option<Arc<NotifyHub>>,
    session_id: u64,
    datestyle: String,
    interval_style: IntervalStyle,
    zone: Zone,
    guc: Option<Arc<Mutex<SessionGucState>>>,
    operator_ceiling: Option<u64>,
    identity: Option<Arc<IdentitySnapshot>>,
    pid: i32,
    mem: Option<Arc<QueryMemory>>,
    limit_override: Option<u64>,
}

impl StmtContext {
    /// Capture the calling thread's statement context. Call on the
    /// statement (dispatching) thread, before handing tasks to a
    /// pool — never inside a task closure.
    pub(crate) fn capture() -> Self {
        Self {
            hub: super::notify::current_hub(),
            session_id: super::sequences::current_session_id(),
            datestyle: super::tz::current_datestyle(),
            interval_style: super::tz::current_interval_style(),
            zone: super::tz::current_zone(),
            guc: super::session_guc::active_snapshot(),
            operator_ceiling: super::session_guc::operator_ceiling(),
            identity: super::roles::identity_snapshot(),
            pid: super::sessions::current_pid(),
            mem: super::mem_budget::current(),
            limit_override: super::mem_budget::limit_override(),
        }
    }

    /// Capture the statement context for wire `session_id` on
    /// behalf of `engine`, running `f` under the statement-entry
    /// thread-locals (session id, hub, GUC state, role identity,
    /// zone, intervalstyle) so [`Self::capture`] inside `f` sees
    /// the wire session's state. Used by the streaming scanners
    /// (`CopyOutScanner`/`SelectStreamScanner`), whose producers
    /// run on `spawn_blocking` threads that never saw statement
    /// entry: they capture this snapshot at construction and
    /// re-enter it per chunk. Synchronous only — never span an
    /// await (the caller is responsible for that, mirroring the
    /// existing zone guards in the wire layer).
    pub(crate) fn capture_with_engine_statement<R>(
        engine: &crate::Engine,
        session_id: u64,
        zone_name: Option<&str>,
        interval_style: Option<IntervalStyle>,
        f: impl FnOnce() -> R,
    ) -> R {
        let _sid = super::sequences::enter_session(session_id);
        let _zone = zone_name.map(super::tz::enter_zone);
        let _iv = interval_style.map(super::tz::enter_interval_style);
        let _hub = super::notify::enter_hub(&engine.notify_hub);
        let prev_identity = engine.begin_statement_identity().ok().flatten();
        let (prev_guc, ceiling) = engine.enter_statement_guc();
        let out = f();
        crate::Engine::leave_statement_guc(prev_guc, ceiling);
        super::roles::clear_identity_snapshot(prev_identity);
        out
    }

    /// Re-enter this snapshot on the current (worker) thread until
    /// the returned guard drops, restoring the previous values.
    pub(crate) fn enter(&self) -> StmtContextGuard {
        // Skip pieces already entered with the captured value
        // (nested entry, or a pool thread that just ran a task of
        // the same statement): the guard then leaves them alone.
        let hub = match (&self.hub, super::notify::current_hub()) {
            (Some(want), Some(have)) if Arc::ptr_eq(want, &have) => None,
            (Some(want), _) => Some(super::notify::enter_hub(want)),
            (None, _) => None,
        };
        let ds = if super::tz::current_datestyle() == self.datestyle {
            None
        } else {
            Some(super::tz::enter_datestyle(&self.datestyle))
        };
        let iv = if super::tz::current_interval_style() == self.interval_style {
            None
        } else {
            Some(super::tz::enter_interval_style(self.interval_style))
        };
        let guc_prev = match (&self.guc, super::session_guc::active_snapshot()) {
            (Some(want), Some(have)) if Arc::ptr_eq(want, &have) => None,
            (Some(want), _) => Some(super::session_guc::enter(Arc::clone(want))),
            (None, _) => None,
        };
        let identity_prev = match (&self.identity, super::roles::identity_snapshot()) {
            (Some(want), Some(have)) if Arc::ptr_eq(want, &have) => None,
            (Some(want), _) => Some(super::roles::enter_identity_arc(Arc::clone(want))),
            (None, _) => None,
        };
        let ceiling = match self.operator_ceiling {
            Some(want) if super::session_guc::operator_ceiling() == Some(want) => None,
            Some(want) => Some(super::session_guc::enter_operator_ceiling(want)),
            None => None,
        };
        let mem = match (&self.mem, super::mem_budget::current()) {
            (Some(want), Some(have)) if Arc::ptr_eq(want, &have) => None,
            (Some(want), _) => Some(super::mem_budget::QueryGuard::enter_existing(Arc::clone(
                want,
            ))),
            (None, _) => None,
        };
        let limit = match self.limit_override {
            Some(want) if super::mem_budget::limit_override() == Some(want) => None,
            Some(want) => Some(super::mem_budget::LimitOverride::new(want)),
            None => None,
        };
        let prev_pid = super::sessions::current_pid();
        super::sessions::set_current_pid(self.pid);
        let guard = StmtContextGuard {
            _zone: super::tz::enter_zone_value(&self.zone),
            _iv: iv,
            _ds: ds,
            _hub: hub,
            _sid: super::sequences::enter_session(self.session_id),
            _ceiling: ceiling,
            _mem: mem,
            _limit: limit,
            guc_prev,
            identity_prev,
            prev_pid,
        };
        #[cfg(debug_assertions)]
        self.debug_assert_entered();
        guard
    }

    /// Debug check that this snapshot is the one installed on the
    /// current thread. Called by [`Self::enter`] in debug builds
    /// and by tests, so a parallel boundary that forgets to enter
    /// the context fails loudly instead of silently evaluating
    /// with pool-thread defaults.
    #[cfg(debug_assertions)]
    fn debug_assert_entered(&self) {
        if let Some(want) = &self.hub {
            let have = super::notify::current_hub().expect("notify hub must be entered");
            debug_assert!(
                Arc::ptr_eq(want, &have),
                "StmtContext hub not entered on this thread"
            );
        }
        debug_assert_eq!(
            super::sequences::current_session_id(),
            self.session_id,
            "StmtContext session id not entered"
        );
        debug_assert_eq!(
            super::tz::current_datestyle(),
            self.datestyle,
            "StmtContext datestyle not entered"
        );
        debug_assert_eq!(
            super::tz::current_interval_style(),
            self.interval_style,
            "StmtContext intervalstyle not entered"
        );
        debug_assert_eq!(
            super::tz::current_zone(),
            self.zone,
            "StmtContext zone not entered"
        );
        if let Some(want) = &self.guc {
            let have = super::session_guc::active_snapshot().expect("session GUC must be entered");
            debug_assert!(
                Arc::ptr_eq(want, &have),
                "StmtContext GUC state not entered"
            );
        }
        if let Some(want) = self.operator_ceiling {
            debug_assert_eq!(
                super::session_guc::operator_ceiling(),
                Some(want),
                "StmtContext operator ceiling not entered"
            );
        }
        if let Some(want) = &self.identity {
            let have = super::roles::identity_snapshot().expect("role identity must be entered");
            debug_assert!(
                Arc::ptr_eq(want, &have),
                "StmtContext role identity not entered"
            );
        }
        debug_assert_eq!(
            super::sessions::current_pid(),
            self.pid,
            "StmtContext pid not entered"
        );
    }
}

/// RAII guard entered by [`StmtContext::enter`]; restores the
/// worker thread's previous thread-locals on drop.
pub(crate) struct StmtContextGuard {
    // RAII fields: held only for their `Drop` restores.
    _zone: super::tz::ZoneGuard,
    _iv: Option<super::tz::IntervalStyleGuard>,
    _ds: Option<super::tz::DatestyleGuard>,
    _hub: Option<super::notify::HubGuard>,
    _sid: super::sequences::SessionGuard,
    _ceiling: Option<OperatorCeilingGuard>,
    _mem: Option<super::mem_budget::QueryGuard>,
    _limit: Option<super::mem_budget::LimitOverride>,
    /// `Some(prev)` only when this guard entered a GUC state.
    guc_prev: Option<Option<Arc<Mutex<SessionGucState>>>>,
    /// `Some(prev)` only when this guard entered an identity.
    identity_prev: Option<Option<Arc<IdentitySnapshot>>>,
    prev_pid: i32,
}

impl Drop for StmtContextGuard {
    fn drop(&mut self) {
        if let Some(prev) = self.guc_prev.take() {
            super::session_guc::clear(prev);
        }
        if let Some(prev) = self.identity_prev.take() {
            super::roles::clear_identity_snapshot(prev);
        }
        super::sessions::set_current_pid(self.prev_pid);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `capture()` + `enter()` must carry every piece onto a fresh
    /// thread and restore that thread's defaults on drop. This is
    /// the unit-level guard for #252: a parallel boundary that
    /// enters only the zone (the old pattern) fails here.
    #[test]
    fn capture_enter_carries_full_context_and_restores() {
        let engine = crate::Engine::in_memory();
        let hub = Arc::clone(&engine.notify_hub);
        let _sid = super::super::sequences::enter_session(252_001);
        let _hub = super::super::notify::enter_hub(&hub);
        let prev_identity = engine.begin_statement_identity().expect("identity");
        let (prev_guc, ceiling) = engine.enter_statement_guc();
        super::super::tz::set_current_datestyle("German, DMY");
        super::super::tz::set_current_interval_style(IntervalStyle::SqlStandard);
        super::super::sessions::set_current_pid(424_252);
        let want_sid = super::super::sequences::current_session_id();
        let ctx = StmtContext::capture();

        let worker = std::thread::spawn(move || {
            // Fresh thread: pool-thread defaults before entry.
            assert_eq!(
                super::super::sequences::current_session_id(),
                super::super::sequences::DEFAULT_SESSION_ID
            );
            assert!(super::super::notify::current_hub().is_none());
            {
                let _g = ctx.enter();
                #[cfg(debug_assertions)]
                ctx.debug_assert_entered();
                assert_eq!(super::super::sequences::current_session_id(), want_sid);
                assert!(super::super::notify::current_hub().is_some_and(|h| Arc::ptr_eq(&h, &hub)));
                assert_eq!(
                    super::super::tz::current_datestyle(),
                    "German, DMY",
                    "datestyle carried"
                );
                assert_eq!(
                    super::super::tz::current_interval_style(),
                    IntervalStyle::SqlStandard,
                    "intervalstyle carried"
                );
                assert_eq!(
                    super::super::sessions::current_pid(),
                    424_252,
                    "pid carried"
                );
                assert!(
                    super::super::session_guc::active_snapshot().is_some(),
                    "GUC state carried"
                );
                assert!(
                    super::super::roles::identity_snapshot().is_some(),
                    "identity carried"
                );
            }
            // Restored on drop.
            assert!(super::super::notify::current_hub().is_none());
            assert_eq!(super::super::tz::current_datestyle(), "ISO, MDY");
            assert_eq!(
                super::super::tz::current_interval_style(),
                IntervalStyle::Postgres
            );
            assert_eq!(super::super::sessions::current_pid(), 0);
            assert!(super::super::session_guc::active_snapshot().is_none());
            assert!(super::super::roles::identity_snapshot().is_none());
        });
        worker.join().expect("worker thread");

        crate::Engine::leave_statement_guc(prev_guc, ceiling);
        super::super::roles::clear_identity_snapshot(prev_identity);
    }

    /// Parallel-site census for `src/sql/exec/` (post-split layout;
    /// pre-split `src/sql/exec.rs`) and `src/pg/copy/` (post-split
    /// layout; pre-split `src/pg/copy.rs`): adding a
    /// `par_iter`/`into_par_iter` site
    /// fails this test until the site is audited — either it
    /// enters a [`StmtContext`] (because it can evaluate
    /// expressions or format values under session state) or it is
    /// added to the documented no-expression-eval list in the
    /// #252 report and the count below is bumped.
    #[test]
    fn parallel_site_census_matches_audit() {
        // Non-test `par_iter`/`into_par_iter`/`par_chunks` sites in
        // exec.rs at audit time (#252): DELETE scan, UPDATE scan,
        // attr selection, run_select, dense-sym merge, relation
        // chunks, window segment sort (no eval), window kernels
        // (no eval), sample-by columns, sample-by parted,
        // sample-by streaming, nk dense sample (no eval), 3x
        // latest-on touch-slice (no eval), join probe (no eval),
        // asof residuals, window-join sweep, window-join HAVING,
        // window-join column merge (no eval) + its par_chunks,
        // window-join projection, wj transpose, wj per-key sweep,
        // asof gallop (no eval), asof scan (no eval), streaming
        // join, asof-relation chunks, complex select, entries
        // par_chunks_mut (no eval), par_sort x2 (no eval).
        const EXPECTED_EXEC: usize = 36;
        const EXPECTED_COPY: usize = 1;
        // #262: the two wire row encoders carry `IntervalStyle` by
        // value into their parallel encode tasks (no TLS read), so
        // they need no StmtContext entry — but they must stay in
        // the census so a new parallel site is audited.
        const EXPECTED_PG_MOD: usize = 1;
        const EXPECTED_SELECT_OUT: usize = 1;
        let root = env!("CARGO_MANIFEST_DIR");
        for (rel, want) in [
            ("src/sql/exec.rs", EXPECTED_EXEC),
            ("src/pg/copy.rs", EXPECTED_COPY),
            ("src/pg/mod.rs", EXPECTED_PG_MOD),
            ("src/pg/select_out.rs", EXPECTED_SELECT_OUT),
        ] {
            // `src/sql/exec.rs` is split into `src/sql/exec/*.rs`,
            // `src/pg/copy.rs` into `src/pg/copy/*.rs`, and
            // `src/pg/mod.rs` into sibling modules in `src/pg/`: census
            // every split module except the test blocks and the sibling
            // files that have their own entries or predate the split.
            const PRE_EXISTING: [&str; 7] = [
                "mod.rs",
                "tests.rs",
                "copy.rs",
                "copy_file.rs",
                "copy_out.rs",
                "select_out.rs",
                "subscription.rs",
            ];
            const TEST_FILES: [&str; 2] = ["tests.rs", "tests_part2.rs"];
            let (dir, skip): (Option<String>, &[&str]) = match rel {
                "src/sql/exec.rs" => (Some(format!("{root}/src/sql/exec")), &TEST_FILES),
                "src/pg/copy.rs" => (Some(format!("{root}/src/pg/copy")), &TEST_FILES),
                "src/pg/mod.rs" => (Some(format!("{root}/src/pg")), &PRE_EXISTING),
                _ => (None, &[]),
            };
            let mut texts = Vec::new();
            if rel != "src/sql/exec.rs" && rel != "src/pg/copy.rs" {
                texts.push(
                    std::fs::read_to_string(format!("{root}/{rel}"))
                        .unwrap_or_else(|e| panic!("read {rel}: {e}")),
                );
            }
            if let Some(dir) = dir {
                let mut paths: Vec<_> = std::fs::read_dir(&dir)
                    .unwrap_or_else(|e| panic!("read {dir}: {e}"))
                    .filter_map(|e| e.ok().map(|e| e.path()))
                    .filter(|p| {
                        p.extension().is_some_and(|x| x == "rs")
                            && p.file_name().is_some_and(|n| !skip.iter().any(|x| x == &n))
                    })
                    .collect();
                paths.sort();
                for p in paths {
                    texts.push(
                        std::fs::read_to_string(&p)
                            .unwrap_or_else(|e| panic!("read {}: {e}", p.display())),
                    );
                }
            }
            // Only the non-test part of each file.
            let (mut n_par, mut n_par_chunks, mut n_par_sort) = (0, 0, 0);
            for text in &texts {
                let body = text.split("#[cfg(test)]\nmod tests").next().unwrap_or(text);
                n_par += body.matches("par_iter").count();
                n_par_chunks += body.matches("par_chunks").count();
                n_par_sort += body.matches("par_sort_by").count();
            }
            let total = n_par + n_par_chunks + n_par_sort;
            assert_eq!(
                total, want,
                "{rel}: parallel-site census changed (par_iter={n_par} \
                 par_chunks={n_par_chunks} par_sort_by={n_par_sort}); audit the new \
                 site for StmtContext carry and bump the census in \
                 src/sql/stmt_context.rs"
            );
        }
    }
}
