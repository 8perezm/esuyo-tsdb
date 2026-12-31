//! #666 regression: a kill -9 during a snapshot install's
//! post-swap WAL reset must not brick the follower.
//!
//! The install swaps the root first and only afterwards resets
//! the WAL (`wal.reset_to`: BASE header commit point) and
//! persists the snapshot seq into `.repl_state`. A kill between
//! those two persists leaves, on the installed tree:
//!
//! ```text
//! wal/BASE       base_seq = snapshot seq   (empty WAL rests there)
//! .repl_state    applied_seq = pre-install value (<< snapshot seq)
//! ```
//!
//! Pre-fix restart panicked in debug builds
//! (`recover_open_txs_from_wal`: `last - scan_from + 1` underflow
//! with `scan_from` past `last_seq`) and refused with a wrapping
//! `LogGap` in release builds. These tests reconstruct that exact
//! on-disk shape (a completed install, then the pre-install
//! `.repl_state` bytes restored over it — the file a kill would
//! have left, CRC and all) and assert the node restarts on the
//! installed root with exactly the snapshot rows, adopts the WAL
//! base consistently in memory AND on disk, then keeps working:
//! the next replicated record applies and a later install
//! succeeds. A real mid-range WAL hole must still refuse the
//! open loudly (negative control for the adoption).

#![cfg(feature = "server")]

use std::path::{Path, PathBuf};
use std::sync::Arc;

use esuyo_tsdb::repl::log::crc32c;
use esuyo_tsdb::repl::snapshot::{create_snapshot, install_snapshot};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ReplConfig, ReplState, Value};

fn try_repl_engine(
    root: &Path,
    role: Role,
    node: &str,
) -> Result<(Arc<Engine>, Arc<ReplState>), String> {
    std::fs::create_dir_all(root).map_err(|e| e.to_string())?;
    let state = ReplState::new(
        root.to_path_buf(),
        ReplConfig {
            node_id: node.to_string(),
            initial_role: Some(role),
            ..Default::default()
        },
    )
    .map_err(|e| e.to_string())?;
    let _ = state.set_role(role);
    let engine = Engine::open_with_options(
        root,
        EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        },
    )
    .map_err(|e| e.to_string())?;
    Ok((Arc::new(engine), state))
}

fn repl_engine(root: &Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    try_repl_engine(root, role, node).expect("engine open")
}

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

/// Sorted `id` values of table `s`.
fn ids(engine: &Engine) -> Vec<i64> {
    match engine
        .execute("SELECT id FROM s ORDER BY id")
        .expect("select ids")
    {
        QueryResult::Rows(rs) => rs
            .rows()
            .iter()
            .map(|r| match r.first() {
                Some(Value::Long(n)) => *n,
                other => panic!("unexpected id {other:?}"),
            })
            .collect(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn copy_tree(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).expect("copy dest");
    for entry in std::fs::read_dir(src).expect("copy src") {
        let entry = entry.expect("copy entry");
        let to = dst.join(entry.file_name());
        if entry.path().is_dir() {
            copy_tree(&entry.path(), &to);
        } else {
            std::fs::copy(entry.path(), &to).expect("copy file");
        }
    }
}

fn persisted_applied_seq(repl_root: &Path) -> u64 {
    let text = std::fs::read_to_string(repl_root.join(".repl_state")).expect("read repl_state");
    for line in text.lines() {
        if let Some(v) = line.trim().strip_prefix("applied_seq=") {
            return v.trim().parse().expect("applied_seq value");
        }
    }
    panic!("applied_seq missing from .repl_state:\n{text}");
}

fn persisted_snap_base(repl_root: &Path) -> Option<(u64, u64)> {
    let text = std::fs::read_to_string(repl_root.join(".repl_state")).expect("read repl_state");
    let field = |name: &str| -> Option<u64> {
        text.lines()
            .filter_map(|l| l.trim().strip_prefix(name))
            .next()
            .and_then(|v| v.trim().parse().ok())
    };
    match (field("snap_base_seq="), field("snap_base_term=")) {
        (Some(seq), Some(term)) => Some((seq, term)),
        _ => None,
    }
}

/// Persisted snapshot-base record CRC (`snap_base_crc=` line), when
/// the persisted identity carries one (#669).
fn persisted_snap_base_crc(repl_root: &Path) -> Option<u32> {
    let text = std::fs::read_to_string(repl_root.join(".repl_state")).expect("read repl_state");
    text.lines()
        .filter_map(|l| l.trim().strip_prefix("snap_base_crc="))
        .next()
        .and_then(|v| u32::from_str_radix(v.trim(), 16).ok())
}

/// Rewrite `.repl_state` dropping every `snap_base_*` line and
/// re-fixing the CRC trailer: the exact file the install's
/// applied-persist (but not yet the snapshot-base persist) leaves
/// behind in the #666 window.
fn strip_snap_base_from_state(repl_root: &Path) {
    let path = repl_root.join(".repl_state");
    let text = std::fs::read_to_string(&path).expect("read repl_state");
    let mut body = String::new();
    for line in text.lines() {
        if line.starts_with("crc=") || line.starts_with("snap_base_") {
            continue;
        }
        body.push_str(line);
        body.push('\n');
    }
    let fixed = format!("{body}crc={:08x}\n", crc32c(body.as_bytes()));
    std::fs::write(&path, fixed).expect("rewrite repl_state without snap_base");
}

/// Edit the `seq=`/`term=` header lines of the installed
/// `snapshot.manifest` (the reviewer's forged-manifest shapes).
fn edit_manifest(repl_root: &Path, seq: Option<u64>, term: Option<u64>) {
    let path = repl_root.join("snapshot.manifest");
    let text = std::fs::read_to_string(&path).expect("read snapshot.manifest");
    let mut out = String::new();
    for line in text.lines() {
        if let Some(v) = seq {
            if line.starts_with("seq=") {
                out.push_str(&format!("seq={v}\n"));
                continue;
            }
        }
        if let Some(v) = term {
            if line.starts_with("term=") {
                out.push_str(&format!("term={v}\n"));
                continue;
            }
        }
        out.push_str(line);
        out.push('\n');
    }
    std::fs::write(&path, out).expect("rewrite snapshot.manifest");
}

fn drop_engine(engine: Arc<Engine>, state: Arc<ReplState>) {
    engine.abandon_replication();
    drop(engine);
    drop(state);
}

fn replay_range(engine: &Engine, leader_state: &Arc<ReplState>, from: u64, to: u64) {
    let wal = leader_state.wal().expect("leader wal");
    // Append-then-apply, like the real follower stream: the
    // follower WAL must retain the frames for restart shapes
    // below to exist at all (`apply_log_record` alone writes
    // only column files).
    let follower_wal = engine.replication().and_then(|s| s.wal());
    for seq in from.max(1)..=to {
        if let Some(rec) = wal.read_at(seq).expect("read wal") {
            if let Some(fw) = &follower_wal {
                fw.append_at(&rec)
                    .unwrap_or_else(|e| panic!("append seq {seq}: {e}"));
            }
            engine
                .apply_log_record(&rec)
                .unwrap_or_else(|e| panic!("apply seq {seq}: {e}"));
        }
    }
    if let Some(fw) = &follower_wal {
        fw.sync().expect("sync follower wal");
    }
}

/// Leader seeded exactly like issue #666: CREATE + three INSERTs
/// (ids 10, 20, 30) and a snapshot at the tip.
struct Seed {
    leader: Arc<Engine>,
    lstate: Arc<ReplState>,
    snap_dir: PathBuf,
    manifest: esuyo_tsdb::repl::snapshot::SnapshotManifest,
}

fn seed_leader(base: &Path) -> Seed {
    let (leader, lstate) = repl_engine(&base.join("leader"), Role::Leader, "leader");
    ok(&leader, "CREATE TABLE s (ts TIMESTAMP, id LONG, px DOUBLE)");
    for (sec, id) in [(0, 10), (1, 20), (2, 30)] {
        ok(
            &leader,
            &format!("INSERT INTO s VALUES ('2026-12-11 10:00:0{sec}', {id}, {id}.0)"),
        );
    }
    let snap_dir = base.join("snap");
    let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot");
    assert_eq!(ids(&leader), vec![10, 20, 30], "leader seed rows");
    assert_eq!(
        lstate.applied_seq(),
        manifest.seq,
        "snapshot taken at the leader tip"
    );
    Seed {
        leader,
        lstate,
        snap_dir,
        manifest,
    }
}

fn write_base_header(root: &Path, seq: u64, term: u64, leader: u64, resetting: bool) {
    let body = format!(
        "# esuyo-wal-base v1\nbase_seq={seq}\nbase_term={term}\nbase_leader={leader}\nstate={}\n",
        if resetting { "resetting" } else { "live" }
    );
    let text = format!("{body}crc={:08x}\n", crc32c(body.as_bytes()));
    std::fs::write(root.join("wal").join("BASE"), text).expect("write BASE");
}

/// Flip the installed BASE header between `live` and `resetting`
/// (the two post-swap reset commit-point shapes), preserving its
/// seq/term/leader and fixing the CRC.
fn rewrite_base_state(root: &Path, resetting: bool) {
    let path = root.join("wal").join("BASE");
    let text = std::fs::read_to_string(&path).expect("read BASE");
    let field = |name: &str| -> String {
        text.lines()
            .filter_map(|l| l.strip_prefix(name))
            .next()
            .unwrap_or_else(|| panic!("BASE field {name} missing:\n{text}"))
            .trim()
            .to_string()
    };
    let seq: u64 = field("base_seq=").parse().expect("base_seq");
    let term: u64 = field("base_term=").parse().expect("base_term");
    let leader: u64 = field("base_leader=").parse().expect("base_leader");
    write_base_header(root, seq, term, leader, resetting);
}

/// Delete one whole WAL frame (by record seq) from a segment
/// file: frames are `[len u32][crc u32][term][leader][seq]...`
/// with `len` counting everything after the length prefix.
fn delete_frame_seq(seg: &Path, target_seq: u64) {
    let mut bytes = std::fs::read(seg).expect("read segment");
    let mut off = 0usize;
    let mut found = None;
    loop {
        if off + 4 > bytes.len() {
            break;
        }
        let body_len = u32::from_le_bytes(bytes[off..off + 4].try_into().unwrap()) as usize;
        if body_len == 0 || off + 4 + body_len > bytes.len() {
            break;
        }
        let seq = u64::from_le_bytes(bytes[off + 24..off + 32].try_into().unwrap());
        if seq == target_seq {
            found = Some((off, off + 4 + body_len));
            break;
        }
        off += 4 + body_len;
    }
    let (start, end) = found.unwrap_or_else(|| panic!("frame seq {target_seq} not in {seg:?}"));
    bytes.drain(start..end);
    std::fs::write(seg, bytes).expect("rewrite segment");
}

/// The #666 window, both BASE shapes: kill after `reset_to`'s
/// BASE commit point (live header, or still `resetting` — WAL
/// open resolves that to live before the scan runs), before the
/// `.repl_state` persist of the snapshot seq.
#[test]
fn restart_after_kill_in_wal_reset_adopts_base() {
    for resetting in [false, true] {
        let base = tempfile::tempdir().expect("tempdir");
        let seed = seed_leader(base.path());
        let seq = seed.manifest.seq;
        let froot = base.path().join("follower");

        let (follower, fstate) = repl_engine(&froot, Role::Replica, "follower");
        // The exact persisted file a kill in the window leaves
        // behind: pre-install applied_seq (0 on this fresh node).
        let pre_install_state =
            std::fs::read(froot.join(".repl_state")).expect("pre-install .repl_state");
        let install_dir = base.path().join("install-a");
        copy_tree(&seed.snap_dir, &install_dir);
        install_snapshot(&follower, &fstate, &install_dir, &seed.manifest, false)
            .expect("install snapshot");
        assert_eq!(ids(&follower), vec![10, 20, 30], "installed rows");
        assert_eq!(fstate.applied_seq(), seq);
        assert_eq!(
            fstate.wal().expect("follower wal").wal_base().0,
            seq,
            "install resets the WAL to the snapshot base"
        );
        drop_engine(follower, fstate);

        // Reconstruct the kill window on disk.
        std::fs::write(froot.join(".repl_state"), &pre_install_state)
            .expect("restore pre-install .repl_state");
        assert_eq!(
            persisted_applied_seq(&froot),
            0,
            "precondition: persisted applied_seq still pre-install"
        );
        if resetting {
            rewrite_base_state(&froot, true);
        }
        eprintln!(
            "snap666 wal-reset shape resetting={resetting} seq={seq}: \
             BASE at snapshot seq, persisted applied_seq=0 (N=1 shape)"
        );

        // The restart that panicked pre-fix (debug overflow;
        // release LogGap). Must open on the installed root.
        let (reopened, rstate) = repl_engine(&froot, Role::Replica, "follower");
        assert_eq!(ids(&reopened), vec![10, 20, 30], "snapshot rows survive");
        assert_eq!(
            rstate.applied_seq(),
            seq,
            "restart adopts the WAL base as applied"
        );
        assert_eq!(
            persisted_applied_seq(&froot),
            seq,
            ".repl_state persisted back in agreement with wal/BASE"
        );
        let wal = rstate.wal().expect("reopened wal");
        assert_eq!(wal.wal_base().0, seq, "BASE unchanged by adoption");
        assert_eq!(wal.first_seq(), seq + 1, "empty WAL rests at base + 1");
        assert_eq!(wal.last_seq(), seq, "empty WAL last_seq rests at base");
        assert_eq!(
            persisted_snap_base(&froot),
            Some((seq, seed.manifest.term)),
            "snapshot-base identity restored from the BASE header"
        );

        // Replication still works: the leader's next record
        // (seq + 1) appends to the adopted WAL and applies once.
        ok(
            &seed.leader,
            "INSERT INTO s VALUES ('2026-12-11 10:00:03', 40, 40.0)",
        );
        let tip = seed.lstate.applied_seq();
        replay_range(&reopened, &seed.lstate, seq + 1, tip);
        assert_eq!(
            ids(&reopened),
            vec![10, 20, 30, 40],
            "post-restart replication lands exactly once"
        );

        // A later install still works and rewinds to the snapshot.
        let install_dir2 = base.path().join("install-b");
        copy_tree(&seed.snap_dir, &install_dir2);
        install_snapshot(&reopened, &rstate, &install_dir2, &seed.manifest, false)
            .expect("later install after adoption");
        assert_eq!(ids(&reopened), vec![10, 20, 30], "later install rows");
        assert_eq!(rstate.applied_seq(), seq);
        assert_eq!(persisted_applied_seq(&froot), seq);
        drop_engine(reopened, rstate);
    }
    eprintln!("snap666 wal-reset shapes N=2 (live, resetting) passed");
}

/// The neighbouring window: kill after the root swap but before
/// `reset_to` (WAL still genesis-empty at base 0, applied still
/// pre-install). Restart must succeed on the installed root and
/// a retry install must converge (the leader's stream cannot
/// append past the genesis WAL head, so convergence goes through
/// the designed snapshot heal — asserted here end to end).
#[test]
fn restart_before_wal_reset_retries_install() {
    let base = tempfile::tempdir().expect("tempdir");
    let seed = seed_leader(base.path());
    let seq = seed.manifest.seq;
    let froot = base.path().join("follower");

    let (follower, fstate) = repl_engine(&froot, Role::Replica, "follower");
    let pre_install_state =
        std::fs::read(froot.join(".repl_state")).expect("pre-install .repl_state");
    let install_dir = base.path().join("install-a");
    copy_tree(&seed.snap_dir, &install_dir);
    install_snapshot(&follower, &fstate, &install_dir, &seed.manifest, false)
        .expect("install snapshot");
    drop_engine(follower, fstate);

    // Back the WAL reset out: genesis BASE, pre-install state.
    std::fs::write(froot.join(".repl_state"), &pre_install_state)
        .expect("restore pre-install .repl_state");
    write_base_header(&froot, 0, 0, 0, false);
    eprintln!("snap666 pre-reset shape seq={seq}: genesis BASE + applied_seq=0 (N=1 shape)");

    let (reopened, rstate) = repl_engine(&froot, Role::Replica, "follower");
    assert_eq!(ids(&reopened), vec![10, 20, 30], "installed rows survive");
    assert_eq!(
        rstate.applied_seq(),
        0,
        "genesis base carries no coverage to adopt"
    );

    // Retry install converges the watermark and the WAL base.
    let install_dir2 = base.path().join("install-b");
    copy_tree(&seed.snap_dir, &install_dir2);
    install_snapshot(&reopened, &rstate, &install_dir2, &seed.manifest, false)
        .expect("retry install");
    assert_eq!(ids(&reopened), vec![10, 20, 30]);
    assert_eq!(rstate.applied_seq(), seq);
    assert_eq!(persisted_applied_seq(&froot), seq);

    // And replication flows again after the retry install.
    ok(
        &seed.leader,
        "INSERT INTO s VALUES ('2026-12-11 10:00:03', 40, 40.0)",
    );
    let tip = seed.lstate.applied_seq();
    replay_range(&reopened, &seed.lstate, seq + 1, tip);
    assert_eq!(ids(&reopened), vec![10, 20, 30, 40]);
    drop_engine(reopened, rstate);
}

/// Negative control for the adoption: a WAL with a real
/// mid-range hole is NOT empty at its base and must still refuse
/// the open loudly. The intact shape opens first (control that
/// the harness itself works), then one frame is deleted.
#[test]
fn startup_tx_scan_still_reports_real_gap() {
    let base = tempfile::tempdir().expect("tempdir");
    let seed = seed_leader(base.path());
    let tip = seed.lstate.applied_seq();
    assert!(tip >= 3, "need at least 3 retained records, tip={tip}");
    let froot = base.path().join("follower");

    let (follower, fstate) = repl_engine(&froot, Role::Replica, "follower");
    let zero_state = std::fs::read(froot.join(".repl_state")).expect("zero .repl_state");
    replay_range(&follower, &seed.lstate, 1, tip);
    assert_eq!(ids(&follower), vec![10, 20, 30]);
    drop_engine(follower, fstate);

    // Intact control: persisted applied rewound to 0, full WAL
    // retained -> restart replays it all and opens.
    std::fs::write(froot.join(".repl_state"), &zero_state).expect("rewind applied to 0");
    let (reopened, rstate) = repl_engine(&froot, Role::Replica, "follower");
    assert_eq!(ids(&reopened), vec![10, 20, 30], "intact WAL control");
    assert_eq!(rstate.applied_seq(), tip);
    drop_engine(reopened, rstate);

    // Punch a hole: delete the seq-2 frame from the segment.
    std::fs::write(froot.join(".repl_state"), &zero_state).expect("rewind applied to 0");
    let wal_dir = froot.join("wal");
    let mut segs: Vec<PathBuf> = std::fs::read_dir(&wal_dir)
        .expect("read wal dir")
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "seg"))
        .collect();
    segs.sort();
    assert_eq!(segs.len(), 1, "one retained segment expected: {segs:?}");
    delete_frame_seq(&segs[0], 2);
    eprintln!(
        "snap666 real-gap shape: seq 2 frame deleted from {:?} (N=1 shape)",
        segs[0]
    );

    match try_repl_engine(&froot, Role::Replica, "follower") {
        Err(e) => {
            assert!(
                e.contains("missing seq") || e.contains("refused by index") || e.contains("gap"),
                "real gap must be reported loudly, got: {e}"
            );
            eprintln!("snap666 real gap refused as required: {e}");
        }
        Ok(_opened) => panic!("mid-range WAL hole must refuse the open (adopted silently)"),
    }
}

/// Install the seed snapshot on a fresh follower and drop the
/// engine, returning the follower root, the pre-install
/// `.repl_state` bytes and the manifest identity.
fn installed_follower(base: &Path, seed: &Seed) -> (PathBuf, Vec<u8>) {
    let froot = base.join("follower");
    let (follower, fstate) = repl_engine(&froot, Role::Replica, "follower");
    let pre_install_state =
        std::fs::read(froot.join(".repl_state")).expect("pre-install .repl_state");
    let install_dir = base.join("install-a");
    copy_tree(&seed.snap_dir, &install_dir);
    install_snapshot(&follower, &fstate, &install_dir, &seed.manifest, false)
        .expect("install snapshot");
    assert_eq!(ids(&follower), vec![10, 20, 30], "installed rows");
    drop_engine(follower, fstate);
    (froot, pre_install_state)
}

/// #669: adoption in the #666 window must restore the snapshot-base
/// record CRC from `snapshot.manifest` (both windows: applied still
/// pre-install, and applied already at the base with only the
/// snapshot-base persist lost), so the manual-failover overlap
/// probe keeps full `(term, CRC)` verification. Pre-fix, both
/// windows restored the identity with `crc=None`.
#[test]
fn restart_after_kill_in_wal_reset_restores_base_crc() {
    for already_at_base in [false, true] {
        let base = tempfile::tempdir().expect("tempdir");
        let seed = seed_leader(base.path());
        let seq = seed.manifest.seq;
        let term = seed.manifest.term;
        let crc = seed
            .manifest
            .base_record_crc
            .expect("seed snapshot must carry a base_record_crc (precondition)");
        let (froot, pre_install_state) = installed_follower(base.path(), &seed);

        if already_at_base {
            // Applied persist landed (applied_seq == snapshot seq),
            // the snapshot-base persist did not.
            strip_snap_base_from_state(&froot);
            assert_eq!(
                persisted_applied_seq(&froot),
                seq,
                "precondition: applied already at the base"
            );
            assert_eq!(
                persisted_snap_base(&froot),
                None,
                "precondition: no snapshot-base identity persisted"
            );
        } else {
            std::fs::write(froot.join(".repl_state"), &pre_install_state)
                .expect("restore pre-install .repl_state");
        }
        eprintln!(
            "basecrc669 restore shape already_at_base={already_at_base} seq={seq} term={term} crc={crc:08x} (N=1 shape)"
        );

        let (reopened, rstate) = repl_engine(&froot, Role::Replica, "follower");
        assert_eq!(ids(&reopened), vec![10, 20, 30], "snapshot rows survive");
        assert_eq!(rstate.applied_seq(), seq, "restart adopts the WAL base");
        assert_eq!(
            persisted_snap_base(&froot),
            Some((seq, term)),
            "snapshot-base (seq, term) restored"
        );
        assert_eq!(
            persisted_snap_base_crc(&froot),
            Some(crc),
            "snapshot-base CRC restored from snapshot.manifest (#669)"
        );

        // Replication still lands exactly once after adoption.
        ok(
            &seed.leader,
            "INSERT INTO s VALUES ('2026-12-11 10:00:03', 40, 40.0)",
        );
        let tip = seed.lstate.applied_seq();
        replay_range(&reopened, &seed.lstate, seq + 1, tip);
        assert_eq!(ids(&reopened), vec![10, 20, 30, 40]);
        drop_engine(reopened, rstate);
    }
    eprintln!("basecrc669 restore shapes N=2 (applied<base, applied==base) passed");
}

/// #669: when `snapshot.manifest` disagrees with the `wal/BASE`
/// header and no persisted snapshot-base identity explains the
/// difference, adoption must REFUSE the open loudly (the reviewer's
/// `manifest_seq_higher`, `manifest_term_higher` and
/// `base_seq_above_manifest` shapes) — never advance `applied_seq`
/// to an uncertified base and skip the records in between. The
/// refusal must happen before any adoption is persisted.
#[test]
fn restart_refuses_when_manifest_disagrees_with_wal_base() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Shape {
        ManifestSeqHigher,
        ManifestTermHigher,
        BaseSeqAboveManifest,
    }
    for shape in [
        Shape::ManifestSeqHigher,
        Shape::ManifestTermHigher,
        Shape::BaseSeqAboveManifest,
    ] {
        let base = tempfile::tempdir().expect("tempdir");
        let seed = seed_leader(base.path());
        let seq = seed.manifest.seq;
        let term = seed.manifest.term;
        let (froot, pre_install_state) = installed_follower(base.path(), &seed);

        match shape {
            Shape::ManifestSeqHigher => edit_manifest(&froot, Some(seq + 2), None),
            Shape::ManifestTermHigher => edit_manifest(&froot, None, Some(term + 6)),
            Shape::BaseSeqAboveManifest => write_base_header(
                &froot,
                seq + 2,
                term,
                seed.manifest.base_leader.unwrap_or(0),
                false,
            ),
        }
        std::fs::write(froot.join(".repl_state"), &pre_install_state)
            .expect("restore pre-install .repl_state");
        eprintln!(
            "basecrc669 mismatch shape {shape:?} seq={seq} term={term}: manifest/BASE disagree (N=1 shape)"
        );

        match try_repl_engine(&froot, Role::Replica, "follower") {
            Err(e) => {
                assert!(
                    e.contains("snapshot.manifest") && e.contains("wal/BASE"),
                    "mismatch must be refused naming both files, got: {e}"
                );
                eprintln!("basecrc669 mismatch {shape:?} refused as required: {e}");
            }
            Ok(opened) => {
                // `opened` is the engine Arc; name its applied seq
                // in the failure so a regression is diagnosable.
                let applied = opened
                    .0
                    .replication()
                    .map(|s| s.applied_seq())
                    .unwrap_or(u64::MAX);
                panic!(
                    "manifest/BASE mismatch {shape:?} must refuse the open \
                     (adopted silently at applied={applied})"
                );
            }
        }
        assert_eq!(
            persisted_applied_seq(&froot),
            0,
            "refusal must happen before the adoption is persisted"
        );
    }
    eprintln!("basecrc669 mismatch shapes N=3 refused");
}

/// #669 guard against over-refusal: crash-reachable shapes whose
/// base is legitimate must still open.
/// - No `snapshot.manifest` at all (backup-restore shape: the base
///   identity lives only in `.repl_state`/BASE): adopt with no CRC,
///   exactly as before.
/// - Stale manifest: a completed install persisted the snapshot
///   base `(seq, term)`, then the WAL base legitimately advanced
///   past it (compaction): the manifest describes that older,
///   already-installed snapshot, so the mismatch is explained by
///   the persisted identity and adoption proceeds.
#[test]
fn restart_still_opens_without_or_with_stale_manifest() {
    // Shape A: manifest deleted.
    {
        let base = tempfile::tempdir().expect("tempdir");
        let seed = seed_leader(base.path());
        let seq = seed.manifest.seq;
        let term = seed.manifest.term;
        let (froot, pre_install_state) = installed_follower(base.path(), &seed);
        std::fs::remove_file(froot.join("snapshot.manifest")).expect("delete manifest");
        std::fs::write(froot.join(".repl_state"), &pre_install_state)
            .expect("restore pre-install .repl_state");
        eprintln!("basecrc669 no-manifest shape seq={seq} (N=1 shape)");

        let (reopened, rstate) = repl_engine(&froot, Role::Replica, "follower");
        assert_eq!(ids(&reopened), vec![10, 20, 30], "snapshot rows survive");
        assert_eq!(rstate.applied_seq(), seq, "base adopted without manifest");
        assert_eq!(
            persisted_snap_base(&froot),
            Some((seq, term)),
            "identity restored from BASE header alone"
        );
        assert_eq!(
            persisted_snap_base_crc(&froot),
            None,
            "no CRC source without a manifest"
        );
        drop_engine(reopened, rstate);
    }
    // Shape B: stale manifest, base advanced past the installed
    // snapshot (compaction-shaped on-disk state).
    {
        let base = tempfile::tempdir().expect("tempdir");
        let seed = seed_leader(base.path());
        let seq = seed.manifest.seq;
        let term = seed.manifest.term;
        let (froot, _pre_install_state) = installed_follower(base.path(), &seed);
        // Completed-install state is on disk (applied == seq,
        // snap_base == (seq, term, crc)). Advance the WAL base one
        // seq past the manifest, empty WAL resting there — the
        // shape a compaction that dropped every segment leaves.
        write_base_header(
            &froot,
            seq + 1,
            term,
            seed.manifest.base_leader.unwrap_or(0),
            false,
        );
        assert_eq!(
            persisted_snap_base(&froot),
            Some((seq, term)),
            "precondition: installed snapshot identity persisted"
        );
        eprintln!(
            "basecrc669 stale-manifest shape manifest_seq={seq} base={} (N=1 shape)",
            seq + 1
        );

        let (reopened, rstate) = repl_engine(&froot, Role::Replica, "follower");
        assert_eq!(ids(&reopened), vec![10, 20, 30], "snapshot rows survive");
        assert_eq!(
            rstate.applied_seq(),
            seq + 1,
            "legitimately advanced base adopted, node not bricked"
        );
        drop_engine(reopened, rstate);
    }
    eprintln!("basecrc669 no-over-refusal shapes N=2 passed");
}
