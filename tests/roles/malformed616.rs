//! #616: a malformed `<root>/.roles` must never fail open to an empty
//! role catalog. Recovery is allowed only from the verified
//! same-version copy `<root>/.roles.bak` (written in the same proven
//! unit as `.roles`); with no verified source, `Engine::open` must
//! refuse loudly. A torn `.roles.tmp` leftover (power cut mid-persist)
//! must still boot on the intact `.roles`.

use super::*;

const GARBAGE_616: &str = "ESUYO-ROLES-V1\nNEXT\t11\nVERSION\t5\nROLE\tBROKEN\n";

fn seed_disk_616(root: &std::path::Path) {
    let e = Engine::open(root).unwrap();
    e.execute("CREATE TABLE t (a LONG, b TEXT)").unwrap();
    e.execute("CREATE ROLE alice616 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    e.execute("GRANT SELECT ON t TO alice616").unwrap();
    drop(e);
}

fn assert_alice616_intact(e: &Engine, ctx: &str) {
    assert!(
        e.role_can_login("alice616"),
        "{ctx}: alice616 must survive (roles not silently lost)"
    );
    e.execute_as_user("SELECT a FROM t", 16101, "alice616")
        .unwrap_or_else(|err| panic!("{ctx}: alice616 SELECT grant lost: {err}"));
    let err = e
        .execute_as_user("INSERT INTO t VALUES (1, 'x')", 16101, "alice616")
        .unwrap_err();
    assert_eq!(
        sqlstate(&err),
        "42501",
        "{ctx}: INSERT must stay denied: {err}"
    );
}

fn roles_bak(root: &std::path::Path) -> std::path::PathBuf {
    root.join(".roles.bak")
}

fn open_err_616(root: &std::path::Path) -> Error {
    match Engine::open(root) {
        Ok(_) => {
            panic!("#616: Engine::open must refuse a malformed .roles with no verified source")
        }
        Err(e) => e,
    }
}

#[test]
fn malformed_roles_main_recovers_from_verified_bak_616() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_disk_616(root);
    let bak = roles_bak(root);
    assert!(bak.is_file(), "#616: .roles.bak verified copy must exist");
    assert_eq!(
        std::fs::read(root.join(".roles")).unwrap(),
        std::fs::read(&bak).unwrap(),
        "#616: .roles.bak must be the same-version copy of .roles"
    );
    std::fs::write(root.join(".roles"), GARBAGE_616).unwrap();
    let e = Engine::open(root).unwrap();
    assert_alice616_intact(&e, "bak recovery");
    // Recovery repairs the primary so the next open is clean, and a
    // later mutation keeps main and bak byte-identical again.
    e.execute("CREATE ROLE bob616 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    drop(e);
    assert_eq!(
        std::fs::read(root.join(".roles")).unwrap(),
        std::fs::read(&bak).unwrap(),
        "#616: after a post-recovery mutation .roles/.roles.bak match"
    );
    let e = Engine::open(root).unwrap();
    assert!(
        e.role_can_login("alice616"),
        "alice616 after repair+mutation"
    );
    assert!(e.role_can_login("bob616"), "bob616 after repair+mutation");
    eprintln!("malformed-616 cases examined: N=1 bak-recovery");
}

#[test]
fn missing_roles_main_recovers_from_verified_bak_616() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_disk_616(root);
    std::fs::remove_file(root.join(".roles")).unwrap();
    let e = Engine::open(root).unwrap();
    assert_alice616_intact(&e, "missing-main bak recovery");
    eprintln!("malformed-616 cases examined: N=1 missing-main-recovery");
}

#[test]
fn malformed_roles_without_bak_refuses_open_616() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_disk_616(root);
    let _ = std::fs::remove_file(roles_bak(root));
    std::fs::write(root.join(".roles"), GARBAGE_616).unwrap();
    let err = open_err_616(root);
    let msg = err.to_string();
    assert!(
        msg.contains(".roles") && msg.contains("refusing"),
        "#616: refusal must name .roles and the refusal, got: {msg}"
    );
    eprintln!("malformed-616 cases examined: N=1 refuse-no-verified-source");
}

#[test]
fn truncated_roles_at_line_boundary_refuses_without_bak_616() {
    // A file cut at a line boundary parses as a *smaller* catalog in
    // the old format; only the checksum trailer detects it.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_disk_616(root);
    let _ = std::fs::remove_file(roles_bak(root));
    let text = std::fs::read_to_string(root.join(".roles")).unwrap();
    let cut: String = text.lines().take(3).map(|l| format!("{l}\n")).collect();
    std::fs::write(root.join(".roles"), cut).unwrap();
    let err = open_err_616(root);
    assert!(
        err.to_string().contains(".roles"),
        "#616: line-boundary truncation must refuse, got: {err}"
    );
    eprintln!("malformed-616 cases examined: N=1 truncated-line-boundary");
}

#[test]
fn truncated_roles_recovers_from_bak_616() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_disk_616(root);
    let text = std::fs::read_to_string(root.join(".roles")).unwrap();
    let half = &text[..text.len() / 2];
    std::fs::write(root.join(".roles"), half).unwrap();
    let e = Engine::open(root).unwrap();
    assert_alice616_intact(&e, "truncated-main bak recovery");
    eprintln!("malformed-616 cases examined: N=1 truncated-recovery");
}

#[test]
fn both_roles_files_malformed_refuses_open_616() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_disk_616(root);
    std::fs::write(root.join(".roles"), GARBAGE_616).unwrap();
    std::fs::write(roles_bak(root), "not a catalog\n").unwrap();
    let err = open_err_616(root);
    assert!(
        err.to_string().contains(".roles"),
        "#616: both files malformed must refuse, got: {err}"
    );
    eprintln!("malformed-616 cases examined: N=1 both-malformed");
}

#[test]
fn torn_roles_tmp_leftover_still_boots_616() {
    // Power cut mid-persist: `.roles.tmp` holds torn bytes, `.roles`
    // is still the complete pre-rename file. Boot must succeed.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_disk_616(root);
    let text = std::fs::read_to_string(root.join(".roles")).unwrap();
    std::fs::write(root.join(".roles.tmp"), &text[..text.len() / 2]).unwrap();
    std::fs::write(root.join(".roles.bak.tmp"), "torn").unwrap();
    let e = Engine::open(root).unwrap();
    assert_alice616_intact(&e, "torn-tmp boot");
    eprintln!("malformed-616 cases examined: N=1 torn-tmp-boots");
}

#[test]
fn fresh_dir_without_roles_files_still_opens_616() {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(dir.path()).unwrap();
    e.execute("CREATE TABLE t (a LONG)").unwrap();
    assert!(!e.has_roles(), "#616: fresh dir starts with no roles");
    e.execute("CREATE ROLE alice616 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    assert!(e.role_can_login("alice616"));
    eprintln!("malformed-616 cases examined: N=1 fresh-open");
}
