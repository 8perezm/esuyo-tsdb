//! #616/#649: a malformed `<root>/.roles` must never fail open to an
//! empty catalog, and recovery must never resurrect a superseded
//! catalog. Round 2 design: `.roles` is ONE file published by ONE
//! rename, carrying two checksum-verified slots of the SAME catalog
//! version — there is no second file that can lag a version behind
//! after a power cut between writes/renames/syncs. A leftover
//! `.roles.bak` (round-1 design) is never read.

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

fn open_err_616(root: &std::path::Path) -> Error {
    match Engine::open(root) {
        Ok(_) => panic!("#616: Engine::open must refuse a .roles with no valid slot"),
        Err(e) => e,
    }
}

/// Byte offset just after the first slot's payload (start of the
/// second `SLOT` header line), or None if the file shape differs.
fn second_slot_offset(text: &str) -> Option<usize> {
    let first = text.find("\nSLOT\t")?;
    text[first + 1..]
        .find("\nSLOT\t")
        .map(|p| first + 1 + p + 1)
}

#[test]
fn slot1_damaged_recovers_exact_version_649() {
    // Truncate away slot 2 + END trailer: slot 1 alone must recover
    // the exact (latest) catalog, grants included.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_disk_616(root);
    let text = std::fs::read_to_string(root.join(".roles")).unwrap();
    let cut = second_slot_offset(&text).expect("two-slot .roles shape");
    std::fs::write(root.join(".roles"), &text[..cut]).unwrap();
    let e = Engine::open(root).unwrap();
    assert_alice616_intact(&e, "slot1-truncated recovery");
    drop(e);
    // Writer open repairs the file whole again.
    let healed = std::fs::read_to_string(root.join(".roles")).unwrap();
    assert!(
        healed.contains("\nEND\t"),
        "#649: recovered file rewritten whole"
    );
    let e = Engine::open(root).unwrap();
    assert_alice616_intact(&e, "post-repair open");
    eprintln!("malformed-616 cases examined: N=1 slot1-truncated-recovery");
}

#[test]
fn slot0_damaged_recovers_slot1_same_version_649() {
    // Flip one payload byte in slot 1 (its checksum then fails):
    // slot 2 carries the identical version and must recover it.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_disk_616(root);
    let mut text = std::fs::read_to_string(root.join(".roles")).unwrap();
    let at = text.find("alice616").expect("role row in slot payload");
    text.replace_range(at..at + 1, "x");
    std::fs::write(root.join(".roles"), &text).unwrap();
    let e = Engine::open(root).unwrap();
    assert_alice616_intact(&e, "slot0-damaged recovery");
    assert!(
        !e.role_can_login("xlice616"),
        "damaged slot must not be trusted"
    );
    eprintln!("malformed-616 cases examined: N=1 slot0-damaged-recovery");
}

#[test]
fn stale_bak_leftover_never_resurrects_revoked_grant_649() {
    // The reviewer p3 shape (#649): a pre-REVOKE `.roles.bak` left
    // beside a post-REVOKE `.roles`. Round-2 load never reads
    // `.roles.bak`; corrupting `.roles` afterwards must REFUSE,
    // never recover the stale copy and resurrect the grant.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_disk_616(root);
    let pre_revoke = std::fs::read(root.join(".roles")).unwrap();
    {
        let e = Engine::open(root).unwrap();
        e.execute("REVOKE SELECT ON t FROM alice616").unwrap();
    }
    // Stale round-1 style backup file (grant still present).
    std::fs::write(root.join(".roles.bak"), &pre_revoke).unwrap();
    // Intact post-revoke main still boots with the revoke enforced.
    let e = Engine::open(root).unwrap();
    assert!(e.role_can_login("alice616"));
    assert!(
        e.execute_as_user("SELECT a FROM t", 16101, "alice616")
            .is_err(),
        "#649: revoke must be enforced from intact .roles"
    );
    drop(e);
    // Now damage .roles (the #616 fault): refusal, no resurrection.
    std::fs::write(root.join(".roles"), GARBAGE_616).unwrap();
    let err = open_err_616(root);
    assert!(
        err.to_string().contains(".roles") && err.to_string().contains("refusing"),
        "#649: damaged .roles must refuse (stale .bak ignored), got: {err}"
    );
    eprintln!("malformed-616 cases examined: N=1 stale-bak-no-resurrection");
}

/// One catalog mutation exercised at every publish cut point.
/// `pre`/`post` are the exact `.roles` bytes before/after the
/// mutation (single rename publish). Cuts: before the rename
/// (`pre` bytes), after rename+sync (`post` bytes), and post bytes
/// with the duplicate slot destroyed (must still recover `post` —
/// never fall back to `pre`).
fn cut_point_case_649(
    name: &str,
    mutate: fn(&Engine),
    assert_pre: &dyn Fn(&Engine),
    assert_post: &dyn Fn(&Engine),
) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    {
        let e = Engine::open(root).unwrap();
        e.execute("CREATE TABLE t (a LONG, b TEXT)").unwrap();
        e.execute("CREATE ROLE alice616 LOGIN PASSWORD 'Str0ng!Passw0rd'")
            .unwrap();
        e.execute("GRANT SELECT ON t TO alice616").unwrap();
    }
    let pre = std::fs::read(root.join(".roles")).unwrap();
    {
        let e = Engine::open(root).unwrap();
        mutate(&e);
    }
    let post = std::fs::read(root.join(".roles")).unwrap();
    assert_ne!(pre, post, "{name}: mutation must change .roles");

    // Cut before the rename: pre bytes are the last acked state.
    std::fs::write(root.join(".roles"), &pre).unwrap();
    let e = Engine::open(root).unwrap();
    assert_pre(&e);
    drop(e);

    // Cut after rename + dir sync: post bytes are the durable state.
    std::fs::write(root.join(".roles"), &post).unwrap();
    let e = Engine::open(root).unwrap();
    assert_post(&e);
    drop(e);

    // Post bytes with slot 2 destroyed: recovery must yield post,
    // never the pre-revoke/pre-drop/pre-password-change catalog.
    let post_text = String::from_utf8(post).unwrap();
    let cut = second_slot_offset(&post_text).expect("two-slot .roles shape");
    std::fs::write(root.join(".roles"), &post_text[..cut]).unwrap();
    let e = Engine::open(root).unwrap();
    assert_post(&e);
    drop(e);
    eprintln!("malformed-616 cases examined: N=3 cut-points-{name}");
}

#[test]
fn revoke_cut_points_never_resurrect_649() {
    cut_point_case_649(
        "revoke",
        |e| {
            e.execute("REVOKE SELECT ON t FROM alice616").unwrap();
        },
        &|e| {
            e.execute_as_user("SELECT a FROM t", 16101, "alice616")
                .expect("pre cut: grant present (revoke not yet published)");
        },
        &|e| {
            assert!(
                e.execute_as_user("SELECT a FROM t", 16101, "alice616")
                    .is_err(),
                "post cut: revoked SELECT must stay revoked"
            );
        },
    );
}

#[test]
fn drop_role_cut_points_never_resurrect_649() {
    cut_point_case_649(
        "drop-role",
        |e| {
            // DROP ROLE refuses while the role holds privileges, so
            // the mutation under test is REVOKE + DROP as one step
            // from the pre bytes to the post bytes.
            e.execute("REVOKE SELECT ON t FROM alice616").unwrap();
            e.execute("DROP ROLE alice616").unwrap();
        },
        &|e| {
            assert!(e.role_can_login("alice616"), "pre cut: role present");
        },
        &|e| {
            assert!(
                !e.role_can_login("alice616"),
                "post cut: dropped role must stay dropped"
            );
        },
    );
}

#[test]
fn password_change_cut_points_never_resurrect_649() {
    cut_point_case_649(
        "password-change",
        |e| {
            e.execute("ALTER ROLE alice616 PASSWORD 'Newpass!Passw0rd2'")
                .unwrap();
        },
        &|e| {
            assert!(
                e.verify_role_cleartext("alice616", b"Str0ng!Passw0rd"),
                "pre cut: old password still verifies"
            );
        },
        &|e| {
            assert!(
                e.verify_role_cleartext("alice616", b"Newpass!Passw0rd2"),
                "post cut: new password verifies"
            );
            assert!(
                !e.verify_role_cleartext("alice616", b"Str0ng!Passw0rd"),
                "post cut: old password must stay dead"
            );
        },
    );
}

#[test]
fn malformed_roles_whole_file_refuses_open_616() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_disk_616(root);
    std::fs::write(root.join(".roles"), GARBAGE_616).unwrap();
    let err = open_err_616(root);
    assert!(
        err.to_string().contains(".roles") && err.to_string().contains("refusing"),
        "#616: refusal must name .roles and the refusal, got: {err}"
    );
    eprintln!("malformed-616 cases examined: N=1 refuse-whole-file");
}

#[test]
fn truncated_roles_at_line_boundary_refuses_616() {
    // Cut inside slot 1's payload: no complete valid slot exists.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_disk_616(root);
    let text = std::fs::read_to_string(root.join(".roles")).unwrap();
    let first_slot = text.find("\nSLOT\t").expect("slot header");
    let payload_start = text[first_slot..].find('\n').unwrap() + first_slot + 1;
    std::fs::write(root.join(".roles"), &text[..payload_start + 40]).unwrap();
    let err = open_err_616(root);
    assert!(
        err.to_string().contains(".roles"),
        "#616: mid-slot truncation must refuse, got: {err}"
    );
    eprintln!("malformed-616 cases examined: N=1 truncated-mid-slot");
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
    let e = Engine::open(root).unwrap();
    assert_alice616_intact(&e, "torn-tmp boot");
    eprintln!("malformed-616 cases examined: N=1 torn-tmp-boots");
}

/// #656 helpers: byte offsets into the (valid, pre-damage) file.
fn slot_payload_start_656(text: &str, which: usize) -> usize {
    let mut from = 0;
    let mut header = 0;
    for _ in 0..=which {
        let rel = text[from..]
            .find("SLOT\t")
            .unwrap_or_else(|| panic!("SLOT header {which} present"));
        header = from + rel;
        from = header + 5;
    }
    text[header..]
        .find('\n')
        .map(|p| header + p + 1)
        .expect("slot header newline")
}

fn damage_byte_656(root: &std::path::Path, offset: usize) {
    let mut bytes = std::fs::read(root.join(".roles")).unwrap();
    assert!(offset < bytes.len(), "#656 damage offset in file");
    bytes[offset] = 0xFF;
    std::fs::write(root.join(".roles"), &bytes).unwrap();
}

/// Heal check: a writer open must rewrite `.roles` whole (valid
/// UTF-8 text again, END trailer present), and a second open sees
/// the same recovered catalog.
fn assert_healed_656(root: &std::path::Path, ctx: &str, assert_cat: &dyn Fn(&Engine)) {
    let healed = std::fs::read_to_string(root.join(".roles"))
        .unwrap_or_else(|e| panic!("{ctx}: healed .roles must be valid UTF-8 text: {e}"));
    assert!(
        healed.contains("\nEND\t"),
        "{ctx}: healed .roles rewritten whole with END trailer"
    );
    let e = Engine::open(root).unwrap();
    assert_cat(&e);
}

/// Seed alice616 + grant, then REVOKE (the acked post state). The
/// #656 damage must recover exactly this post-revoke catalog —
/// never the pre-revoke grant, and never a refusal while a valid
/// slot remains.
fn seed_post_revoke_656(root: &std::path::Path) {
    seed_disk_616(root);
    let e = Engine::open(root).unwrap();
    e.execute("REVOKE SELECT ON t FROM alice616").unwrap();
}

fn assert_revoked_656(e: &Engine, ctx: &str) {
    assert!(e.role_can_login("alice616"), "{ctx}: role present");
    assert!(
        e.execute_as_user("SELECT a FROM t", 16101, "alice616")
            .is_err(),
        "{ctx}: revoked SELECT must stay revoked (no resurrection)"
    );
}

#[test]
fn utf8_byte_in_slot0_payload_recovers_slot1_656() {
    // The review2 diagnostic shape (`utf8_slot0_damage`): one
    // non-UTF-8 byte in slot 0's payload, slot 1 byte-exact.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_post_revoke_656(root);
    let text = std::fs::read_to_string(root.join(".roles")).unwrap();
    let start = slot_payload_start_656(&text, 0);
    let at = start + text[start..].find("alice616").unwrap();
    damage_byte_656(root, at);
    let e = Engine::open(root).unwrap();
    assert_revoked_656(&e, "slot0 non-UTF8 recovery");
    drop(e);
    assert_healed_656(root, "slot0 non-UTF8 heal", &|e| {
        assert_revoked_656(e, "slot0 healed reopen");
    });
    eprintln!("malformed-656 cases examined: N=1 slot0-payload-utf8-recovery");
}

#[test]
fn utf8_byte_in_slot1_payload_recovers_slot0_656() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_post_revoke_656(root);
    let text = std::fs::read_to_string(root.join(".roles")).unwrap();
    let start = slot_payload_start_656(&text, 1);
    let at = start + text[start..].find("alice616").unwrap();
    damage_byte_656(root, at);
    let e = Engine::open(root).unwrap();
    assert_revoked_656(&e, "slot1 non-UTF8 recovery");
    drop(e);
    assert_healed_656(root, "slot1 non-UTF8 heal", &|e| {
        assert_revoked_656(e, "slot1 healed reopen");
    });
    eprintln!("malformed-656 cases examined: N=1 slot1-payload-utf8-recovery");
}

#[test]
fn utf8_byte_in_slot0_header_recovers_slot1_656() {
    // A non-UTF-8 byte in slot 0's length field: that slot's frame
    // is unverifiable and must be rejected alone; slot 1 (same
    // generation) recovers and heals the file.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_post_revoke_656(root);
    let text = std::fs::read_to_string(root.join(".roles")).unwrap();
    let header = text.find("SLOT\t").unwrap() + 5;
    damage_byte_656(root, header);
    let e = Engine::open(root).unwrap();
    assert_revoked_656(&e, "slot0-header non-UTF8 recovery");
    drop(e);
    assert_healed_656(root, "slot0-header heal", &|e| {
        assert_revoked_656(e, "slot0-header healed reopen");
    });
    eprintln!("malformed-656 cases examined: N=1 slot0-header-utf8-recovery");
}

#[test]
fn utf8_bytes_in_both_slots_refuse_656() {
    // Fail-closed guard: with BOTH slots damaged the open must
    // refuse (never an empty catalog, never a resurrected grant).
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_post_revoke_656(root);
    let text = std::fs::read_to_string(root.join(".roles")).unwrap();
    let mut offsets = Vec::new();
    for which in 0..2 {
        let start = slot_payload_start_656(&text, which);
        offsets.push(start + text[start..].find("alice616").unwrap());
    }
    for at in offsets {
        damage_byte_656(root, at);
    }
    let err = open_err_616(root);
    assert!(
        err.to_string().contains(".roles") && err.to_string().contains("refusing"),
        "#656: both slots damaged must refuse, got: {err}"
    );
    eprintln!("malformed-656 cases examined: N=1 both-slots-utf8-refusal");
}

#[test]
fn utf8_byte_in_end_trailer_recovers_and_heals_656() {
    // Damage only the END trailer's SHA hex: both slots are still
    // valid, so the catalog recovers exactly and the writer open
    // rewrites the file whole.
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    seed_post_revoke_656(root);
    let text = std::fs::read_to_string(root.join(".roles")).unwrap();
    let end = text.rfind("\nEND\t").expect("END trailer") + 5;
    damage_byte_656(root, end);
    let e = Engine::open(root).unwrap();
    assert_revoked_656(&e, "END-trailer non-UTF8 recovery");
    drop(e);
    assert_healed_656(root, "END-trailer heal", &|e| {
        assert_revoked_656(e, "END-trailer healed reopen");
    });
    eprintln!("malformed-656 cases examined: N=1 end-trailer-utf8-recovery");
}

#[test]
fn fresh_dir_without_roles_file_still_opens_616() {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(dir.path()).unwrap();
    e.execute("CREATE TABLE t (a LONG)").unwrap();
    assert!(!e.has_roles(), "#616: fresh dir starts with no roles");
    e.execute("CREATE ROLE alice616 LOGIN PASSWORD 'Str0ng!Passw0rd'")
        .unwrap();
    assert!(e.role_can_login("alice616"));
    // The published file carries two identical slots.
    let text = std::fs::read_to_string(dir.path().join(".roles")).unwrap();
    assert!(
        second_slot_offset(&text).is_some(),
        "#649: two-slot .roles shape"
    );
    eprintln!("malformed-616 cases examined: N=1 fresh-open");
}
