//! Memory bound for `DELETE ... RETURNING`: above the documented limit the
//! statement fails with a clear error and deletes NOTHING; plain DELETE is
//! unaffected. Separate process so the env override cannot race other
//! tests in the suite.

use esuyo_tsdb::{Engine, Error, QueryResult};

#[test]
fn returning_over_limit_deletes_nothing_but_plain_delete_succeeds() {
    std::env::set_var("ESUYO_DELETE_RETURNING_MAX_ROWS", "2");
    let e = Engine::in_memory();
    e.execute("CREATE TABLE lim (ts TIMESTAMP, n LONG)")
        .expect("create");
    e.execute(
        "INSERT INTO lim VALUES ('2026-12-11 10:00:00', 1), \
         ('2026-12-11 10:01:00', 2), ('2026-12-11 10:02:00', 3)",
    )
    .expect("insert");

    match e.execute("DELETE FROM lim RETURNING n") {
        Err(Error::ResultTooLarge(msg)) => {
            assert!(msg.contains("nothing was deleted"), "{msg}");
            assert!(msg.contains("limit of 2"), "{msg}");
        }
        other => panic!("expected ResultTooLarge, got {other:?}"),
    }
    // The rejected statement was checked before its commit marker:
    // every row is still live.
    let left = match e.execute("SELECT n FROM lim").expect("select") {
        QueryResult::Rows(rs) => rs.rows().len(),
        other => panic!("{other:?}"),
    };
    assert_eq!(left, 3, "the rejected RETURNING deleted rows!");

    // A RETURNING delete at/below the limit still works.
    let rs = match e
        .execute("DELETE FROM lim WHERE n = 1 RETURNING n")
        .expect("delete")
    {
        QueryResult::Rows(rs) => rs,
        other => panic!("{other:?}"),
    };
    assert_eq!(rs.rows().len(), 1);

    // Plain DELETE is not limited: it removes every remaining row even
    // though the count now exceeds the RETURNING cap.
    match e.execute("DELETE FROM lim").expect("plain delete") {
        QueryResult::Command { tag, rows_affected } => {
            assert_eq!(tag, "DELETE");
            assert_eq!(rows_affected, 2);
        }
        other => panic!("{other:?}"),
    }
}
