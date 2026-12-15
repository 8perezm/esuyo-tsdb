# Review follow-up: DELETE inside an explicit transaction

**Status: confirmed, intentional — no silent correctness bug. No code change.**

## Reproduction (still reproduces as designed)

Inside `BEGIN`, stage rows with `INSERT`, then run `DELETE`, then
`ROLLBACK`:

```sql
BEGIN;
INSERT INTO t VALUES (...);          -- staged, invisible to others
DELETE FROM t WHERE ...;             -- runs immediately
ROLLBACK;
```

The `DELETE` publishes the staged rows first, applies immediately, and
`ROLLBACK` cannot undo it. This is the documented "publish-first"
semantics, not a leaked staged buffer:

- `docs/design/TRANSACTIONS.md` §1.5 defines the rule: `UPDATE`, `DELETE`
  and DDL cannot stage (they patch committed state), so inside a block
  they publish any staged rows first with a `WARNING`, then execute at
  once with a second `WARNING` that the statement is **not covered by
  this transaction**.
- `tests/transactions_pg.rs::dml_and_ddl_inside_block_execute_in_order_with_warnings`
  pins exactly this behaviour over the wire: it asserts the
  `published first` warning, the `DELETE ... not covered` warning, that
  an observer sees the published rows, that the DELETE takes effect, and
  that `COMMIT`/`ROLLBACK` only recaps the immediate changes.

So `ROLLBACK` being "ineffective" for the DELETE is loud and specified,
not silent; calling it a bug would contradict both the design and the
regression test.

## Why a true fix is a larger design problem

PostgreSQL implements transactional DELETE by staging *tombstones*: the
delete mask is session-local (and WAL-logged with the transaction's XID)
until commit, and other sessions' snapshots filter on it. This engine's
DELETE writes a committed tombstone bitmap directly
(`docs/design/DELETE.md`), which several fast paths consult without a
transaction-aware visibility check (index position lists, `deleted_state()`
tombstone filters, cluster storage). Making it transactional requires:

1. a per-session tombstone buffer merged into every read's visibility
   test (including index scans and cluster storage),
2. savepoint snapshots for that buffer,
3. replication/WAL of the tombstone keyed by the transaction, and
4. a decision on how a publish-first immediate DDL interacts with it.

That is a cross-cutting change to the storage visibility contract, well
beyond a safe follow-up. The smallest safe fix is therefore to keep the
specified publish-first semantics and ensure the behaviour is loud —
which the two warnings and the regression test already guarantee.

## Recommendation

Keep as-is. If the desired product behaviour is full transactional
DELETE, open a design issue for tombstone staging rather than changing
visibility semantics in a follow-up.
