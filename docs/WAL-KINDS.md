# WAL record kind registry

Every feature that adds a WAL record kind must take the next free number here, and merges must be checked against this table (two branches once picked the same number).

| Kind | Meaning | Branch/state |
|---|---|---|
| 29 / 30 | CREATE / DROP FUNCTION (UDF) | main |
| 31 / 32 | CREATE / DROP INDEX | main |
| 33 | Role catalog snapshot | feat/roles (not on main) |
| 34 / 35 / 36 | Materialized view publish / drop / rename | feat/matviews (not on main) |
| 37 | Set table constraints | feat/constraints (not on main) |
| 38 | Explicit-transaction disk DML commit (`TxDmlCommit`) | feat-txdml |
| 39+ | free | |
