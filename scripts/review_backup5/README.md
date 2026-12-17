# Review round 5 harness (independent review, branch fix/backup4)

Runs on the Linux benchmark machines only. No product source is modified by
this review. See `docs/review-backup5.md` for results.

Scripts:
- `fix.patch` — reverse-applied to a copy of the branch source on the laptop
  to build the pre-fix (round-4) `esuyo-server` for A/B.
- `to_main.patch` — `git diff HEAD main` applied to a source copy to build the
  true `main` oracle (no online backup / SQL BACKUP).
- `rb5_util.py` — helpers (imports review_backup4/rb4_util + rb).
- `corrupt5.py` — HIGH A corrupt/missing/zero column matrix, online +
  offline, empty-partition siblings, ALLOW CORRUPT / SQL marker / symlink.
- `churn5.py` — 500+ online backups under nasty churn incl. ALTER ADD COLUMN.
- `unmarked5.py` — build a pre-fix-style unmarked backup lacking a column
  and verify plain verify/restore refuse it.
- `speed5.py` — offline/online timing, INSERT/COPY, p99 during verify.
- `flake5.py` — stalled_stream_statement_timeout test loop under burners.
- `client5.py` / `JdbcBackup5.java` — 6th SQL result column via psycopg and
  JDBC `getString(6)`.
- `compat5.py` — cross-version backup/restore against the true `main` oracle.
- `zeroall5.py` — acknowledged all-zero-column offline backup gap reproduction.
- `nasty_nobk5.py` — DDL-churn control with no backups (isolates apply-poison
  race from the backup path).
- Feature-matrix compile checks were run directly as `cargo check` commands
  (no `feature5.sh` was kept).
