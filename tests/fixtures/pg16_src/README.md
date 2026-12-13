# PostgreSQL 16.16 reference sources (read-only fixtures)

Unmodified files copied from the PostgreSQL 16.16 source tarball
(https://ftp.postgresql.org/pub/source/v16.16/), used ONLY as ground truth for
the psql meta-command / system-catalog compatibility layer:

- `psql/describe.c`, `psql/command.c` — every query psql 16 sends for `\d...`
- `catalog/pg_*.h` — exact column names/types of every system catalog
  (`CATALOG(pg_xxx, ...) { ... }` blocks), `pg_proc.dat`, `pg_type.dat`
- `system_views.sql`, `information_schema.sql` — view definitions

Licence: PostgreSQL Licence (BSD-style), (c) PostgreSQL Global Development Group
and the Regents of the University of California; the notice is in each file header,
and the full licence text is in `LICENSE.txt` in this directory.
Do not edit these files.
