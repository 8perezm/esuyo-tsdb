"""Independent Python model for the catalog/statistics expectations.

This model knows nothing about the Rust implementation. It takes the
same INSERT/DELETE/UPDATE operations the Rust tests apply and computes
the expected `pg_stat_user_tables` row by hand. Run it with no arguments
for the self-check, or with a PostgreSQL DSN to compare a live server:

    PYTHONPATH=$HOME/bench/pyclient python3 catalog_meta_model.py \
        "host=127.0.0.1 port=5432 user=esuyo dbname=esuyo"
"""

import sys

# (day, symbol, value) rows the Rust test inserts into `t`.
ROWS = [
    ("2026-12-11", "a", 1),
    ("2026-12-11", "b", 2),
    ("2026-12-12", "a", 3),
    ("2026-12-12", "b", 4),
]
DELETED_VALUE = 2
UPDATED_VALUE = 3


def expected():
    """Return (n_tup_ins, n_tup_upd, n_tup_del, n_live_tup, partitions)."""
    live = list(ROWS)
    n_ins = len(ROWS)
    n_del = sum(1 for r in live if r[2] == DELETED_VALUE)
    live = [r for r in live if r[2] != DELETED_VALUE]
    n_upd = sum(1 for r in live if r[2] == UPDATED_VALUE)
    n_ins += 0  # UPDATE rewrites cells, never inserts a row
    return (n_ins, n_upd, n_del, len(live), len({r[0] for r in ROWS}))


def check_server(dsn):
    import psycopg

    with psycopg.connect(dsn) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT n_tup_ins, n_tup_upd, n_tup_del, n_live_tup "
                "FROM pg_stat_user_tables WHERE relname = 't'"
            )
            actual = tuple(cur.fetchone())
    exp = expected()[:4]
    if actual != exp:
        raise SystemExit(f"model={exp} server={actual}")
    print("OK", dict(zip(("n_tup_ins", "n_tup_upd", "n_tup_del", "n_live_tup"), actual)))


if __name__ == "__main__":
    if len(sys.argv) > 1:
        check_server(sys.argv[1])
    else:
        print("expected", expected())
        assert expected() == (4, 1, 1, 3, 2)
