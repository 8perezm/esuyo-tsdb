"""Real SQLAlchemy 2.x Inspector + Core/ORM round-trip check.

    PYTHONPATH=$HOME/bench/tools/pylib:$HOME/bench/pyclient \
      python3 scripts/real_clients/check_sqlalchemy.py PORT
"""
import sys
from sqlalchemy import create_engine, inspect, text

port = int(sys.argv[1])
engine = create_engine(
    f"postgresql+psycopg://esuyo@127.0.0.1:{port}/esuyo", future=True
)
with engine.connect() as c:
    print("CONNECT", c.execute(text("SELECT version()")).scalar())

with engine.begin() as c:
    c.execute(text("DROP TABLE IF EXISTS sa_items"))
    c.execute(text("CREATE TABLE sa_items (id LONG PRIMARY KEY, v SYMBOL)"))

insp = inspect(engine)
for fn, args in [
    ("get_table_names", ()),
    ("get_view_names", ()),
    ("get_columns", ("sa_items",)),
    ("get_pk_constraint", ("sa_items",)),
    ("get_indexes", ("sa_items",)),
    ("get_foreign_keys", ("sa_items",)),
    ("has_table", ("sa_items",)),
]:
    try:
        print("OK  ", fn, args, "=>", str(getattr(insp, fn)(*args))[:400])
    except Exception as e:
        print("ERR ", fn, args, "=>", type(e).__name__, str(e).splitlines()[0][:200])

with engine.begin() as c:
    c.execute(text("INSERT INTO sa_items VALUES (1,'A'),(2,'B')"))
    print("CORE SELECT", c.execute(text("SELECT id,v FROM sa_items ORDER BY id")).all())

# N2/N3: two-column key reflection must list BOTH columns in order, not the
# first-element stub.
with engine.begin() as c:
    c.execute(text("DROP TABLE IF EXISTS sa_multi"))
    c.execute(text("CREATE TABLE sa_multi (ts TIMESTAMP, a LONG, b SYMBOL, PRIMARY KEY (a, b))"))
insp2 = inspect(engine)
pk = insp2.get_pk_constraint("sa_multi")
print("N2 multi-column get_pk_constraint", pk)
cols = pk.get("constrained_columns") or []
if len(cols) < 2:
    print("ERR  N2 multi-column PK reflection returned", cols)
print("N3 multi-column get_indexes", str(insp2.get_indexes("sa_multi"))[:400])

print("SQLALCHEMY DONE")
