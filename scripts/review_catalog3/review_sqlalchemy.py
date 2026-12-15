"""SQLAlchemy 2.x real-client catalog/ORM review.

PYTHONPATH=$HOME/bench/tools/pylib:$HOME/bench/pyclient:$SCRIPTDIR \
  python3 review_sqlalchemy.py PORT [LABEL]
"""
import sys
from sqlalchemy import (
    create_engine, inspect, text, MetaData, Table, Column, Integer, String,
    Numeric, Boolean, DateTime, ForeignKey, select, update, delete, insert,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, Session
from common import setup_tables, oneline

port = int(sys.argv[1])
label = sys.argv[2] if len(sys.argv) > 2 else str(port)
url = f"postgresql+psycopg://esuyo@127.0.0.1:{port}/esuyo"
print(f"### SQLALCHEMY {label} port={port}")
try:
    engine = create_engine(url, future=True)
    with engine.connect() as c:
        print("CONNECT", c.execute(text("SELECT version()")).scalar())
except Exception as e:
    print("CONNECT-ERR", oneline(e))
    sys.exit(0)

def _exec(sql):
    # One connection/transaction per DDL so a rejected statement does not
    # abort the rest of the fixture setup.
    try:
        with engine.begin() as c:
            c.execute(text(sql))
    except Exception:
        raise


setup_tables(_exec)

insp = inspect(engine)


def call(name, *args):
    try:
        r = getattr(insp, name)(*args)
        print(f"OK {name}{args} => {r}")
    except Exception as e:
        print(f"ERR {name}{args} => {oneline(e)}")


for n in ("get_schema_names", "get_table_names", "get_view_names",
          "get_view_definition", "get_temp_table_names", "get_sequence_names"):
    if n == "get_view_definition":
        call(n, "rv_pk2")
    else:
        call(n)

for tbl in ("rv_pk2", "rv_pk3", "rv_nopk", "rv_types", "rv_parent",
            "rv_child", "RvMixed"):
    call("get_table_comment", tbl)
    call("get_columns", tbl)
    call("get_pk_constraint", tbl)
    call("get_foreign_keys", tbl)
    call("get_indexes", tbl)
    call("get_unique_constraints", tbl)
    call("get_check_constraints", tbl)
    call("has_table", tbl)

# Column type mapping summary (Python class + str) for every type column.
print("--- TYPE MAPPING ---")
try:
    cols = insp.get_columns("rv_types")
    for c in cols:
        t = c["type"]
        print(f"TYPEMAP {c['name']} py={type(t).__name__} str={t} nullable={c['nullable']} default={c.get('default')}")
except Exception as e:
    print("TYPEMAP-ERR", oneline(e))

# Table autoload with composite PK, keyed/out-of-order PK, no PK, quoted mixed case.
for name, schema in [("rv_pk2", None), ("rv_pk3", None), ("rv_nopk", None),
                     ("RvMixed", None)]:
    try:
        md = MetaData()
        t = Table(name, md, autoload_with=engine, schema=schema)
        print(f"AUTOLOAD {name} cols={[c.name for c in t.columns]} "
              f"pk={[c.name for c in t.primary_key.columns]} "
              f"keys={list(t.columns.keys())}")
        print(f"AUTOLOAD-ATTR {name} "
              + " ".join(f"{c.name}:{type(c.type).__name__}" for c in t.columns))
    except Exception as e:
        print(f"AUTOLOAD-ERR {name} => {oneline(e)}")

# MetaData.reflect() everything.
try:
    md = MetaData()
    md.reflect(bind=engine)
    print("REFLECT tables=", sorted(md.tables.keys()))
    for k in sorted(md.tables):
        t = md.tables[k]
        print(f"REFLECT-TABLE {k} cols={[c.name for c in t.columns]} pk={[c.name for c in t.primary_key.columns]}")
except Exception as e:
    print("REFLECT-ERR", oneline(e))

# ORM declarative mapping over existing composite PK table + CRUD + executemany +
# server-side cursor.
try:
    class Base(DeclarativeBase):
        pass

    class RvOrm(Base):
        __tablename__ = "rv_orm"
        id: Mapped[int] = mapped_column(primary_key=True)
        seq: Mapped[int] = mapped_column(primary_key=True)
        name: Mapped[str | None]
        amount: Mapped[float | None] = mapped_column(Numeric(10, 2))

    with Session(engine) as s:
        s.execute(delete(RvOrm))
        s.add_all([RvOrm(id=1, seq=1, name="a", amount=1.25),
                   RvOrm(id=1, seq=2, name="b", amount=2.50),
                   RvOrm(id=2, seq=1, name="c", amount=None)])
        s.commit()
        rows = s.execute(select(RvOrm).order_by(RvOrm.id, RvOrm.seq)).scalars().all()
        print("ORM SELECT", [(r.id, r.seq, r.name, str(r.amount)) for r in rows])
        r = s.get(RvOrm, (1, 2))
        print("ORM GET", (r.id, r.seq, r.name, str(r.amount)) if r else None)
        r.name = "bb"
        s.commit()
        print("ORM UPDATE", s.execute(select(RvOrm.name).where(RvOrm.id == 1, RvOrm.seq == 2)).scalar())
        s.delete(r)
        s.commit()
        print("ORM DELETE remaining", s.query(RvOrm).count())
except Exception as e:
    print("ORM-ERR", oneline(e))

# Core executemany + select + update + delete.
try:
    t = Table("rv_orm", MetaData(), autoload_with=engine)
    with engine.begin() as c:
        c.execute(delete(t))
        c.execute(t.insert(), [
            {"id": 10, "seq": 1, "name": "x", "amount": 3.0},
            {"id": 10, "seq": 2, "name": "y", "amount": 4.0},
        ])
        c.execute(update(t).where(t.c.id == 10, t.c.seq == 1).values(name="xx"))
        print("CORE EXECUTEMANY+SELECT",
              c.execute(select(t).order_by(t.c.id, t.c.seq)).all())
        c.execute(delete(t).where(t.c.seq == 2))
        print("CORE DELETE remaining",
              len(c.execute(select(t)).all()))
except Exception as e:
    print("CORE-ERR", oneline(e))

# Server-side cursor (streaming).
try:
    with engine.connect().execution_options(stream_results=True) as c:
        res = c.execute(text("SELECT id, seq, name FROM rv_orm ORDER BY id, seq").execution_options(yield_per=1))
        got = [tuple(r) for r in res]
        print("STREAM CURSOR rows=", got)
except Exception as e:
    print("STREAM-ERR", oneline(e))

# create_all / drop_all against the server.
try:
    md = MetaData()
    Table("rv_sa", md,
          Column("id", Integer, primary_key=True),
          Column("name", String(30)),
          Column("amount", Numeric(8, 2)),
          Column("ok", Boolean))
    md.create_all(engine)
    chk = inspect(engine)
    print("CREATE_ALL cols=", [(c["name"], type(c["type"]).__name__, c["nullable"])
                               for c in chk.get_columns("rv_sa")])
    print("CREATE_ALL pk=", chk.get_pk_constraint("rv_sa"))
    md.drop_all(engine)
    print("DROP_ALL has_table=", inspect(engine).has_table("rv_sa"))
except Exception as e:
    print("CREATEALL-ERR", oneline(e))

engine.dispose()
print("SQLALCHEMY DONE")
