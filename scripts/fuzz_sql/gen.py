"""Seeded grammar-based generator for differential SQL fuzzing.

Every query carries both the esuyo SQL and a hand-written PostgreSQL
translation (identical for ordinary SQL, different for the time-series
extensions SAMPLE BY / ASOF JOIN / LATEST ON / FILL / WINDOW JOIN).
``gen_queries(seed)`` is deterministic: the same seed always yields the
same dataset and the same queries, and every failing case is reported
with its seed by the harness.

Schema (identical logical tables in both engines; esuyo-only storage
clauses such as CLUSTER BY are stripped for PostgreSQL):

    t(ts TIMESTAMP, id INT, i2 SMALLINT, i4 INT, i8 BIGINT, f4 REAL,
      f8 DOUBLE PRECISION, n NUMERIC(18,4), n2 NUMERIC, s TEXT,
      b BOOLEAN, dt DATE, tm TIME, tstz TIMESTAMPTZ, u UUID)
    u(kid INT, k INT, s TEXT, ts TIMESTAMP)
    q(ts TIMESTAMP, qid INT, sym TEXT, px DOUBLE PRECISION, qty BIGINT)

Storage constraints honoured by the dataset (documented engine
sentinels, probed separately as expression-level cases so the bulk
campaign stays signal-dense):
  * ts (first TIMESTAMP column in each table) is never NULL;
  * BOOLEAN columns never store NULL (engine bool has no NULL);
  * integer minima and the all-zero UUID are never stored (NULL
    sentinels on disk);
  * float NaN is not stored in the bulk dataset ('NaN' stored to a
    float column becomes NULL -- documented deviation, probed in the
    dedicated nan_sentinel category instead).
"""

from __future__ import annotations

import math
import random
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Any

# --------------------------------------------------------------------------
# Dataset
# --------------------------------------------------------------------------

COLUMNS = ["ts", "id", "i2", "i4", "i8", "f4", "f8", "n", "n2", "s", "b",
           "dt", "tm", "tstz", "u"]
SQL_TYPES = {
    "ts": "TIMESTAMP", "id": "INT", "i2": "SMALLINT", "i4": "INT",
    "i8": "BIGINT", "f4": "REAL", "f8": "DOUBLE PRECISION",
    "n": "NUMERIC(18,4)", "n2": "NUMERIC", "s": "TEXT", "b": "BOOL",
    "dt": "DATE", "tm": "TIME", "tstz": "TIMESTAMPTZ", "u": "UUID",
}

I2_VALS = [None, 0, 1, -1, 7, -7, 100, 32767, -32767]
I4_VALS = [None, 0, 1, -1, 42, -42, 100000, 2147483647, -2147483647]
I8_VALS = [None, 0, 5, -5, 1000, -1000, 1234567890123, 9223372036854775807]
F_VALS = [None, -0.0, 0.0, 1.5, -2.25, 10.0, 1e10, math.inf, -math.inf, 0.1]
N_VALS = [None, Decimal("0.0000"), Decimal("-0.0100"), Decimal("12345.6789"),
          Decimal("99999999999999.9999"), Decimal("-3.1400")]
S_VALS = [None, "", "abc", "a b c", "AAA", "a_c", "%_", "café ☃", "日本",
          "O'Brien", "a1b2", "xyz"]
DATE_VALS = [None, "1970-01-01", "2000-02-29", "2024-01-01", "2024-02-29"]
TIME_VALS = [None, "00:00:00", "01:02:03", "23:59:59.999999", "12:34:56"]
TS_VALS = ["2024-01-01 00:00:00", "2024-01-01 09:30:00",
           "2024-01-02 03:04:05", "2024-01-02 03:04:05.123456",
           "2024-01-03 15:45:00", "2024-01-03 15:45:00"]
TSTZ_VALS = [None, "2024-01-02 03:04:05+00", "2024-01-02 03:04:05+05:30",
             "2024-01-01 00:00:00-02"]
UUID_VALS = [None, "11111111-1111-1111-1111-111111111111",
             "22222222-2222-2222-2222-222222222222",
             "9e107d9d-372b-4c81-856c-d3b5e6b53ab7"]


def qstr(s: str | None) -> str:
    if s is None:
        return "NULL"
    return "'" + s.replace("'", "''") + "'"


@dataclass
class Dataset:
    seed: int
    rows: list[dict] = field(default_factory=list)      # t rows
    urows: list[tuple] = field(default_factory=list)    # u rows
    qrows: list[tuple] = field(default_factory=list)    # q rows
    nrows: int = 14

    def clone(self) -> "Dataset":
        return Dataset(self.seed, [dict(r) for r in self.rows],
                       list(self.urows), list(self.qrows), self.nrows)


def _special_row(**kw: Any) -> dict:
    base = dict(ts="2024-01-01 00:00:00", i2=None, i4=None, i8=None,
                f4=None, f8=None, n=None, n2=None, s=None, b=True,
                dt=None, tm=None, tstz=None, u=None)
    base.update(kw)
    return base


def gen_dataset(seed: int, nrows: int = 14) -> Dataset:
    rng = random.Random(seed * 0x9E3779B97F4A7C15 + 0x51ABCDEF12345678)
    specials = [
        _special_row(),
        _special_row(ts="2024-01-01 00:00:00", i2=0, i4=0, i8=0, f4=-0.0,
                     f8=-0.0, n=Decimal("0.0000"), n2=Decimal("0"), s="",
                     b=False, dt="2000-02-29", tm="00:00:00",
                     tstz="2024-01-02 03:04:05+00", u=UUID_VALS[1]),
        _special_row(ts="2024-01-02 03:04:05", i2=1, i4=1, i8=5, f4=1.5,
                     f8=math.inf, n=Decimal("-0.0100"), n2=Decimal("-1.5"),
                     s="abc", b=True, dt="2024-01-01", tm="01:02:03",
                     tstz="2024-01-02 03:04:05+05:30", u=UUID_VALS[2]),
        _special_row(ts="2024-01-02 03:04:05", i2=-1, i4=-1, i8=-5, f4=-2.25,
                     f8=-math.inf, n=Decimal("12345.6789"), n2=Decimal("999.9999"),
                     s="café ☃", b=False, dt="1970-01-01", tm="23:59:59.999999",
                     tstz=None, u=UUID_VALS[3]),
        _special_row(ts="2024-01-03 15:45:00", i2=32767, i4=2147483647,
                     i8=9223372036854775807, f4=10.0, f8=0.1,
                     n=Decimal("99999999999999.9999"), n2=Decimal("0.000001"),
                     s="日本", b=True, dt="2024-02-29", tm="12:34:56",
                     tstz="2024-01-01 00:00:00-02", u=None),
        _special_row(ts="2024-01-03 15:45:00", i2=100, i4=100000, i8=1000,
                     f4=0.1, f8=1e10, n=Decimal("-3.1400"), n2=None, s="%_",
                     b=False, dt=None, tm=None, tstz=None, u=UUID_VALS[1]),
    ]
    rows: list[dict] = []
    for k, sp in enumerate(specials[:max(1, min(nrows, len(specials)))]):
        r = dict(sp)
        r["id"] = k + 1
        rows.append(r)
    while len(rows) < nrows:
        rows.append(dict(
            id=len(rows) + 1,
            ts=rng.choice(TS_VALS), i2=rng.choice(I2_VALS),
            i4=rng.choice(I4_VALS), i8=rng.choice(I8_VALS),
            f4=rng.choice(F_VALS), f8=rng.choice(F_VALS),
            n=rng.choice(N_VALS), n2=rng.choice(N_VALS),
            s=rng.choice(S_VALS), b=rng.choice([True, False]),
            dt=rng.choice(DATE_VALS), tm=rng.choice(TIME_VALS),
            tstz=rng.choice(TSTZ_VALS), u=rng.choice(UUID_VALS),
        ))
    urows = [(1, 1, "abc", "2024-01-01 09:30:00"),
             (2, None, "x", "2024-01-02 03:04:05"),
             (3, 2, None, "2024-01-03 15:45:00"),
             (4, 1, "abc", "2024-01-02 03:04:05"),
             (5, 9, "", "2024-01-01 00:00:00")]
    qrows = [("2024-01-01 08:00:00", 1, "abc", 99.0, 10),
             ("2024-01-01 09:30:00", 2, "abc", 100.5, 11),
             ("2024-01-01 09:30:00", 3, "abc", 100.6, 12),
             ("2024-01-02 03:00:00", 4, "abc", 101.0, 13),
             ("2024-01-01 09:00:00", 5, "xyz", 7.0, 1),
             ("2024-01-03 16:00:00", 6, "abc", 102.0, 14)]
    return Dataset(seed, rows, urows, qrows, nrows)


def lit(v: Any, col: str) -> str:
    if v is None:
        return "NULL"
    if col in ("i2", "i4", "i8", "id"):
        return f"'{v}'::{SQL_TYPES[col]}" if col != "id" else str(v)
    if col in ("f4", "f8"):
        if isinstance(v, float) and math.isinf(v):
            return "'%s'::double precision" % ("Infinity" if v > 0 else "-Infinity")
        return repr(v) + ("::real" if col == "f4" else "")
    if col in ("n", "n2"):
        return f"'{v}'::{SQL_TYPES[col]}"
    if col == "s":
        return qstr(v)
    if col == "b":
        return "TRUE" if v else "FALSE"
    if col in ("dt", "tm", "tstz", "ts", "u"):
        return f"{qstr(v)}::{SQL_TYPES[col]}"
    raise ValueError(col)


def row_sql(r: dict) -> str:
    return "(" + ", ".join(lit(r[c], c) for c in COLUMNS) + ")"


def t_ddl(clustered: bool = False, pg: bool = False) -> str:
    cols = ", ".join(f"{c} {SQL_TYPES[c]}" for c in COLUMNS)
    ddl = f"CREATE TABLE t ({cols})"
    if clustered and not pg:
        ddl += " CLUSTER BY (s)"
    return ddl


def create_sql(clustered: bool = False, pg: bool = False) -> list[str]:
    out = ["DROP TABLE IF EXISTS t", t_ddl(clustered, pg),
           "DROP TABLE IF EXISTS u",
           "CREATE TABLE u (kid INT, k INT, s TEXT, ts TIMESTAMP)",
           "DROP TABLE IF EXISTS q",
           "CREATE TABLE q (ts TIMESTAMP, qid INT, sym TEXT, "
           "px DOUBLE PRECISION, qty BIGINT)",
           "DROP TABLE IF EXISTS dml",
           "CREATE TABLE dml (id INT, v INT, s TEXT)"]
    return out


def insert_sql(ds: Dataset) -> list[tuple[str, str]]:
    """(table, INSERT statement) pairs, identical for both engines."""
    out: list[tuple[str, str]] = []
    vals = [row_sql(r) for r in ds.rows]
    for j in range(0, len(vals), 8):
        out.append(("t", "INSERT INTO t VALUES " + ", ".join(vals[j:j + 8])))
    uvals = ", ".join(
        f"({a},{b if b is not None else 'NULL'},{qstr(c)},'{d}')"
        for a, b, c, d in ds.urows)
    out.append(("u", f"INSERT INTO u VALUES {uvals}"))
    qvals = ", ".join(
        f"('{ts}',{qid},{qstr(sym)},{px!r},{qty})"
        for ts, qid, sym, px, qty in ds.qrows)
    out.append(("q", f"INSERT INTO q VALUES {qvals}"))
    out.append(("dml", "INSERT INTO dml VALUES (1,10,'a'),(2,20,'b'),(3,30,'c')"))
    return out


# --------------------------------------------------------------------------
# Query generation
# --------------------------------------------------------------------------

@dataclass(frozen=True)
class Query:
    category: str
    name: str
    es_sql: str
    pg_sql: str
    ordered: bool = False     # True only when ORDER BY is total
    known: str | None = None  # documented-deviation tag, if any
    reset_dml: bool = False   # mutating probes (dml table)

    @property
    def sql(self) -> str:  # back-compat alias (esuyo side)
        return self.es_sql


INT_COLS = ["i2", "i4", "i8"]
STR_LITS = ["'abc'", "'AAA'", "'a_c'", "'%_'", "'café ☃'", "'日本'", "''",
            "'a1b2'", "'xyz'", "'A'"]
INT_LITS = ["0", "1", "-1", "2", "7", "-7", "100", "32767"]
FLOAT_LITS = ["0.0", "-0.0", "1.5", "-2.25", "10.0", "0.1", "1e10", "3.14159"]
NUM_LITS = ["0", "1.5", "-2.25", "0.0001", "12345.6789", "-0.01"]
DATE_LITS = ["'2024-01-01'", "'2000-02-29'", "'1970-01-01'"]
TS_LITS = ["'2024-01-02 03:04:05'", "'2024-01-01 00:00:00'",
           "'2024-01-03 15:45:00.123456'"]


def _rng(seed: int, category: str) -> random.Random:
    return random.Random((seed + 1) * 1000003 + hash(category) % 100000
                          if False else (seed + 1) * 1000003
                          + sum((i + 1) * ord(c) for i, c in enumerate(category)))


def int_expr(r: random.Random, depth: int = 0) -> str:
    c = r.randint(0, 9 if depth < 2 else 4)
    if c == 0:
        return r.choice(INT_COLS)
    if c == 1:
        return r.choice(INT_LITS)
    if c == 2:
        return f"abs({int_expr(r, depth + 1)})"
    if c == 3:
        return f"coalesce({r.choice(INT_COLS)}, {r.choice(INT_LITS)})"
    if c == 4:
        return f"nullif({r.choice(INT_COLS)}, {r.choice(INT_LITS)})"
    if c == 5:
        return f"({int_expr(r, depth+1)} {r.choice(['+','-','*'])} {r.choice(INT_LITS)})"
    if c == 6:
        return f"sign(coalesce({r.choice(INT_COLS)},0))"
    if c == 7:
        return f"greatest({r.choice(INT_COLS)}, {r.choice(INT_LITS)})"
    if c == 8:
        return f"least({r.choice(INT_COLS)}, {r.choice(INT_LITS)})"
    return f"CASE WHEN {r.choice(INT_COLS)} IS NULL THEN {r.choice(INT_LITS)} ELSE {r.choice(INT_COLS)} END"


def float_expr(r: random.Random, depth: int = 0) -> str:
    c = r.randint(0, 7 if depth < 2 else 3)
    base = r.choice(["f4", "f8"])
    if c == 0:
        return base
    if c == 1:
        return r.choice(FLOAT_LITS)
    if c == 2:
        return f"abs({base})"
    if c == 3:
        return f"coalesce({base}, {r.choice(FLOAT_LITS)})"
    if c == 4:
        return f"({float_expr(r, depth+1)} {r.choice(['+','-','*','/'])} {r.choice(FLOAT_LITS)})"
    if c == 5:
        return f"sqrt(abs({base}))"
    if c == 6:
        return f"power(abs({base}), 2)"
    return f"round({base}::numeric, 2)::double precision"


def num_expr(r: random.Random, depth: int = 0) -> str:
    c = r.randint(0, 6 if depth < 2 else 3)
    base = r.choice(["n", "n2"])
    if c == 0:
        return base
    if c == 1:
        return r.choice(NUM_LITS)
    if c == 2:
        return f"abs({base})"
    if c == 3:
        return f"coalesce({base}, {r.choice(NUM_LITS)})"
    if c == 4:
        return f"({num_expr(r, depth+1)} {r.choice(['+','-','*'])} {r.choice(NUM_LITS)})"
    if c == 5:
        return f"round({base}, {r.randint(0, 4)})"
    return f"trunc({base})"


def text_expr(r: random.Random, depth: int = 0) -> str:
    c = r.randint(0, 8 if depth < 2 else 4)
    if c == 0:
        return "s"
    if c == 1:
        return r.choice(STR_LITS)
    if c == 2:
        return f"lower(s)"
    if c == 3:
        return f"upper(s)"
    if c == 4:
        return f"coalesce(s, {r.choice(STR_LITS)})"
    if c == 5:
        return f"(s || {r.choice(STR_LITS)})"
    if c == 6:
        return f"substring(s from 1 for {r.randint(0, 3)})"
    if c == 7:
        return f"length(s)::text"
    return f"CASE WHEN s IS NULL THEN 'was-null' ELSE s END"


def bool_expr(r: random.Random, depth: int = 0) -> str:
    c = r.randint(0, 11 if depth < 2 else 6)
    if c == 0:
        return r.choice(INT_COLS) + f" {r.choice(['<','<=','=','<>','>=','>'])} " + int_expr(r, depth + 1)
    if c == 1:
        return f"{r.choice(['i2','i4','i8','f4','f8','n','s','dt','tm','u'])} IS {'NOT ' if r.random()<.5 else ''}NULL"
    if c == 2:
        return "b"
    if c == 3:
        return f"s LIKE {r.choice([chr(39)+'%a%'+chr(39), chr(39)+'a_c'+chr(39), chr(39)+'%'+chr(39), chr(39)+'\\\\%%'+chr(39)])}"
    if c == 4:
        return f"({bool_expr(r, depth+1)} {r.choice(['AND','OR'])} {bool_expr(r, depth+1)})"
    if c == 5:
        return f"NOT ({bool_expr(r, depth+1)})"
    if c == 6:
        return f"{r.choice(INT_COLS)} BETWEEN {r.choice(INT_LITS)} AND {r.choice(['100','2147483647','32767'])}"
    if c == 7:
        return f"{r.choice(INT_COLS)} IN ({', '.join(r.sample(INT_LITS, 2))}, NULL)"
    if c == 8:
        return f"{r.choice(INT_COLS)} IS DISTINCT FROM {int_expr(r, depth+1)}"
    if c == 9:
        return f"f8 {r.choice(['<','=','>'])} {r.choice(FLOAT_LITS)}"
    if c == 10:
        return f"dt {r.choice(['<','=','>='])} {r.choice(DATE_LITS)}::date"
    return f"(s ~ {r.choice([chr(39)+'^a'+chr(39), chr(39)+'[0-9]'+chr(39), chr(39)+'é'+chr(39)])})"


def ts_expr(r: random.Random) -> str:
    c = r.randint(0, 5)
    if c == 0:
        return "ts"
    if c == 1:
        return f"date_trunc('{r.choice(['day','hour','month','year','minute','second'])}', ts)"
    if c == 2:
        return f"(ts + interval '{r.choice(['1 day','2 hours','30 minutes','1 month'])}')"
    if c == 3:
        return "dt::timestamp"
    if c == 4:
        return f"coalesce(tstz::timestamp, ts)"
    return "ts"


def _q(cat: str, name: str, sql: str, ordered: bool = False,
       known: str | None = None, pg: str | None = None,
       reset_dml: bool = False) -> Query:
    return Query(cat, name, sql, pg if pg is not None else sql,
                 ordered, known, reset_dml)


def gen_categories(seed: int) -> list[Query]:
    out: list[Query] = []
    R = lambda cat: _rng(seed, cat)  # noqa: E731

    # -- arithmetic / scalar expressions over columns --------------------
    r = R("arith")
    for k in range(4):
        e = r.choice([int_expr, float_expr, num_expr])(r)
        out.append(_q("expr", f"arith{k}",
                      f"SELECT id, {e} FROM t ORDER BY id", ordered=True))
    for k in range(2):
        out.append(_q("expr", f"arithlit{k}",
                      f"SELECT {int_expr(r)} IS NOT NULL" if r.random() < .5 else
                      f"SELECT id, {float_expr(r)} + {num_expr(r)} FROM t ORDER BY id", ordered=True))

    # -- casts ------------------------------------------------------------
    r = R("cast")
    cast_targets = ["smallint", "int", "bigint", "real", "double precision",
                    "numeric(10,2)", "numeric(18,4)", "text", "date",
                    "timestamp", "timestamptz", "boolean", "uuid", "time"]
    sources = ["i2", "i4", "i8", "f8", "n", "s", "dt", "ts", "b", "u", "tm",
               "'123.456'", "'2024-01-02'", "'true'", "'01:02:03'::text"]
    for k in range(3):
        src, tgt = r.choice(sources), r.choice(cast_targets)
        out.append(_q("cast", f"cast{k}",
                      f"SELECT id, CAST({src} AS {tgt}) FROM t ORDER BY id", ordered=True))

    # -- math/string scalar functions ------------------------------------
    r = R("func")
    math_fns = ["floor({})", "ceil({})", "sign({})", "abs({})",
                "round({}::numeric, 1)", "trunc({}::numeric)"]
    for k in range(2):
        src = r.choice(["f8", "n", "i4"])
        fn = r.choice(math_fns).format(src)
        out.append(_q("func", f"math{k}", f"SELECT id, {fn} FROM t ORDER BY id", ordered=True))
    out.append(_q("func", "powlog",
                  f"SELECT id, power(abs(f8), 2), ln(abs(f8) + 1.0), "
                  f"log10(abs(f8) + 1.0), exp(1.0) FROM t ORDER BY id", ordered=True))
    str_fns = ["length(s)", "lower(s)", "upper(s)", "trim(s)", "ltrim(s)",
               "rtrim(s)", "left(s, 2)", "right(s, 1)", "replace(s, 'a', 'AA')",
               "strpos(s, 'a')", "reverse(s)", "repeat(s, 2)", "ascii(coalesce(s,'x'))",
               "initcap(s)", "lpad(s, 6, '*')", "rpad(s, 6)", "split_part(coalesce(s,''), ' ', 1)",
               "concat(s, '-', 'x')", "concat_ws(',', s, 'y')", "format('%s-%s', s, id)"]
    for k in range(2):
        out.append(_q("func", f"str{k}",
                      f"SELECT id, {r.choice(str_fns)} FROM t ORDER BY id", ordered=True))

    # -- WHERE three-valued logic ----------------------------------------
    r = R("where")
    for k in range(4):
        out.append(_q("where", f"where{k}",
                      f"SELECT id FROM t WHERE {bool_expr(r)} ORDER BY id", ordered=True))
    out.append(_q("where", "wherecount",
                  f"SELECT count(*) FROM t WHERE {bool_expr(r)}"))

    # -- CASE / COALESCE / NULLIF / GREATEST ------------------------------
    r = R("case")
    for k in range(3):
        out.append(_q("case", f"case{k}",
                      f"SELECT id, CASE WHEN {bool_expr(r)} THEN {int_expr(r)} "
                      f"WHEN {bool_expr(r)} THEN {int_expr(r)} ELSE {int_expr(r)} END, "
                      f"coalesce({r.choice(INT_COLS)}, {r.choice(INT_LITS)}), "
                      f"nullif({r.choice(INT_COLS)}, {r.choice(INT_LITS)}), "
                      f"greatest({int_expr(r)}, {int_expr(r)}), "
                      f"least({r.choice(INT_COLS)}, {r.choice(['f8','n','i4'])}) "
                      f"FROM t ORDER BY id", ordered=True))

    # -- LIKE / ILIKE / regex ---------------------------------------------
    r = R("like")
    pats = ["'%a%'", "'a_c'", "'A%'", "'%'", "'\\\\%%'", "'%é%'", "'_b_'"]
    for k in range(3):
        op = r.choice(["LIKE", "ILIKE", "NOT LIKE", "NOT ILIKE"])
        out.append(_q("like", f"like{k}",
                      f"SELECT id FROM t WHERE s {op} {r.choice(pats)} ORDER BY id", ordered=True))
    for k in range(2):
        op = r.choice(["~", "~*", "!~", "!~*"])
        out.append(_q("like", f"regex{k}",
                      f"SELECT id, s {op} {r.choice([chr(39)+'^a'+chr(39), chr(39)+'[0-9]$'+chr(39), chr(39)+'b|z'+chr(39)])} FROM t ORDER BY id", ordered=True))
    out.append(_q("like", "similar",
                  "SELECT id, s SIMILAR TO 'a[0-9]|abc' FROM t ORDER BY id", ordered=True))

    # -- date/time functions ----------------------------------------------
    r = R("date")
    fields = ["year", "month", "day", "hour", "minute", "second", "dow",
              "doy", "epoch", "quarter", "week"]
    for k in range(4):
        f = r.choice(fields)
        src = r.choice(["ts", "tstz", "dt::timestamp"])
        out.append(_q("date", f"extract{k}",
                      f"SELECT id, extract({f} from {src}) FROM t ORDER BY id", ordered=True))
    out.append(_q("date", "truncage",
                  "SELECT id, date_trunc('month', ts), date_trunc('day', tstz), "
                  "age(ts, timestamp '2023-06-15'), "
                  "date_bin('15 minutes', ts, timestamp '2024-01-01') FROM t ORDER BY id",
                  ordered=True))
    out.append(_q("date", "tochar",
                  "SELECT id, to_char(ts, 'YYYY-MM-DD HH24:MI:SS'), "
                  "to_char(dt, 'DD/MM/YYYY'), to_char(f8, 'FM9990.00'), "
                  "to_char(n, 'FM999999.99') FROM t ORDER BY id", ordered=True))
    out.append(_q("date", "datearith",
                  "SELECT id, dt + 3, dt - dt, ts - ts, make_date(2024, 2, 29), "
                  "make_timestamp(2024, 1, 2, 3, 4, 5.5), tm + interval '1 hour' "
                  "FROM t ORDER BY id", ordered=True))

    # -- aggregates / GROUP BY --------------------------------------------
    r = R("agg")
    aggs = ["count(*)", "count(i4)", "count(DISTINCT s)", "sum(i4)", "sum(i8)",
            "sum(n)", "sum(f8)", "avg(f8)", "avg(i4)", "avg(n)", "min(ts)",
            "max(s)", "stddev(f8)", "stddev_pop(i4)", "var_samp(n)",
            "median(i4)", "sum(i4) FILTER (WHERE b)", "count(*) FILTER (WHERE i4 > 0)",
            "string_agg(s, ',' ORDER BY id)", "array_agg(i4 ORDER BY id)",
            "sum(DISTINCT i4)", "count(DISTINCT i4)"]
    for k in range(3):
        key = r.choice(["b", "s", "dt", "date_trunc('day', ts)"])
        chosen = ", ".join(r.sample(aggs, 3))
        pg_chosen = chosen.replace("median(i4)",
                                   "percentile_cont(0.5) WITHIN GROUP (ORDER BY i4)")
        from_s = f"SELECT {key}, {chosen} FROM t GROUP BY {key}"
        from_p = f"SELECT {key}, {pg_chosen} FROM t GROUP BY {key}"
        out.append(_q("agg", f"agg{k}", from_s + " ORDER BY 1 NULLS LAST",
                      ordered=True, pg=from_p + " ORDER BY 1 NULLS LAST"))
    out.append(_q("agg", "having",
                  "SELECT s, count(*) AS c, sum(i4) FROM t GROUP BY s "
                  "HAVING count(*) >= 1 AND sum(i4) IS DISTINCT FROM 0 ORDER BY c DESC, s NULLS LAST",
                  ordered=True))
    out.append(_q("agg", "groupsets",
                  "SELECT b, count(*) FROM t GROUP BY GROUPING SETS ((b), ()) ORDER BY b NULLS LAST",
                  ordered=True))
    out.append(_q("agg", "pct",
                  "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY f8), "
                  "percentile_disc(0.9) WITHIN GROUP (ORDER BY i4) FROM t"))

    # -- window functions ---------------------------------------------------
    r = R("window")
    frames = ["ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
              "ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
              "ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING",
              "RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
              "GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW",
              "ROWS BETWEEN 2 PRECEDING AND 2 PRECEDING"]
    for k in range(2):
        fr = r.choice(frames)
        win_agg = r.choice(["sum(i4)", "avg(f8)", "count(*)", "min(ts)", "max(n)"])
        out.append(_q("window", f"win{k}",
                      f"SELECT id, {win_agg} OVER (PARTITION BY b ORDER BY ts, id {fr}) "
                      f"FROM t ORDER BY id", ordered=True))
    out.append(_q("window", "winrank",
                  "SELECT id, row_number() OVER (ORDER BY ts, id), "
                  "rank() OVER (ORDER BY i4 NULLS LAST, id), "
                  "dense_rank() OVER (ORDER BY b, id), "
                  "lag(s) OVER (ORDER BY id), lead(i4, 2, -99) OVER (ORDER BY id), "
                  "first_value(s) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), "
                  "nth_value(i4, 2) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) "
                  "FROM t ORDER BY id", ordered=True))
    out.append(_q("window", "winexc",
                  "SELECT id, sum(i4) OVER (ORDER BY ts, id GROUPS BETWEEN 1 PRECEDING AND CURRENT ROW EXCLUDE TIES) "
                  "FROM t ORDER BY id", ordered=True))
    out.append(_q("window", "winfilt",
                  "SELECT id, count(*) FILTER (WHERE i4 > 0) OVER (PARTITION BY b) FROM t ORDER BY id",
                  ordered=True))

    # -- joins --------------------------------------------------------------
    r = R("join")
    join_templates = [
        ("join_inner", "SELECT t.id, u.kid FROM t JOIN u ON t.i4 = u.k ORDER BY t.id, u.kid"),
        ("join_left", "SELECT t.id, u.kid, u.s FROM t LEFT JOIN u ON t.s = u.s ORDER BY t.id, u.kid NULLS LAST"),
        ("join_cross", "SELECT t.id, u.kid FROM t CROSS JOIN u WHERE t.id <= 2 AND u.kid <= 2 ORDER BY t.id, u.kid"),
        ("join_using", "SELECT id, s FROM t JOIN u USING (s) ORDER BY id"),
        ("join_natural", "SELECT t.id, u.kid FROM t NATURAL JOIN u ORDER BY t.id, u.kid"),
        ("join_self", "SELECT a.id, b.id AS other FROM t a JOIN t b ON a.s = b.s AND a.id < b.id ORDER BY a.id, b.id"),
        ("join_right", "SELECT u.kid, t.id FROM u RIGHT JOIN t ON t.i4 = u.k ORDER BY t.id NULLS LAST, u.kid NULLS LAST"),
        ("join_full", "SELECT t.id, u.kid FROM t FULL JOIN u ON t.i4 = u.k ORDER BY t.id NULLS LAST, u.kid NULLS LAST"),
        ("join_comma", "SELECT t.id, u.kid FROM t, u WHERE t.s = u.s ORDER BY t.id, u.kid"),
    ]
    for nm, sql in r.sample(join_templates, 3):
        out.append(_q("join", nm, sql, ordered=True))

    # -- subqueries ---------------------------------------------------------
    r = R("subq")
    subs = [
        ("scalar", "SELECT id, (SELECT max(k) FROM u) FROM t ORDER BY id"),
        ("in_sub", "SELECT id FROM t WHERE i4 IN (SELECT k FROM u) ORDER BY id"),
        ("notin_sub", "SELECT id FROM t WHERE i4 NOT IN (SELECT k FROM u WHERE k IS NOT NULL) ORDER BY id"),
        ("exists", "SELECT id FROM t WHERE EXISTS (SELECT 1 FROM u WHERE u.s = t.s) ORDER BY id"),
        ("notexists", "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.i4) ORDER BY id"),
        ("anyall", "SELECT id, i4 > ALL (ARRAY[1,2,3]), i4 = ANY (ARRAY[1,2]) FROM t ORDER BY id"),
        ("in_list", "SELECT id FROM t WHERE s IN ('abc','', NULL, 'xyz') ORDER BY id"),
        ("scalar_corr_eq", "SELECT t.id, (SELECT max(u.kid) FROM u WHERE u.s = t.s) FROM t ORDER BY t.id"),
        ("derived", "SELECT x.id, x.d FROM (SELECT id, f8 AS d, i4 FROM t WHERE i4 IS NOT NULL) x WHERE x.i4 > 0 ORDER BY x.id"),
    ]
    for nm, sql in r.sample(subs, 3):
        out.append(_q("subquery", nm, sql, ordered=True))
    out.append(_q("subquery", "corr_ineq",
                  "SELECT id, (SELECT count(*) FROM u WHERE u.ts < t.ts) FROM t ORDER BY id",
                  ordered=True, known="correlated-subquery"))
    out.append(_q("subquery", "lateral",
                  "SELECT t.id, z.y FROM t, LATERAL (SELECT t.i4 * 2 AS y) z ORDER BY t.id",
                  ordered=True, known="lateral"))

    # -- CTEs / set operations / VALUES -------------------------------------
    r = R("cte")
    out.append(_q("cte", "cte1",
                  "WITH x AS (SELECT s, count(*) AS c FROM t GROUP BY s) "
                  "SELECT s, c FROM x WHERE c >= 1 ORDER BY s NULLS LAST", ordered=True))
    out.append(_q("cte", "cte_multi",
                  "WITH a AS (SELECT i4 FROM t WHERE i4 IS NOT NULL), "
                  "b AS (SELECT k FROM u WHERE k IS NOT NULL) "
                  "SELECT count(*) FROM a, b", ordered=False))
    out.append(_q("cte", "recursive",
                  "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<4) "
                  "SELECT * FROM c ORDER BY 1", ordered=True, known="with-recursive"))
    setops = [
        ("union", "SELECT s FROM t UNION SELECT s FROM u"),
        ("unionall", "SELECT i4 FROM t UNION ALL SELECT k FROM u"),
        ("intersect", "SELECT s FROM t INTERSECT SELECT s FROM u"),
        ("except", "SELECT s FROM t EXCEPT SELECT s FROM u"),
    ]
    for nm, sql in r.sample(setops, 2):
        out.append(_q("setop", nm, sql, ordered=False))
    out.append(_q("values", "values1",
                  "SELECT * FROM (VALUES (1,'a'),(2,'b'),(NULL,'c')) v(n,s) "
                  "WHERE n IS DISTINCT FROM 2 ORDER BY n NULLS LAST", ordered=True))

    # -- ORDER BY / LIMIT / DISTINCT -----------------------------------------
    r = R("order")
    ords = [
        ("nullsfirst", "SELECT id, i4 FROM t ORDER BY i4 ASC NULLS FIRST, id LIMIT 5"),
        ("nullslast", "SELECT id, i4 FROM t ORDER BY i4 DESC NULLS LAST, id LIMIT 5 OFFSET 2"),
        ("multikey", "SELECT id FROM t ORDER BY b, ts DESC, id LIMIT 4"),
        ("distinct", "SELECT DISTINCT s FROM t ORDER BY s NULLS LAST"),
        ("distinct_on", "SELECT DISTINCT ON (s) s, id, ts FROM t ORDER BY s NULLS LAST, ts DESC, id DESC"),
        ("fetch", "SELECT id FROM t ORDER BY id FETCH FIRST 3 ROWS ONLY"),
    ]
    for nm, sql in r.sample(ords, 3):
        out.append(_q("order", nm, sql, ordered=True))

    # -- generate_series / unnest --------------------------------------------
    r = R("series")
    out.append(_q("series", "series_int", "SELECT * FROM generate_series(1, 5) ORDER BY 1", ordered=True))
    out.append(_q("series", "series_ts",
                  "SELECT * FROM generate_series(timestamp '2024-01-01', "
                  "timestamp '2024-01-03', interval '12 hours') ORDER BY 1", ordered=True))
    out.append(_q("series", "series_expr",
                  "SELECT id, g FROM t, generate_series(1, 2) g WHERE id <= 3 ORDER BY id, g",
                  ordered=True))
    out.append(_q("series", "unnest1",
                  "SELECT * FROM unnest(ARRAY['a','b',NULL]) ORDER BY 1 NULLS LAST", ordered=True))

    # -- JSON / arrays (expressions only; no storage columns) ----------------
    r = R("json")
    out.append(_q("json", "json1",
                  "SELECT '{" + '"a": 1, "b": [1, 2], "c": {"d": true}' + "'::jsonb -> 'b', "
                  "'{\"a\": 1}'::jsonb ->> 'a', "
                  "jsonb_build_object('x', 1, 'y', s), "
                  "'{\"a\":1}'::json -> 'a' FROM t WHERE id = 1", ordered=True))
    out.append(_q("json", "json2",
                  "SELECT '{\"a\": [1,2,3]}'::jsonb @> '{\"a\": [1]}'::jsonb, "
                  "'{\"a\":1}'::jsonb ? 'a', "
                  "jsonb_extract_path_text('{\"a\":{\"b\":2}}'::jsonb, 'a', 'b')"))
    out.append(_q("json", "arr1",
                  "SELECT id, ARRAY[1,2,3], ARRAY['a',s], cardinality(ARRAY[1,2,3]), "
                  "array_upper(ARRAY[1,2],1), ARRAY[1,2] || ARRAY[3], "
                  "string_to_array('a,b,c', ',') FROM t ORDER BY id", ordered=True))

    # -- intervals -------------------------------------------------------------
    r = R("interval")
    out.append(_q("interval", "interval1",
                  "SELECT id, ts - timestamp '2024-01-01', "
                  "extract(epoch from (ts - timestamp '2024-01-01')) FROM t ORDER BY id",
                  ordered=True))
    out.append(_q("interval", "interval2",
                  "SELECT interval '40 days', justify_days(interval '40 days'), "
                  "justify_hours(interval '30 hours'), interval '1 day' * 2, "
                  "interval '2 days' / 2"))
    out.append(_q("interval", "interval3",
                  "SELECT id, interval '1 month' + interval '1 day', "
                  "make_interval(days => 3, hours => 2) FROM t WHERE id <= 2 ORDER BY id",
                  ordered=True))

    # -- time-series extensions with PG translations ---------------------------
    r = R("ext")
    unit = r.choice([("1h", "'1 hour'"), ("1d", "'1 day'"), ("30m", "'30 minutes'")])
    es = (f"SELECT ts, s, avg(f8), count(*), sum(i4) FROM t "
          f"SAMPLE BY {unit[0]} ORDER BY ts, s NULLS LAST")
    pg = (f"SELECT date_bin(interval {unit[1]}, ts, timestamp '1970-01-01') AS ts, "
          f"s, avg(f8), count(*), sum(i4) FROM t "
          f"GROUP BY 1, 2 ORDER BY 1, 2 NULLS LAST")
    out.append(_q("extension", "sampleby", es, ordered=True, pg=pg))
    es = (f"SELECT ts, s, avg(f8), count(*) FROM t SAMPLE BY {unit[0]} FILL(NULL) "
          f"ORDER BY ts, s NULLS LAST")
    pg = f"""WITH agg AS (SELECT date_bin(interval {unit[1]}, ts, timestamp '1970-01-01') AS b,
               s, avg(f8) AS a, count(*) AS c FROM t GROUP BY 1,2),
             span AS (SELECT min(b) AS lo, max(b) AS hi FROM agg),
             series AS (SELECT generate_series(lo, hi, interval {unit[1]}) AS b FROM span),
             keys AS (SELECT DISTINCT s FROM t)
        SELECT series.b AS ts, keys.s, agg.a, coalesce(agg.c, 0)
        FROM keys CROSS JOIN series LEFT JOIN agg ON agg.b = series.b AND agg.s IS NOT DISTINCT FROM keys.s
        WHERE EXISTS (SELECT 1 FROM agg a2 WHERE a2.s IS NOT DISTINCT FROM keys.s
                      AND agg.b IS NOT NULL OR a2.b BETWEEN
                        (SELECT min(b) FROM agg a3 WHERE a3.s IS NOT DISTINCT FROM keys.s)
                        AND (SELECT max(b) FROM agg a4 WHERE a4.s IS NOT DISTINCT FROM keys.s))
        ORDER BY 1, 2 NULLS LAST"""
    # The span-per-key filter above is complex; keep the WHERE simple and
    # exact by post-filtering in harness? No: replace with a per-key series.
    pg = f"""WITH agg AS (SELECT date_bin(interval {unit[1]}, ts, timestamp '1970-01-01') AS b,
               s, avg(f8) AS a, count(*) AS c FROM t GROUP BY 1,2),
             bounds AS (SELECT s, min(b) AS lo, max(b) AS hi FROM agg GROUP BY s)
        SELECT g AS ts, bounds.s, agg.a, coalesce(agg.c, 0)
        FROM bounds CROSS JOIN LATERAL generate_series(bounds.lo, bounds.hi, interval {unit[1]}) g
        LEFT JOIN agg ON agg.b = g AND agg.s IS NOT DISTINCT FROM bounds.s
        ORDER BY 1, 2 NULLS LAST"""
    out.append(_q("extension", "fillnull", es, ordered=True, pg=pg))
    out.append(_q("extension", "latest",
                  "SELECT s, ts, id, f8 FROM t LATEST ON ts PARTITION BY s ORDER BY s NULLS LAST",
                  ordered=True,
                  pg="SELECT DISTINCT ON (s) s, ts, id, f8 FROM t "
                     "ORDER BY s NULLS LAST, ts DESC, id DESC"))
    out.append(_q("extension", "asof",
                  "SELECT t.id, t.ts, qq.px FROM t ASOF JOIN q qq ON (t.s = qq.sym) "
                  "ORDER BY t.id",
                  ordered=True,
                  pg="SELECT t.id, t.ts, qq.px FROM t LEFT JOIN LATERAL "
                     "(SELECT px FROM q WHERE q.sym = t.s AND q.ts <= t.ts "
                     "ORDER BY q.ts DESC, q.qid DESC LIMIT 1) qq ON true ORDER BY t.id"))
    out.append(_q("extension", "asof_tol",
                  "SELECT t.id, qq.px FROM t ASOF JOIN q qq ON (t.s = qq.sym) "
                  "TOLERANCE 2d ORDER BY t.id",
                  ordered=True,
                  pg="SELECT t.id, qq.px FROM t LEFT JOIN LATERAL "
                     "(SELECT px FROM q WHERE q.sym = t.s AND q.ts <= t.ts "
                     "AND q.ts >= t.ts - interval '2 days' "
                     "ORDER BY q.ts DESC, q.qid DESC LIMIT 1) qq ON true ORDER BY t.id"))
    out.append(_q("extension", "mavg",
                  "SELECT id, mavg(f8, 2) OVER w FROM t WINDOW w AS (ORDER BY id) ORDER BY id",
                  ordered=True,
                  pg="SELECT id, avg(f8) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) "
                     "FROM t ORDER BY id"))

    # -- error cases (SQLSTATE class compared) --------------------------------
    r = R("err")
    errs = [
        ("divzero", "SELECT 1 / 0 FROM t WHERE id = 1"),
        ("divzero_f", "SELECT 1.0::double precision / 0 FROM t WHERE id = 1"),
        ("sqrtn", "SELECT sqrt(-1.0) FROM t WHERE id = 1"),
        ("logn", "SELECT ln(-1.0) FROM t WHERE id = 1"),
        ("badcast", "SELECT 'abc'::int FROM t WHERE id = 1"),
        ("overflow", "SELECT 2147483647::int + 1 FROM t WHERE id = 1"),
        ("badts", "SELECT '2024-13-40'::timestamp FROM t WHERE id = 1"),
        ("dateoverflow", "SELECT date '2262-04-11' + interval '10 days' FROM t WHERE id = 1"),
    ]
    for nm, sql in r.sample(errs, 3):
        out.append(_q("error", nm, sql))

    # -- documented sentinel deviations (clustered, not bulk signal) ----------
    r = R("nan")
    out.append(_q("nan_sentinel", "nan_expr",
                  "SELECT 'NaN'::double precision, "
                  "'NaN'::double precision = 'NaN'::double precision FROM t WHERE id = 1",
                  known="nan-as-null"))
    out.append(_q("nan_sentinel", "nan_cast",
                  "SELECT id, f8::text FROM (VALUES ('NaN'::double precision), (1.0)) v(f8) ORDER BY v.f8 NULLS LAST",
                  ordered=True, known="nan-as-null"))
    out.append(_q("nan_sentinel", "intmin_expr",
                  "SELECT (-32768)::smallint, '-2147483648'::int FROM t WHERE id = 1",
                  known="int-min-sentinel"))
    out.append(_q("nan_sentinel", "uuidzero_expr",
                  "SELECT ('00000000-0000-0000-0000-000000000000')::uuid FROM t WHERE id = 1",
                  known="uuid-zero-sentinel"))

    return out


def gen_queries(seed: int) -> list[Query]:
    """Deterministic query list for a dataset seed (deduped by SQL)."""
    seen: set[str] = set()
    out: list[Query] = []
    for q in gen_categories(seed):
        if q.es_sql in seen:
            continue
        seen.add(q.es_sql)
        out.append(q)
    return out


# ---------------------------------------------------------------------------
# Mutating DML probes (dml table is reset before each)
# ---------------------------------------------------------------------------

DML_PROBES: list[Query] = [
    _q("dml", "ins_returning",
       "INSERT INTO dml VALUES (4, 40, 'd'), (5, 50, 'e') RETURNING id, v, s * 1 "
       if False else
       "INSERT INTO dml VALUES (4, 40, 'd'), (5, 50, 'e') RETURNING id, v",
       reset_dml=True),
    _q("dml", "upd_returning",
       "UPDATE dml SET v = v + 1 WHERE id >= 2 RETURNING id, v",
       reset_dml=True),
    _q("dml", "del_returning",
       "DELETE FROM dml WHERE v >= 20 RETURNING id, v, s", reset_dml=True),
    _q("dml", "upd_swap",
       "UPDATE dml SET id = v, v = id WHERE id = 1 RETURNING id, v", reset_dml=True),
    _q("dml", "del_all",
       "DELETE FROM dml RETURNING *", reset_dml=True),
]


def all_queries(seed: int) -> list[Query]:
    return gen_queries(seed)
