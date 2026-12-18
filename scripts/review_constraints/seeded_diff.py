"""Seeded random differential test: PG 18 vs esuyo constraint enforcement.

Generates deterministic-ish random tables (NOT NULL / CHECK / DEFAULT /
GENERATED columns over LONG/TEXT/TIMESTAMP), applies random INSERT /
UPDATE / DELETE / ALTER statements, and compares allow/deny, SQLSTATE,
and final row sets.  Known unrelated differences (table rename bugs,
UPDATE generated=DEFAULT, NaN) are deliberately not generated.
"""
import json
import random
import re
import sys
import uuid

from common import connect_pair, exec_step, norm_row, to_pg_sql

TS_FRAC = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\.\d+$")


def norm_value(v):
    if isinstance(v, str):
        m = TS_FRAC.match(v)
        if m:
            return m.group(1)
        return v
    return v


def norm_rows2(rows):
    return sorted((tuple(norm_value(x) for x in r) for r in rows),
                  key=lambda r: tuple("" if x is None else str(x) for x in r))


def nstr(v):
    return norm_row([norm_value(v)])[0]


def gen_schema(rng, table):
    """Return (create_sql_without_types?, columns info)."""
    cols = [
        {"name": "ts", "type": "TIMESTAMP", "kind": "base"},
        {"name": "id", "type": "LONG", "kind": "base"},
    ]
    defs = ["ts TIMESTAMP", "id LONG"]
    meta = {"defaults": {}, "notnull": set(), "generated": set()}
    # Optional id constraints
    if rng.random() < 0.5:
        defs[1] += " NOT NULL"
        meta["notnull"].add("id")
    if rng.random() < 0.4:
        defs[1] += " DEFAULT 1"
        meta["defaults"]["id"] = "1"
    if rng.random() < 0.4:
        defs[1] += " CHECK (id > -5)"
    if rng.random() < 0.4:
        d = rng.choice(["-2", "0", "5"])
        defs[1] += f" CHECK (id >= {d})"
    n_extra = rng.randint(1, 3)
    kinds = rng.sample(["long", "text", "ts", "gen"], n_extra)
    long_n = 0
    for idx in range(n_extra):
        k = kinds[idx]
        if k == "long":
            name = "i" if long_n == 0 else f"i{long_n}"
            long_n += 1
            d = f"{name} LONG"
            if rng.random() < 0.4:
                d += " NOT NULL"; meta["notnull"].add(name)
            if rng.random() < 0.5:
                val = rng.choice(["-3", "0", "7"])
                d += f" DEFAULT {val}"; meta["defaults"][name] = val
            if rng.random() < 0.5:
                op = rng.choice(["> 0", ">= -2", "<> 0"])
                d += f" CHECK ({name} {op})"
            defs.append(d)
            cols.append({"name": name, "type": "LONG", "kind": "long"})
        elif k == "text":
            name = "s"
            d = f"{name} TEXT"
            if rng.random() < 0.4:
                d += " NOT NULL"; meta["notnull"].add(name)
            if rng.random() < 0.5:
                val = rng.choice(["abc", "hello"])
                d += f" DEFAULT '{val}'"; meta["defaults"][name] = f"'{val}'"
            if rng.random() < 0.5:
                ck = rng.choice([f"{name} <> 'bad'", f"length({name}) > 0"])
                d += f" CHECK ({ck})"
            defs.append(d)
            cols.append({"name": name, "type": "TEXT", "kind": "text"})
        elif k == "ts":
            name = "t2"
            d = f"{name} TIMESTAMP"
            if rng.random() < 0.4:
                d += " NOT NULL"; meta["notnull"].add(name)
            if rng.random() < 0.5:
                d += " DEFAULT '2020-01-01 00:00:00'"
                meta["defaults"][name] = "'2020-01-01 00:00:00'"
            if rng.random() < 0.5:
                d += f" CHECK ({name} >= '2020-01-01 00:00:00')"
            defs.append(d)
            cols.append({"name": name, "type": "TIMESTAMP", "kind": "ts"})
        else:
            name = "g" if "g" not in meta["generated"] else "g2"
            if name in meta["generated"]:
                continue
            expr = rng.choice(["id * 2", "id + 5", "id * 3 + 1"])
            defs.append(f"{name} LONG GENERATED ALWAYS AS ({expr}) STORED")
            cols.append({"name": name, "type": "LONG", "kind": "gen"})
            meta["generated"].add(name)
    sql = f"CREATE TABLE {table} ({', '.join(defs)})"
    return sql, cols, meta


def gen_val(rng, col, meta):
    kind = col["kind"]
    if kind == "ts":
        if rng.random() < 0.75:
            return rng.choice(["'2020-01-01 00:00:00'", "'2021-06-15 12:30:00'"])
        return rng.choice(["'2019-12-31 23:59:59'", "NULL"])
    if kind == "text":
        return rng.choice(["'a'", "'hello'", "''", "'bad'", "'x'", "NULL"])
    # ids / long values
    return rng.choice(["0", "1", "2", "-1", "-2", "-3", "5", "10", "-6", "NULL"])


def random_insert(rng, table, cols, meta, rows=1):
    chosen = ["ts", "id"] + [c["name"] for c in cols[2:] if rng.random() < 0.85]
    vals = []
    for _ in range(rows):
        row = []
        for name in chosen:
            c = next(x for x in cols if x["name"] == name)
            if name == "ts":
                v = rng.choice(["'2020-01-01 00:00:00'", "'2021-06-15 12:30:00'"])
            elif name == "id":
                v = rng.choice(["0", "1", "2", "-1", "-2", "5", "10", "-6", "NULL"])
            elif c["kind"] == "gen":
                v = "DEFAULT" if rng.random() < 0.5 else "NULL"
            elif rng.random() < 0.15 and name in meta["defaults"]:
                v = "DEFAULT"
            elif rng.random() < 0.15:
                v = "NULL"
            else:
                v = gen_val(rng, c, meta)
            row.append(v)
        vals.append("(" + ", ".join(row) + ")")
    return f"INSERT INTO {table} ({', '.join(chosen)}) VALUES {', '.join(vals)}"


def gen_case(seed):
    rng = random.Random(seed)
    tag = uuid.uuid4().hex[:6]
    table = f"sd_{seed}_{tag}"
    create_sql, cols, meta = gen_schema(rng, table)
    steps = [create_sql]
    col_names = [c["name"] for c in cols]
    mutable = [c for c in cols if c["kind"] in ("long", "text", "ts", "base") and c["name"] != "ts"]
    defaultable = [c["name"] for c in cols if c["name"] in meta["defaults"]]
    meta["constraints_added"] = []
    n_ops = rng.randint(8, 14)
    for op_i in range(n_ops):
        r = rng.random()
        if r < 0.40:
            rows = 1 if rng.random() < 0.7 else 2
            steps.append(random_insert(rng, table, cols, meta, rows))
        elif r < 0.55 and mutable:
            c = rng.choice(mutable)
            if c["name"] == "id":
                val = rng.choice(["1", "2", "-1", "NULL", "id"])
                cond = rng.choice(["", " WHERE id >= 0", " WHERE id = 1"])
            elif c["kind"] == "text":
                val = rng.choice(["'a'", "'bad'", "''", "NULL", "s"])
                cond = rng.choice(["", " WHERE id >= 0"])
            elif c["kind"] == "ts":
                val = rng.choice(["'2020-01-01 00:00:00'", "'2019-01-01 00:00:00'", "NULL"])
                cond = rng.choice(["", " WHERE id >= 0"])
            else:
                val = rng.choice(["0", "-1", "-7", "NULL", f"{c['name']} + 1"])
                cond = rng.choice(["", " WHERE id >= 0"])
            if c["name"] in meta["defaults"] and rng.random() < 0.3 and c["kind"] != "gen":
                val = "DEFAULT"
            steps.append(f"UPDATE {table} SET {c['name']} = {val}{cond}")
        elif r < 0.65:
            steps.append(rng.choice([
                f"DELETE FROM {table} WHERE id < 0",
                f"DELETE FROM {table} WHERE id = {rng.choice([0, 1, 5])}",
                f"DELETE FROM {table}",
            ]))
        elif r < 0.73 and defaultable:
            col = rng.choice(defaultable)
            if col == "id":
                steps.append(f"ALTER TABLE {table} ALTER COLUMN id DROP DEFAULT")
            elif rng.random() < 0.5:
                newv = rng.choice(["1", "9", "-2"]) if next(c for c in cols if c["name"] == col)["kind"] == "long" else rng.choice(["'zz'", "'q'"])
                steps.append(f"ALTER TABLE {table} ALTER COLUMN {col} SET DEFAULT {newv}")
            else:
                steps.append(f"ALTER TABLE {table} ALTER COLUMN {col} DROP DEFAULT")
        elif r < 0.80:
            col = rng.choice(["id"] + [c["name"] for c in cols if c["kind"] == "long"])
            steps.append(f"ALTER TABLE {table} ALTER COLUMN {col} SET NOT NULL")
        elif r < 0.87:
            col = rng.choice(["id"] + [c["name"] for c in cols if c["kind"] == "long"])
            steps.append(f"ALTER TABLE {table} ALTER COLUMN {col} DROP NOT NULL")
        elif r < 0.94:
            ckname = f"sdck_{seed}_{op_i}"
            expr = rng.choice([
                "id > -100", "id <> 4", "id >= 0", "id IS NULL OR id < 99",
            ])
            steps.append(f"ALTER TABLE {table} ADD CONSTRAINT {ckname} CHECK ({expr})")
            meta["constraints_added"].append(ckname)
        elif meta["constraints_added"]:
            ckname = rng.choice(meta["constraints_added"])
            steps.append(f"ALTER TABLE {table} DROP CONSTRAINT {ckname}")
        else:
            steps.append(random_insert(rng, table, cols, meta, 1))
    steps.append(f"INSERT INTO {table} (ts) VALUES ('2022-01-01 00:00:00')")
    return table, steps, col_names


def main():
    start = int(sys.argv[1]) if len(sys.argv) > 1 else 1
    end = int(sys.argv[2]) if len(sys.argv) > 2 else 20
    out = []
    pg, es = connect_pair()
    for seed in range(start, end + 1):
        table, steps, col_names = gen_case(seed)
        case = {"seed": seed, "table": table, "divs": [], "steps": []}
        dead = False
        for si, sql in enumerate(steps):
            pg_sql = to_pg_sql(sql)
            rp = exec_step(pg, pg_sql)
            re_ = exec_step(es, sql)
            rec = {"i": si, "sql": sql, "pg": {k: v for k, v in rp.items() if k not in ("rows", "ms")},
                   "es": {k: v for k, v in re_.items() if k not in ("rows", "ms")}}
            div = None
            if rp["ok"] != re_["ok"]:
                div = "allow/deny"
            elif not rp["ok"]:
                if rp.get("sqlstate") != re_.get("sqlstate"):
                    div = f"sqlstate pg={rp.get('sqlstate')} es={re_.get('sqlstate')}"
            if div:
                rec["div"] = div
                case["divs"].append(rec)
                # If CREATE failed differently, skip rest of this seed
                if si == 0:
                    dead = True
                    break
            case["steps"].append(rec)
        if not dead:
            sel = f"SELECT {', '.join(col_names)} FROM {table}"
            rp = exec_step(pg, sel)
            re_ = exec_step(es, sel)
            if rp["ok"] != re_["ok"]:
                case["divs"].append({"i": "final", "sql": sel, "div": "select allow/deny",
                                     "pg": {k: v for k, v in rp.items() if k != "rows"},
                                     "es": {k: v for k, v in re_.items() if k != "rows"}})
            elif rp["ok"]:
                a = norm_rows2(rp["rows"])
                b = norm_rows2(re_["rows"])
                if a != b:
                    case["divs"].append({"i": "final", "sql": sel, "div": "rows",
                                         "pg_rows": [list(x) for x in a[:20]],
                                         "es_rows": [list(x) for x in b[:20]],
                                         "pg_n": len(a), "es_n": len(b)})
            for conn, name in ((pg, table), (es, table)):
                exec_step(conn, f"DROP TABLE {name}")
        case["divs"] = case["divs"][:8]
        print(json.dumps(case, default=str), flush=True)
        out.append(case)
    # summary only to stderr-ish
    total = sum(len(c["divs"]) for c in out)
    print(json.dumps({"summary": True, "seeds": end - start + 1, "diverge_steps": total,
                      "bad_seeds": [c["seed"] for c in out if c["divs"]]}))


if __name__ == "__main__":
    main()
