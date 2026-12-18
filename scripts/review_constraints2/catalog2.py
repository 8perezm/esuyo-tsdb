"""Real-client catalog probes: psql \d+, pgjdbc DatabaseMetaData, pg_dump round
trip (restore into real PostgreSQL and compare rows), and psycopg catalog
queries.  Optionally SQLAlchemy reflection if the driver is installed.
"""
import json
import os
import subprocess
import uuid

from common import connect_pair, exec_step, norm_rows, to_pg_sql

HOME = os.path.expanduser("~")
PGBIN = os.path.join(HOME, "bench/tools/pgserver/usr/lib/postgresql/18/bin")
LD = (os.path.join(HOME, "bench/tools/pgserver/usr/lib/x86_64-linux-gnu") + ":"
      + os.path.join(HOME, "bench/tools/libpq/usr/lib/x86_64-linux-gnu"))
JDK = os.path.join(HOME, "bench/tools/jdk21/bin")
JAR = os.path.join(HOME, "bench/tools/postgresql-42.7.4.jar")
WORK = os.path.join(HOME, "bench/wt-review-constraints2-srv/catalogwork")
HERE = os.path.dirname(os.path.abspath(__file__))


def env():
    e = os.environ.copy()
    e["LD_LIBRARY_PATH"] = LD
    return e


def run(cmd, inp=None, timeout=120):
    try:
        p = subprocess.run(cmd, input=inp, capture_output=True, text=True,
                           timeout=timeout, env=env())
        return {"rc": p.returncode, "out": p.stdout[:8000], "err": p.stderr[:2000]}
    except Exception as ex:  # noqa: BLE001
        return {"rc": -1, "error": repr(ex)}


def setup(t):
    pg, es = connect_pair()
    ddl = ("CREATE TABLE %s (ts TIMESTAMP, id LONG PRIMARY KEY, "
           "a LONG NOT NULL, b LONG DEFAULT 5, d TIMESTAMP DEFAULT now(), "
           "g LONG GENERATED ALWAYS AS (a * 2) STORED, "
           "CONSTRAINT pos CHECK (a > 0))" % t)
    r1 = exec_step(pg, to_pg_sql(ddl))
    r2 = exec_step(es, ddl)
    ins = ("INSERT INTO %s (ts,id,a) VALUES ('2020-01-01 00:00:00',1,3)" % t)
    exec_step(pg, to_pg_sql(ins))
    exec_step(es, ins)
    pg.close()
    es.close()
    return r1, r2


def psql_describe(port, user, dbname, t):
    cmd = [os.path.join(PGBIN, "psql"), "-h", "127.0.0.1", "-p", str(port),
           "-U", user, "-d", dbname, "-c", "\\d+ %s" % t]
    return run(cmd)


def jdbc_probe(port, user, t):
    src = os.path.join(HERE, "CatalogProbe2.java")
    cp = os.path.join(WORK, "cp")
    os.makedirs(cp, exist_ok=True)
    comp = run([os.path.join(JDK, "javac"), "-cp", JAR, "-d", cp, src])
    if comp["rc"] != 0:
        return {"compile": comp}
    jdbc = "jdbc:postgresql://127.0.0.1:%d/%s" % (port, "postgres" if user == "postgres" else "esuyo")
    out = run([os.path.join(JDK, "java"), "-cp", cp + os.pathsep + JAR,
               "CatalogProbe2", jdbc, user, "", t])
    return out


def sqlalchemy_reflect(port, user, dbname, t):
    py = (
        "import json\n"
        "from sqlalchemy import create_engine, inspect\n"
        "e=create_engine('postgresql+psycopg://%s@127.0.0.1:%d/%s')\n"
        "i=inspect(e)\n"
        "cols=[]\n"
        "for c in i.get_columns('%s'):\n"
        "    cols.append(dict(name=c['name'], nullable=c.get('nullable'), default=str(c.get('default')), generated=c.get('computed')))\n"
        "pks=i.get_pk_constraint('%s')\n"
        "cks=i.get_check_constraints('%s')\n"
        "print(json.dumps(dict(columns=cols, pk=pks, checks=cks), default=str))\n"
        % (user, port, dbname, t, t, t)
    )
    cmd = ["python3", "-c", py]
    e = os.environ.copy()
    e["PYTHONPATH"] = os.path.join(HOME, "bench/pyclient")
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=60, env=e)
        return {"rc": p.returncode, "out": p.stdout[:4000], "err": p.stderr[:1500]}
    except Exception as ex:  # noqa: BLE001
        return {"error": repr(ex)}


def pgdump_roundtrip(t, src_port=19661, src_user="esuyo", src_db="esuyo"):
    dump = os.path.join(WORK, t + ".sql")
    cmd = [os.path.join(PGBIN, "pg_dump"), "-h", "127.0.0.1", "-p", str(src_port),
           "-U", src_user, "-d", src_db, "-t", t, "--no-owner", "--no-privileges",
           "-f", dump]
    d = run(cmd, timeout=180)
    res = {"dump": {k: v for k, v in d.items() if k != "out"}}
    if d["rc"] != 0:
        return res
    res["dump_head"] = open(dump).read()[:1500]
    dbname = "rc2_" + uuid.uuid4().hex[:6]
    c = run([os.path.join(PGBIN, "createdb"), "-h", "127.0.0.1", "-p", "19660",
             "-U", "postgres", dbname])
    res["createdb"] = {k: v for k, v in c.items() if k != "out"}
    if c["rc"] == 0:
        sql = open(dump).read()
        r = run([os.path.join(PGBIN, "psql"), "-h", "127.0.0.1", "-p", "19660",
                 "-U", "postgres", "-d", dbname, "-v", "ON_ERROR_STOP=1", "-f", "-"],
                inp=sql, timeout=180)
        res["restore"] = {k: v for k, v in r.items() if k != "out"}
        res["restore_err"] = r.get("err", "")[:2000]
        if r["rc"] == 0:
            import psycopg
            cn = psycopg.connect(host="127.0.0.1", port=19660, user="postgres", dbname=dbname,
                                 autocommit=True)
            rows = norm_rows(cn.execute("SELECT id,a,b,d IS NOT NULL,g FROM %s ORDER BY id" % t).fetchall())
            cn.close()
            pg, es = connect_pair()
            erows = norm_rows(es.execute("SELECT id,a,b,d IS NOT NULL,g FROM %s ORDER BY id" % t).fetchall())
            pg.close()
            res["rows_restored"] = rows
            res["rows_es"] = erows
            res["rows_match"] = rows == erows
    return res


def main():
    os.makedirs(WORK, exist_ok=True)
    t = "cat2_" + uuid.uuid4().hex[:6]
    out = {"table": t}
    rp, re_ = setup(t)
    out["setup"] = {"pg": rp, "es": re_}
    out["psql_es"] = psql_describe(19661, "esuyo", "esuyo", t)
    out["psql_pg"] = psql_describe(19660, "postgres", "postgres", t)
    out["jdbc_es"] = jdbc_probe(19661, "esuyo", t)
    out["jdbc_pg"] = jdbc_probe(19660, "postgres", t)
    out["sqlalchemy_es"] = sqlalchemy_reflect(19661, "esuyo", "esuyo", t)
    out["sqlalchemy_pg"] = sqlalchemy_reflect(19660, "postgres", "postgres", t)
    out["pgdump"] = pgdump_roundtrip(t)
    text = json.dumps(out, indent=1, default=str)
    with open(os.path.join(HOME, "bench/wt-review-constraints2-srv/catalog2.out"), "w") as f:
        f.write(text)
    print("WROTE catalog2.out")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
