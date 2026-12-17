"""DROP TABLE + CREATE TABLE same name must not resurrect old grants."""
import util
util.fresh_world_pg(); util.fresh_world_es()
for c in (util.pgconn(), util.esconn()):
    c.execute("GRANT SELECT ON t TO plain_r")
print("before:", util.pgconn('plain_r').execute('SELECT a FROM t').fetchall(),
      util.esconn('plain_r','pw').execute('SELECT a FROM t').fetchall())
util.pgconn().execute("DROP TABLE t CASCADE")
util.pgconn().execute("CREATE TABLE t (a int, b text, c double precision)")
util.esconn().execute("DROP TABLE t")
util.esconn().execute("CREATE TABLE t (a LONG, b SYMBOL, c DOUBLE)")
for side in ["PG","ES"]:
    f = (lambda: util.pgconn('plain_r').execute('SELECT a FROM t')) if side=='PG' else (lambda: util.esconn('plain_r','pw').execute('SELECT a FROM t'))
    try: print(side,"after recreate: ALLOWED", f().fetchall(), "(STALE GRANT!)")
    except Exception as e: print(side,"after recreate:", getattr(e,'sqlstate',None), str(e).split(chr(10))[0])
