import util, time
for label, sql in [("select1", "SELECT 1"),
                   ("drop_table", "DROP TABLE IF EXISTS race_t"),
                   ("create_role", "CREATE ROLE probe_live LOGIN")]:
    t0 = time.time()
    try:
        c = util.estrust("esuyo", connect_timeout=3)
        c.execute("SET statement_timeout = '3000ms'")
        o = util.outcome(lambda: c.execute(sql).fetchall() if sql.startswith("SELECT") else c.execute(sql))
        print(label, "%.2fs" % (time.time() - t0), o)
        c.close()
    except Exception as e:
        print(label, "%.2fs" % (time.time() - t0), "EXC", type(e).__name__, str(e)[:120])
