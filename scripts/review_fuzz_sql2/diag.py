import psycopg
for d in ["host=127.0.0.1 port=19451 dbname=postgres user=miguel",
          "host=127.0.0.1 port=19452 dbname=esuyo user=esuyo"]:
    c = psycopg.connect(d, autocommit=True)
    print("====", d.split()[1])
    # re-run each insert and show failures
    import probe_all as A
    for sql in A.DDL:
        try: c.execute(sql)
        except Exception as ex: print("DDL FAIL", sql[:50], str(ex)[:120])
    for sql in A.inserts():
        try:
            c.execute(sql)
        except Exception as ex:
            print("INSERT FAIL", sql[:120], "|", str(ex).splitlines()[0][:120])
    c.execute("select id from p order by id")
    print("IDS", [r[0] for r in c.fetchall()])
