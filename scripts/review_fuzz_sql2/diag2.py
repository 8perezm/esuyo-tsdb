import psycopg, probe_all as A
c = psycopg.connect("host=127.0.0.1 port=19452 dbname=esuyo user=esuyo", autocommit=True)
cur = c.cursor()
for sql in A.DDL:
    try: cur.execute(sql)
    except Exception as ex: print("DDL FAIL", str(ex)[:150])
for r in A.ROWS:
    sql = "INSERT INTO p VALUES (" + ",".join(A.lit(v) for v in r) + ")"
    try: cur.execute(sql); print("OK  ", r[0])
    except Exception as ex: print("FAIL", r[0], sql[:130], "|", str(ex).splitlines()[0][:150])
cur.execute("select id from p order by id"); print("IDS", [x[0] for x in cur.fetchall()])
