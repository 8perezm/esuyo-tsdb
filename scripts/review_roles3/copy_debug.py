import psycopg, sys, time
ES = dict(host="127.0.0.1", port=19910, dbname="esuyo", user="esuyo", password="bootpw", connect_timeout=5)
with psycopg.connect(**ES) as c:
    with c.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS cd_t")
        cur.execute("CREATE TABLE cd_t (a LONG)")
        cur.execute("INSERT INTO cd_t VALUES (1),(2),(3)")
        print("finite text:")
        with cur.copy("COPY cd_t TO STDOUT") as cp:
            for row in cp:
                print("  row", row)
        print("finite binary:")
        with cur.copy("COPY cd_t TO STDOUT WITH (FORMAT binary)") as cp:
            for row in cp:
                print("  row", row)
print("done")
