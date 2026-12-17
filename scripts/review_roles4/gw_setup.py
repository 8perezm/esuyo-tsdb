import psycopg
c = psycopg.connect(host="127.0.0.1", port=19920, user="esuyo", dbname="esuyo",
                    autocommit=True, connect_timeout=5)
c.execute("DROP TABLE IF EXISTS gw_t")
c.execute("CREATE TABLE gw_t (a LONG)")
c.execute("INSERT INTO gw_t VALUES (1)")
c.execute("DROP TABLE IF EXISTS secret_t")
c.execute("CREATE TABLE secret_t (a LONG)")
c.execute("INSERT INTO secret_t VALUES (99)")
for role, pw in (("reader", "readerpw"), ("writer", "writerpw"), ("plain", "plainpw")):
    c.execute("DROP ROLE IF EXISTS " + role)
    c.execute("CREATE ROLE %s LOGIN PASSWORD '%s'" % (role, pw))
c.execute("GRANT SELECT ON gw_t TO reader")
c.execute("GRANT SELECT, INSERT ON gw_t TO writer")
print("gateway world ready")
for r in c.execute("SELECT rolname FROM pg_roles ORDER BY rolname").fetchall():
    print(" ", r[0])
c.close()
