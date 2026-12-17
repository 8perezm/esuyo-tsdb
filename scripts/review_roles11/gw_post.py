import psycopg
for u,p in [("esuyo","bootpw"),("esuyo","GwHack3d!Passw0rd"),("gwcr","Role7!Passw0rd1")]:
    try:
        c=psycopg.connect(f"host=127.0.0.1 port=22016 user={u} password={p} dbname=esuyo connect_timeout=4",autocommit=True)
        cur=c.cursor(); cur.execute("SELECT 1"); print(u,p,"OK",cur.fetchall()); c.close()
    except Exception as e:
        print(u,p,"FAIL",type(e).__name__,str(e)[:120])
