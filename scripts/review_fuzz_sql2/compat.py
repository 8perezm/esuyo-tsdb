import sys, time, subprocess, psycopg
b=sys.argv[1]; port=int(sys.argv[2])
log=open("/dev/shm/compat.log","ab")
p=subprocess.Popen([b,"--data-dir",":memory:","--listen",f"127.0.0.1:{port}","--auth","trust","--user","esuyo"],stdout=log,stderr=log)
c=None
for _ in range(100):
    try: c=psycopg.connect(f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo",autocommit=True,connect_timeout=2); cur=c.cursor(); cur.execute("select 1");break
    except Exception: time.sleep(0.2)
tests=[
 ("alias-select","create table a as select i as id from generate_series(1,10) as g(i)"),
 ("alias-insert","create table b (id int); insert into b select g.i from generate_series(1,10) as g(i)"),
 ("md5-select","create table c as select i as id, md5(i::text) s from generate_series(1,10) as g(i)"),
 ("multivalues","create table d (id int,s text,v double precision); insert into d values (1,'a',1.0),(2,'b',2.0)"),
]
for name,sql in tests:
    try:
        cur.execute(sql); cur.execute("select count(*) from "+name.split("-")[0] if False else "select 1")
        print(name,"OK",flush=True)
    except Exception as e:
        print(name,"ERR",str(e).splitlines()[0][:120],flush=True)
try:
    cur.execute("create table e (id int, s text)")
    with cur.copy("COPY e (id,s) FROM STDIN") as cp:
        cp.write("1\ta\n2\tb\n")
    cur.execute("select count(*) from e")
    print("copy","OK",cur.fetchall()[0][0],flush=True)
except Exception as e:
    print("copy","ERR",str(e).splitlines()[0][:120],flush=True)
c.close(); p.terminate(); p.wait(timeout=10); log.close()
