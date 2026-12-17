import sys, time, subprocess, psycopg
b=sys.argv[1]; port=int(sys.argv[2])
log=open("/dev/shm/cal.log","ab")
p=subprocess.Popen([b,"--data-dir",":memory:","--listen",f"127.0.0.1:{port}","--auth","trust","--user","esuyo"],stdout=log,stderr=log)
c=None
for _ in range(100):
    try: c=psycopg.connect(f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo",autocommit=True,connect_timeout=2); cur=c.cursor(); cur.execute("select 1"); break
    except Exception: time.sleep(0.2)
cur.execute("create table z (id int, s text, v double precision)")
for start in (1,100001):
    t=time.perf_counter()
    cur.execute(f"insert into z select i, md5(i::text), i::float8 from generate_series({start},{start+99999}) i")
    print(f"batch100k {time.perf_counter()-t:.2f}s",flush=True)
t=time.perf_counter()
cur.execute("drop table if exists ins"); cur.execute("create table ins (id int, v double precision)")
for i in range(10000):
    cur.execute("insert into ins values (%d,%f)",(i,i*1.5))
print(f"single10k {time.perf_counter()-t:.2f}s",flush=True)
c.close(); p.terminate(); p.wait(timeout=10); log.close()
