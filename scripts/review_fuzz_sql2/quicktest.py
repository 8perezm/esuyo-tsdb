import sys, time, subprocess, psycopg
b=sys.argv[1]; port=int(sys.argv[2])
log=open("/dev/shm/qt.log","ab")
p=subprocess.Popen([b,"--data-dir",":memory:","--listen",f"127.0.0.1:{port}","--auth","trust","--user","esuyo"],stdout=log,stderr=log)
c=None
for _ in range(100):
    try: c=psycopg.connect(f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo",autocommit=True,connect_timeout=2);break
    except Exception: time.sleep(0.2)
for sql in ["SELECT count(*) FROM generate_series(1,5000000)",
            "CREATE TABLE z (id int, s text, v double precision)",
            "INSERT INTO z SELECT i, md5(i::text), i::float8 FROM generate_series(1,100000) i",
            "SELECT count(*) FROM z"]:
    t=time.perf_counter()
    try:
        c.execute(sql); print(sql[:60],"->",c.fetchall()[:1] if c.description else "ok",f"{time.perf_counter()-t:.2f}s",flush=True)
    except Exception as e: print(sql[:60],"ERR",str(e).splitlines()[0][:150],flush=True)
c.close(); p.terminate(); p.wait(timeout=10); log.close()
