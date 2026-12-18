import sys, time, subprocess, psycopg
b=sys.argv[1]; dd=sys.argv[2]; port=int(sys.argv[3])
log=open("/dev/shm/chk.log","ab")
p=subprocess.Popen([b,"--data-dir",dd,"--listen",f"127.0.0.1:{port}","--auth","trust","--user","esuyo"],stdout=log,stderr=log)
c=None
for _ in range(100):
    try: c=psycopg.connect(f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo",autocommit=True,connect_timeout=2); cur=c.cursor(); cur.execute("select 1"); break
    except Exception: time.sleep(0.2)
for t in ["b1","b5","ins"]:
    cur.execute(f"select count(*) from {t}"); print(t, cur.fetchall()[0][0], flush=True)
c.close(); p.terminate(); p.wait(timeout=10); log.close()
