import sys, time, subprocess, statistics, psycopg
b=sys.argv[1]; dd=sys.argv[2]; port=int(sys.argv[3]); tag=sys.argv[4]
log=open(f"/dev/shm/win-{tag}.log","ab")
p=subprocess.Popen([b,"--data-dir",dd,"--listen",f"127.0.0.1:{port}","--auth","trust","--user","esuyo"],stdout=log,stderr=log)
c=None
for _ in range(150):
    try: c=psycopg.connect(f"host=127.0.0.1 port={port} dbname=esuyo user=esuyo",autocommit=True,connect_timeout=2); cur=c.cursor(); cur.execute("select 1");break
    except Exception: time.sleep(0.2)
sql="SELECT id, avg(v) OVER (ORDER BY id ROWS BETWEEN 10 PRECEDING AND CURRENT ROW) FROM b1 ORDER BY id LIMIT 200000"
ts=[]
for i in range(12):
    t=time.perf_counter(); cur.execute(sql); cur.fetchall(); ts.append(time.perf_counter()-t)
print("WINREP",tag,"first4",[round(x,4) for x in ts[:4]],"median",round(statistics.median(ts),4),"last8median",round(statistics.median(ts[4:]),4),flush=True)
c.close(); p.terminate(); p.wait(timeout=10); log.close()
