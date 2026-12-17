import os, subprocess, time, shutil, sys
import psycopg
ROOT = os.path.expanduser("~/bench/wt-review-roles7-srv")
BIN = ROOT + "/target/release/esuyo-server"
D = ROOT + "/run8/rf"
shutil.rmtree(D, ignore_errors=True); os.makedirs(D)
log = open(D+"/srv.log","w")
p = subprocess.Popen([BIN,"--data-dir",D,"--listen","127.0.0.1:22019","--auth","trust","--user","esuyo"],stdout=log,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
try:
    for _ in range(100):
        try:
            c=psycopg.connect("host=127.0.0.1 port=22019 user=esuyo dbname=esuyo connect_timeout=1",autocommit=True); break
        except Exception: time.sleep(.1)
    cur=c.cursor()
    for st in ("CREATE ROLE rf1 LOGIN PASSWORD 'Role7!Passw0rd1'","CREATE TABLE rt(a int)"):
        try: cur.execute(st); print("OK",st)
        except Exception as e: print("ERR",st,str(e)[:100])
    c.close()
    time.sleep(1)
    print("FILES", [f for f in os.listdir(D) if 'roles' in f])
finally:
    p.terminate(); p.wait(timeout=8); log.close()
