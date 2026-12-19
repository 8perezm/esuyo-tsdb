import os, subprocess, time
import psycopg
ROOT = os.path.expanduser("~/bench/wt-review-roles7-srv")
BIN = ROOT + "/target/release/esuyo-server"
D = ROOT + "/run8/rf"
log = open(D+"/srv2.log","w")
p = subprocess.Popen([BIN,"--data-dir",D,"--listen","127.0.0.1:22019","--auth","trust","--user","esuyo"],stdout=log,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
try:
    for _ in range(100):
        try:
            c=psycopg.connect("host=127.0.0.1 port=22019 user=esuyo dbname=esuyo connect_timeout=1",autocommit=True); break
        except Exception: time.sleep(.1)
    cur=c.cursor(); cur.execute("SELECT rolname FROM pg_roles WHERE rolname='rf1'"); print("AFTER_RESTART", cur.fetchall())
    c.close()
finally:
    p.terminate(); p.wait(timeout=8); log.close()
