#!/usr/bin/env python3
"""CONNECTION LIMIT atomic reservation: 200 racing logins (good pw, bad pw,
half-open sockets), limits 1 and 2, leak check afterwards."""
import sys, os, json, threading, socket, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util6 import *
import psycopg

admin = esconn(user="esuyo")
run(admin, "DROP ROLE IF EXISTS lim1"); run(admin, "DROP ROLE IF EXISTS lim2")
run(admin, "CREATE ROLE lim1 LOGIN PASSWORD 'Role7!Passw0rd1' CONNECTION LIMIT 1")
run(admin, "CREATE ROLE lim2 LOGIN PASSWORD 'Role7!Passw0rd1' CONNECTION LIMIT 2")

res = {}
def race(user, pw, nthread=50, per=4):
    okc = [0]; lim = [0]; bad = [0]
    def w():
        for _ in range(per):
            try:
                c = psycopg.connect(f"host=127.0.0.1 port=21852 user={user} password={pw} dbname=esuyo connect_timeout=5", autocommit=True)
                okc[0] += 1; time.sleep(0.05); c.close()
            except psycopg.Error as e:
                if e.sqlstate == "53300": lim[0] += 1
                else: bad[0] += 1
            except Exception: bad[0] += 1
    ts = [threading.Thread(target=w) for _ in range(nthread)]
    [t.start() for t in ts]; [t.join(timeout=120) for t in ts]
    return dict(ok=okc[0], toomany=lim[0], bad=bad[0], alive=sum(t.is_alive() for t in ts))

# hold 1 connection, race more (limit1 must admit 1 at a time overall incl holder)
hold = psycopg.connect("host=127.0.0.1 port=21852 user=lim1 password=Role7!Passw0rd1 dbname=esuyo connect_timeout=5", autocommit=True)
r = race("lim1", "Role7!Passw0rd1", nthread=25, per=2)
res["lim1_held_race"] = r; print("lim1 held:", r, flush=True)
hold.close(); time.sleep(1.0)
# bad-password storm must not leak reservations
r = race("lim1", "WRONG", nthread=25, per=2)
res["lim1_badpw"] = r; print("lim1 badpw:", r, flush=True)
time.sleep(1.0)
try:
    c = psycopg.connect("host=127.0.0.1 port=21852 user=lim1 password=Role7!Passw0rd1 dbname=esuyo connect_timeout=5", autocommit=True)
    run(c, "SELECT 1"); c.close(); res["lim1_after"] = "login-ok"
except Exception as e: res["lim1_after"] = "FAIL:" + str(e)[:150]
print("lim1 after badpw storm:", res["lim1_after"], flush=True)
# half-open sockets: connect then slam shut x100, then login must work
for _ in range(100):
    try:
        s = socket.create_connection(("127.0.0.1", 21852), timeout=3); s.close()
    except Exception: pass
time.sleep(1.0)
try:
    c = psycopg.connect("host=127.0.0.1 port=21852 user=lim2 password=Role7!Passw0rd1 dbname=esuyo connect_timeout=5", autocommit=True)
    run(c, "SELECT 1"); c.close(); res["lim2_after_slam"] = "login-ok"
except Exception as e: res["lim2_after_slam"] = "FAIL:" + str(e)[:150]
print("lim2 after slam:", res["lim2_after_slam"], flush=True)
# limit2: hold 2, third must be refused 53300 while held
h1 = psycopg.connect("host=127.0.0.1 port=21852 user=lim2 password=Role7!Passw0rd1 dbname=esuyo connect_timeout=5", autocommit=True)
h2 = psycopg.connect("host=127.0.0.1 port=21852 user=lim2 password=Role7!Passw0rd1 dbname=esuyo connect_timeout=5", autocommit=True)
try:
    psycopg.connect("host=127.0.0.1 port=21852 user=lim2 password=Role7!Passw0rd1 dbname=esuyo connect_timeout=5", autocommit=True).close()
    res["lim2_third"] = "ADMITTED(over)"
except psycopg.Error as e: res["lim2_third"] = "refused:" + (e.sqlstate or "?")
print("lim2 third while 2 held:", res["lim2_third"], flush=True)
h1.close(); h2.close()
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "connlimit6.json"), "w") as f:
    json.dump(res, f, indent=1)
print(json.dumps(res, indent=1))
