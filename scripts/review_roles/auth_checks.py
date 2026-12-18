"""Authentication equality / gates and plaintext-secret hygiene."""
import os, time
import util, psycopg

W = os.path.expanduser("~/bench/wt-review-roles")

def connect(user, pw, port=19810, auth_u="esuyo"):
    return psycopg.connect(f"host=127.0.0.1 port={port} user={user} password={pw} dbname=esuyo",
                           connect_timeout=5)

util.fresh_world_es()
c = util.esconn()
c.execute("CREATE ROLE nologin_r NOLOGIN PASSWORD 'pw'")
c.execute("CREATE ROLE expired_r LOGIN PASSWORD 'pw' VALID UNTIL '2000-01-01 00:00:00'")
c.execute("CREATE ROLE nopass_r LOGIN")
c.execute("CREATE ROLE limited_r LOGIN PASSWORD 'pw' CONNECTION LIMIT 1")

for user, pw in [("nosuchrole", "wrong"), ("nologin_r", "pw"), ("expired_r", "pw"),
                 ("nopass_r", "pw"), ("plain_r", "wrongpw"), ("plain_r", "pw")]:
    try:
        cc = connect(user, pw); cc.close()
        print(f"login {user}/{pw}: ALLOWED")
    except Exception as e:
        print(f"login {user}/{pw}: {getattr(e,'sqlstate',None)} {str(e).split(chr(10))[0]}")

# connection limit: hold one, try second
h = connect("limited_r", "pw")
try:
    connect("limited_r", "pw"); print("limited_r 2nd conn: ALLOWED (unexpected)")
except Exception as e:
    print("limited_r 2nd conn:", getattr(e,'sqlstate',None), str(e).split(chr(10))[0])
h.close()

# secret hygiene: does 'bootpw'/'pw' appear in .roles or query log?
roles = open(os.path.join(W,"data/boot/.roles"), encoding="utf-8", errors="replace").read()
log = open(os.path.join(W,"logs/esuyo_boot.log"), encoding="utf-8", errors="replace").read()
print("plaintext 'bootpw' in .roles:", "bootpw" in roles)
print("plaintext 'pw' in .roles:", "\tpw" in roles or " pw\n" in roles)
print("plaintext 'bootpw' in log:", "bootpw" in log)
print("CREATE ROLE ... PASSWORD in log:", [l for l in log.splitlines() if "PASSWORD" in l][:3])
