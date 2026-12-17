#!/usr/bin/env python3
"""Round-8 auth/role-DDL probes: CREATEROLE vs bootstrap superuser,
password-policy boundaries, crafted verifiers (DoS), self password change."""
import sys, os, time, base64, hashlib
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util8 import *

R = Res()
PW = "Role7!Passw0rd1"
es = esconn()

def asuser(u, pw=PW):
    try:
        return esconn(user=u, pw=pw)
    except Exception as e:
        return ("err", "NOCONN", str(e)[:120])

# ---------- 0: is bootstrap superuser in the catalog? --------------------
r = run(es, "SELECT rolname, rolsuper FROM pg_roles WHERE rolname='esuyo'")
R.info("auth", "bootstrap_in_pg_roles", r)
r = run(es, "SELECT esuyo_role_verifier('esuyo')")
R.info("auth", "bootstrap_verifier_selfr", (r[0], str(r[1])[:80]))

# ---------- 1: password policy boundaries (CREATE + ALTER) --------------
cases = [
    ("pw11", "Abcdefgh1!x"),        # 11 chars
    ("pw12", "Abcdefgh1!xy"),       # 12 chars valid
    ("pwnodig", "Abcdefghij!K"),    # 12 chars, no digit
    ("pwnosym", "Abcdefgh1jkl"),    # 12 chars, no symbol
    ("pwuni", "ééééééééééé1!"),     # 12 unicode letters +digit+symbol
    ("pwspace", "                "),# whitespace only
    ("pwlong", "A1!" + "x"*5000),   # very long
]
for name, pw in cases:
    rc = run(es, "CREATE ROLE %s LOGIN PASSWORD '%s'" % (name, pw.replace("'", "''")))
    R.fact("policy", "create_" + name, rc, "ok" if name in ("pw12","pwuni","pwlong") else "err",
           "pwlen=%d" % len(pw))
# PASSWORD NULL
R.fact("policy", "create_pwnull", run(es, "CREATE ROLE pwnull LOGIN PASSWORD NULL"), "ok")
# supplied verifier (short, would fail plain policy) accepted?
fake = "SCRAM-SHA-256$4096:" + base64.b64encode(b"1234567890123456").decode() + ":" + \
       base64.b64encode(hashlib.sha256(b"x").digest()).decode() + ":" + \
       base64.b64encode(hashlib.sha256(b"y").digest()).decode()
R.fact("policy", "create_supplied_verifier", run(es, "CREATE ROLE pwver LOGIN PASSWORD '%s'" % fake), "ok")
# ALTER self to weak / strong
c = asuser("pw12", "Abcdefgh1!xy")
if not isinstance(c, str):
    R.fact("policy", "alter_self_weak", run(c, "ALTER ROLE pw12 PASSWORD 'weak'"), "err")
    R.fact("policy", "alter_self_strong", run(c, "ALTER ROLE pw12 PASSWORD 'Str0ng!Passw0rd'"), "ok")
    c.close()
else:
    R.fact("policy", "alter_self_login", c, "ok")

# ---------- 2: CREATEROLE -> bootstrap superuser escalation ------------
run(es, "DROP ROLE IF EXISTS cr8")
r = run(es, "CREATE ROLE cr8 LOGIN CREATEROLE PASSWORD '%s'" % PW)
R.fact("escalation", "create_createrole", r, "ok")
cc = asuser("cr8")
if isinstance(cc, str):
    R.fact("escalation", "createrole_login", cc, "ok")
else:
    for target in ("esuyo", "pwver"):
        r = run(cc, "ALTER ROLE %s PASSWORD 'Hack3d!Passw0rd'" % target)
        R.info("escalation", "alter_%s_password_by_createrole" % target, r)
    # try creating a superuser
    R.fact("escalation", "createrole_create_superuser",
           run(cc, "CREATE ROLE sup8 LOGIN SUPERUSER PASSWORD '%s'" % PW), "err")
    R.fact("escalation", "createrole_alter_superuser_flag",
           run(cc, "ALTER ROLE pw12 SUPERUSER"), "err")
    # did the bootstrap catalog row appear / can we login as esuyo with the new pw?
    r = run(es, "SELECT rolname, rolsuper FROM pg_roles WHERE rolname IN ('esuyo','pwver')")
    R.info("escalation", "roles_after_alter", r)
    try:
        ec2 = esconn(user="esuyo", pw="Hack3d!Passw0rd")
        R.fact("escalation", "login_esuyo_with_hacked_pw", ("ok", "connected"), "err")
        # prove superuser: try reading pg_authid
        R.fact("escalation", "hacked_esuyo_reads_pg_authid", run(ec2, "SELECT count(*) FROM pg_authid"), "ok")
        ec2.close()
    except Exception as e:
        R.info("escalation", "login_esuyo_with_hacked_pw", "FAILED: " + str(e)[:120])
    cc.close()

# ---------- 3: crafted verifier iteration-count DoS ---------------------
def mkver(iter_s, salt=b"1234567890123456", sk=None, sv=None):
    sk = sk or hashlib.sha256(b"stored").digest()
    sv = sv or hashlib.sha256(b"server").digest()
    return "SCRAM-SHA-256$%s:%s$%s:%s" % (
        iter_s, base64.b64encode(salt).decode(),
        base64.b64encode(sk).decode(), base64.b64encode(sv).decode())

for label, ver in [
    ("iter0", mkver("0")),
    ("iter1", mkver("1")),
    ("iteru32max", mkver("4294967295")),
    ("iterusizemax", mkver("18446744073709551615")),
    ("badb64", "SCRAM-SHA-256$4096:!!!$$$"),
    ("hugesalt", mkver("4096", salt=b"S"*65536)),
]:
    rn = "vv_" + label
    run(es, "DROP ROLE IF EXISTS %s" % rn)
    rc = run(es, "CREATE ROLE %s LOGIN PASSWORD '%s'" % (rn, ver))
    R.info("verifier", "create_" + label, rc)
    if rc[0] != "ok":
        continue
    # cleartext login attempt (server-side PBKDF2) with a hard client timeout
    t0 = time.time()
    try:
        import psycopg
        dsn = "host=127.0.0.1 port=22011 user=%s password=whatever1 dbname=esuyo connect_timeout=4" % rn
        # force cleartext auth is not possible here; SCRAM path: client computes PBKDF2
        # use socket timeout by setting a small statement_timeout after connect won't help;
        # instead measure attempt with an overall alarm
        import signal
        def to(sig, frm): raise TimeoutError("login timed out")
        signal.signal(signal.SIGALRM, to); signal.alarm(5)
        try:
            psycopg.connect(dsn, autocommit=True)
            res = ("ok", "logged in")
        except Exception as e:
            res = ("err", type(e).__name__ + ": " + str(e)[:80])
        finally:
            signal.alarm(0)
        R.info("verifier", "login_" + label, (round(time.time()-t0,2), res))
    except Exception as e:
        R.info("verifier", "login_" + label, "harness: " + str(e)[:80])

# server still alive?
R.fact("verifier", "server_alive_after_dos", run(es, "SELECT 1"), "ok")
es.close()
R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe8_auth.json"))
