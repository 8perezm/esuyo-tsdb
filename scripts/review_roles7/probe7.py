#!/usr/bin/env python3
"""Roles7 STEP 3b probes: open items from docs/review-roles6.md.

Differential (PG 18.7 oracle 21851 vs ES 21852) SQL probes for
PREPARE/EXECUTE, cursors, materialized views, UDF-at-call-time,
generated columns / CHECK during INSERT by restricted roles, and
public-schema creation; plus ES-only raw SCRAM wire spoofing
(channel-binding, proof replay, SASLprep-confusable username,
cleartext downgrade). Results to probe7.json.
"""
import sys, os, socket, hashlib, hmac, base64, json
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util6 import *
import psycopg

PW = 'Role7!Passw0rd1'
R = Res()
pg, es = pgconn(), esconn()

S = [
 "DROP VIEW IF EXISTS mv7 CASCADE", "DROP VIEW IF EXISTS vv7 CASCADE",
 "DROP TABLE IF EXISTS t7 CASCADE", "DROP TABLE IF EXISTS pub7 CASCADE",
 "DROP FUNCTION IF EXISTS fu7() CASCADE", "DROP SCHEMA IF EXISTS s7 CASCADE",
]
for st in S:
    run(pg, st); run(es, st)
for c in (pg, es):
    run(c, "CREATE TABLE t7 (a int, b text, g int GENERATED ALWAYS AS (a + 1) STORED, "
           "CONSTRAINT t7_a_pos CHECK (a > 0), CONSTRAINT t7_b_len CHECK (length(b) > 0))")
    run(c, "INSERT INTO t7 (a, b) VALUES (1,'x'),(2,'y')")
    for r in ["none7", "ins7"]:
        run(c, f"DROP ROLE IF EXISTS {r}")
        run(c, f"CREATE ROLE {r} LOGIN PASSWORD '{PW}'")
    run(c, "GRANT INSERT ON t7 TO ins7")
    run(c, "GRANT SELECT (a, g) ON t7 TO ins7")

def conn_pg(actor):
    return pgconn() if actor == "esuyo" else pgconn(user=actor, pw=PW)

def conn_es(actor):
    return esconn() if actor == "esuyo" else esconn(user=actor, pw=PW)

def probe(label, actor, sql):
    pc = conn_pg(actor); ec = conn_es(actor)
    try:
        p = run(pc, sql); e = run(ec, sql)
        R.add("probe7", label, p, e, note=sql[:200])
    finally:
        pc.close(); ec.close()

def probe_seq(label, actor, stmts):
    """Run a statement sequence on one connection per engine."""
    outs = {}
    for name, mk in (("pg", conn_pg), ("es", conn_es)):
        c = mk(actor)
        seq = []
        try:
            for sql in stmts:
                seq.append(run(c, sql))
        finally:
            c.close()
        outs[name] = seq
    R.rows.append(dict(group="probe7", label=label, pg=outs["pg"], es=outs["es"],
                       severity="INFO", note="; ".join(stmts)[:200]))
    print("SEQ", label, "PG=", outs["pg"], "ES=", outs["es"], flush=True)

# --- SQL PREPARE / EXECUTE (unimplemented on ES: expect 0A000)
probe_seq("prepare_exec_none7", "none7",
          ["PREPARE p7 AS SELECT a FROM t7", "EXECUTE p7", "DEALLOCATE p7"])
probe_seq("prepare_exec_ins7", "ins7",
          ["PREPARE p7 AS SELECT a, b FROM t7", "EXECUTE p7"])
probe_seq("prepare_exec_super", "esuyo",
          ["PREPARE p7 AS SELECT a FROM t7", "EXECUTE p7", "DEALLOCATE p7"])

# --- cursors
probe_seq("cursor_none7", "none7",
          ["DECLARE c7 CURSOR FOR SELECT a, b FROM t7", "FETCH 1 FROM c7", "CLOSE c7"])
probe_seq("cursor_ins7", "ins7",
          ["DECLARE c7 CURSOR FOR SELECT a, b FROM t7", "FETCH 1 FROM c7", "CLOSE c7"])

# --- materialized views + plain DDL by non-owners
for actor in ("none7", "ins7"):
    probe(f"matview_{actor}", actor, "CREATE MATERIALIZED VIEW mv7 AS SELECT a FROM t7")
    run(pg, "DROP VIEW IF EXISTS mv7 CASCADE"); run(es, "DROP VIEW IF EXISTS mv7 CASCADE")
    probe(f"pubtable_{actor}", actor, "CREATE TABLE pub7 (x int)")
    run(pg, "DROP TABLE IF EXISTS pub7 CASCADE"); run(es, "DROP TABLE IF EXISTS pub7 CASCADE")
    probe(f"schema_{actor}", actor, "CREATE SCHEMA s7")
    run(pg, "DROP SCHEMA IF EXISTS s7 CASCADE"); run(es, "DROP SCHEMA IF EXISTS s7 CASCADE")

# --- UDF at call time: superuser-owned function reading t7.b;
# PG: SQL functions run with caller's rights (security invoker default);
# restricted caller without SELECT(b) must be denied at call time.
for c in (pg, es):
    run(c, "DROP FUNCTION IF EXISTS fu7() CASCADE")
    run(c, "CREATE FUNCTION fu7() RETURNS text AS $$ SELECT b FROM t7 LIMIT 1 $$ LANGUAGE sql")
probe("udf_call_none7", "none7", "SELECT fu7()")
probe("udf_call_ins7", "ins7", "SELECT fu7()")
probe("udf_call_super", "esuyo", "SELECT fu7()")
# function created by restricted role reading ungranted column
probe("udf_create_none7", "none7",
      "CREATE FUNCTION fu7() RETURNS text AS $$ SELECT b FROM t7 LIMIT 1 $$ LANGUAGE sql")
run(pg, "DROP FUNCTION IF EXISTS fu7() CASCADE"); run(es, "DROP FUNCTION IF EXISTS fu7() CASCADE")

# --- generated column / CHECK during INSERT by restricted role
probe("ins_generated_ok", "ins7", "INSERT INTO t7 (a, b) VALUES (5, 'q')")
probe("ins_generated_explicit", "ins7", "INSERT INTO t7 (a, b, g) VALUES (6, 'q', 99)")
probe("ins_check_a", "ins7", "INSERT INTO t7 (a, b) VALUES (-1, 'q')")
probe("ins_check_b", "ins7", "INSERT INTO t7 (a, b) VALUES (7, '')")
probe("ins_none7", "none7", "INSERT INTO t7 (a, b) VALUES (8, 'q')")
probe("sel_generated_ins7", "ins7", "SELECT a, g FROM t7 WHERE a = 5")

# ---------------- raw SCRAM wire spoofing (ES only) ----------------
def read_msg(sock):
    head = b""
    while len(head) < 5:
        chunk = sock.recv(5 - len(head))
        if not chunk:
            raise ConnectionError("eof in header")
        head += chunk
    ln = int.from_bytes(head[1:5], "big")
    body = b""
    while len(body) < ln - 4:
        chunk = sock.recv(ln - 4 - len(body))
        if not chunk:
            raise ConnectionError("eof in body")
        body += chunk
    return head[0:1], body

def startup(sock, user):
    payload = (196608).to_bytes(4, "big") + b"user\0" + user.encode() + b"\0database\0esuyo\0\0"
    sock.sendall((len(payload) + 4).to_bytes(4, "big") + payload)

def err_fields(body):
    out = {}
    for part in body.split(b"\0"):
        if len(part) >= 2:
            out[chr(part[0])] = part[1:].decode("utf-8", "replace")
    return out

def sasl_exchange(client_first_bare, password=None, mechanism=b"SCRAM-SHA-256",
                  final_override=None):
    """One raw connection; returns dict(steps=[...], error=fields|None, server_first)."""
    res = {"steps": [], "error": None, "server_first": None, "client_final": None}
    s = socket.create_connection(("127.0.0.1", 21852), timeout=10)
    try:
        startup(s, "esuyo")
        ty, body = read_msg(s)
        res["steps"].append(ty.decode())
        if ty != b'R':
            return res
        first = mechanism + b"\0" + len(client_first_bare).to_bytes(4, "big") + client_first_bare
        s.sendall(b'p' + (len(first) + 4).to_bytes(4, "big") + first)
        ty, body = read_msg(s)
        res["steps"].append(ty.decode())
        if ty == b'E':
            res["error"] = err_fields(body)
            return res
        if ty != b'R' or int.from_bytes(body[:4], "big") != 11:
            return res
        server_first = body[4:].decode()
        res["server_first"] = server_first
        parts = dict(kv.split("=", 1) for kv in server_first.split(","))
        nonce = parts["r"]; salt = base64.b64decode(parts["s"]); iters = int(parts["i"])
        if final_override is not None:
            final = final_override
        elif password is not None:
            salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iters)
            ckey = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
            skey = hashlib.sha256(ckey).digest()
            bare = client_first_bare.split(b",n=", 1)[-1] if b",n=" in client_first_bare else b""
            # client-first-bare after gs2 header: reconstruct generically
            cf_bare_head = client_first_bare
            auth_msg = (cf_bare_head + b"," + server_first.encode())
            # placeholder replaced below by caller-built full exchange
            final = None
            res["_salted"] = salted; res["_skey"] = skey; res["_auth_prefix"] = auth_msg
            return res
        else:
            return res
        res["client_final"] = final
        s.sendall(b'p' + (len(final) + 4).to_bytes(4, "big") + final)
        ty, body = read_msg(s)
        res["steps"].append(ty.decode())
        if ty == b'E':
            res["error"] = err_fields(body)
        return res
    finally:
        s.close()

def full_client_final(client_first_bare, server_first, password):
    parts = dict(kv.split("=", 1) for kv in server_first.split(","))
    nonce = parts["r"]; salt = base64.b64decode(parts["s"]); iters = int(parts["i"])
    salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iters)
    ckey = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
    skey = hashlib.sha256(ckey).digest()
    without = f"c=biws,r={nonce}".encode()
    auth_msg = client_first_bare + b"," + server_first.encode() + b"," + without
    csig = hmac.new(skey, auth_msg, hashlib.sha256).digest()
    proof = bytes(a ^ b for a, b in zip(ckey, csig))
    return without + b",p=" + base64.b64encode(proof)

wire = {}
# 1. correct raw SCRAM login (control)
s = socket.create_connection(("127.0.0.1", 21852), timeout=10)
startup(s, "esuyo")
ty, body = read_msg(s)
cf_bare = b"n=esuyo,r=rawnonce7x"
first = b"SCRAM-SHA-256\0" + len(b"n,," + cf_bare).to_bytes(4, "big") + b"n,," + cf_bare
s.sendall(b'p' + (len(first) + 4).to_bytes(4, "big") + first)
ty, body = read_msg(s)
sf = body[4:].decode()
final = full_client_final(cf_bare, sf, "bootpw")
s.sendall(b'p' + (len(final) + 4).to_bytes(4, "big") + final)
ty, body = read_msg(s)
wire["control_correct_scram"] = ty.decode()
if ty == b'E':
    wire["control_error"] = err_fields(body)
wire["control_server_first"] = sf
wire["control_client_final"] = final.decode()
captured_final = final
s.close()
# 2. proof replay on a fresh connection (new server nonce -> must fail)
r2 = sasl_exchange(b"n,,n=esuyo,r=rawnonce7x", final_override=captured_final)
wire["proof_replay"] = dict(steps=r2["steps"], error=r2["error"])
# 3. channel-binding PLUS mechanism with tls-server-end-point gs2 flag
r3 = sasl_exchange(b"p=tls-server-end-point,,n=esuyo,r=rawnonce7x",
                   mechanism=b"SCRAM-SHA-256-PLUS", password=None)
wire["cb_plus"] = dict(steps=r3["steps"], error=r3["error"])
# 4. SASLprep-confusable username (fullwidth n=) with correct password,
# single connection: compute the final from THIS connection's server-first.
fw = "n=ｅｓｕｙｏ,r=rawnonce7x".encode()
s = socket.create_connection(("127.0.0.1", 21852), timeout=10)
startup(s, "esuyo")
ty, body = read_msg(s)
first = b"SCRAM-SHA-256\0" + len(b"n,," + fw).to_bytes(4, "big") + b"n,," + fw
s.sendall(b'p' + (len(first) + 4).to_bytes(4, "big") + first)
ty, body = read_msg(s)
if ty == b'R':
    sf4 = body[4:].decode()
    f4 = full_client_final(fw, sf4, "bootpw")
    s.sendall(b'p' + (len(f4) + 4).to_bytes(4, "big") + f4)
    types = []
    err = None
    for _ in range(8):
        ty, body = read_msg(s)
        types.append(ty.decode())
        if ty == b'E':
            err = err_fields(body)
            break
        if ty == b'Z':
            break
    wire["saslprep_confusable"] = dict(types=types, error=err)
else:
    wire["saslprep_confusable"] = dict(ty=ty.decode())
s.close()
# 5. cleartext downgrade: answer AuthenticationSASL with plain password msg
s = socket.create_connection(("127.0.0.1", 21852), timeout=10)
startup(s, "esuyo")
ty, body = read_msg(s)
cf = b"n,,n=esuyo,r=rawnonce7x"
first = b"SCRAM-SHA-256\0" + len(cf).to_bytes(4, "big") + cf
s.sendall(b'p' + (len(first) + 4).to_bytes(4, "big") + first)
ty, body = read_msg(s)
plain = b"bootpw\0"
s.sendall(b'p' + (len(plain) + 4).to_bytes(4, "big") + plain)
try:
    ty, body = read_msg(s)
    wire["cleartext_downgrade"] = dict(ty=ty.decode(),
                                       error=err_fields(body) if ty == b'E' else None)
except Exception as e:
    wire["cleartext_downgrade"] = dict(ty="closed", error=str(e))
s.close()
print("WIRE", json.dumps(wire, indent=1), flush=True)

R.save(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe7.json"))
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "probe7-wire.json"), "w") as f:
    json.dump(wire, f, indent=1)
