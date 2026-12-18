#!/usr/bin/env python3
"""Raw SCRAM client check against a given server (port/user/password/db)."""
import socket, hashlib, hmac, base64, sys

port, user, pw, db = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]

def read_msg(sock):
    head = b""
    while len(head) < 5:
        c = sock.recv(5 - len(head))
        if not c: raise ConnectionError("eof")
        head += c
    ln = int.from_bytes(head[1:5], "big")
    body = b""
    while len(body) < ln - 4:
        c = sock.recv(ln - 4 - len(body))
        if not c: raise ConnectionError("eof")
        body += c
    return head[0:1], body

s = socket.create_connection(("127.0.0.1", port), timeout=10)
payload = (196608).to_bytes(4, "big") + b"user\0" + user.encode() + b"\0database\0" + db.encode() + b"\0\0"
s.sendall((len(payload) + 4).to_bytes(4, "big") + payload)
ty, body = read_msg(s)
print("auth req:", ty, int.from_bytes(body[:4], "big") if ty == b'R' else body[:80])
cf_bare = f"n={user},r=rawnonce7x".encode()
first = b"SCRAM-SHA-256\0" + len(b"n,," + cf_bare).to_bytes(4, "big") + b"n,," + cf_bare
s.sendall(b'p' + (len(first) + 4).to_bytes(4, "big") + first)
ty, body = read_msg(s)
print("server-first ty:", ty)
sf = body[4:].decode() if ty == b'R' else body[:120]
print("server-first:", sf)
parts = dict(kv.split("=", 1) for kv in sf.split(","))
nonce = parts["r"]; salt = base64.b64decode(parts["s"]); iters = int(parts["i"])
salted = hashlib.pbkdf2_hmac("sha256", pw.encode(), salt, iters)
ckey = hmac.new(salted, b"Client Key", hashlib.sha256).digest()
skey = hashlib.sha256(ckey).digest()
without = f"c=biws,r={nonce}".encode()
auth_msg = cf_bare + b"," + sf.encode() + b"," + without
csig = hmac.new(skey, auth_msg, hashlib.sha256).digest()
proof = bytes(a ^ b for a, b in zip(ckey, csig))
final = without + b",p=" + base64.b64encode(proof)
print("client-final:", final.decode())
s.sendall(b'p' + (len(final) + 4).to_bytes(4, "big") + final)
ty, body = read_msg(s)
print("result ty:", ty, body[:200])
s.close()
