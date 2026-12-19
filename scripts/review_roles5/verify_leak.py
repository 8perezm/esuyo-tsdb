import json, util
d = json.load(open(util.os.path.join(util.ROOT, "run/colbypass5.json")))
msg = ""
for r in d:
    for side in ("pg", "es"):
        for part in r[side]:
            if isinstance(part, str) and "cb_" in part:
                msg = part
                break
s = msg.split("cb_")[1].split()[0]
t, role = "cb_" + s, "cbr_" + s
print("table", t, "role", role)
es = util.esconn(role, "pw")
pg = util.pgconn(role, "pw")
for sql in [
    f"SELECT a, (SELECT b FROM {t} LIMIT 1) AS hidden FROM {t}",
    f"SELECT a FROM {t} WHERE a IN (SELECT a FROM {t} WHERE b = 'x')",
    f"SELECT a FROM {t} WHERE a IN (SELECT a FROM {t} WHERE b = 'y')",
]:
    print("SQL", sql)
    for name, c in (("PG", pg), ("ES", es)):
        try:
            print("  ", name, c.execute(sql).fetchall())
        except Exception as e:
            print("  ", name, "ERR", str(e).splitlines()[0][:100])
