"""Quick connectivity + world-setup smoke test."""
import util

print("PG super:", util.outcome(lambda: util.pgconn().execute("select 1").fetchall()))
print("ES super:", util.outcome(lambda: util.esconn().execute("select 1").fetchall()))

try:
    util.fresh_world_pg()
    print("PG world OK")
except Exception as e:
    print("PG world FAIL", repr(e))
try:
    util.fresh_world_es()
    print("ES world OK")
except Exception as e:
    print("ES world FAIL", repr(e))

for user in ["own_r", "mem_r", "plain_r", "super_r"]:
    try:
        c = util.esconn(user, "pw")
        print("ES login", user, c.execute("select current_user").fetchone())
    except Exception as e:
        print("ES login FAIL", user, repr(e))
