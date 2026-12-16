"""Real-client LISTEN/NOTIFY checks (run one test per process, with timeout)."""
import os
import sys
import subprocess
import time
import traceback
sys.path.insert(0, os.path.dirname(__file__))
from rn_common import conn, sql, result, ESUYO_PORT

T = int(os.environ.get("RN_PORT", ESUYO_PORT))
HOME = os.path.expanduser("~")
PGBIN = f"{HOME}/bench/tools/pgclient/usr/lib/postgresql/18/bin"
LIBPQ = f"{HOME}/bench/tools/libpq/usr/lib/x86_64-linux-gnu:{HOME}/bench/tools/pgserver/usr/lib/x86_64-linux-gnu"
ENV = dict(os.environ, LD_LIBRARY_PATH=LIBPQ,
           PYTHONPATH=f"{HOME}/bench/pyclient:{HOME}/bench/tools/pylib",
           RN_PORT=str(T))


def notify_via_psql(payload="msg", channel="clch"):
    p = subprocess.run([f"{PGBIN}/psql", "-h", "127.0.0.1", "-p", str(T),
                        "-U", "esuyo", "-d", "esuyo", "-X", "-q", "-c",
                        f"NOTIFY {channel}, '{payload}'"],
                       env=ENV, capture_output=True, text=True, timeout=10)
    return p.returncode


def t_psql_async():
    proc = subprocess.Popen([f"{PGBIN}/psql", "-h", "127.0.0.1", "-p", str(T),
                             "-U", "esuyo", "-d", "esuyo", "-X", "-q", "-a"],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, env=ENV)
    proc.stdin.write("LISTEN clch;\n"); proc.stdin.flush()
    time.sleep(0.4)
    rc = notify_via_psql("psql-msg")
    time.sleep(0.5)
    proc.stdin.write("\\q\n"); proc.stdin.flush()
    try:
        out, err = proc.communicate(timeout=8)
    except subprocess.TimeoutExpired:
        proc.kill(); out, err = proc.communicate()
    result("psql async notification displayed", "psql-msg" in out,
           "payload in output", f"rc={rc}, out={out[:200]!r}", "MEDIUM")


def t_psycopg():
    import psycopg
    c = psycopg.connect(f"host=127.0.0.1 port={T} dbname=esuyo user=esuyo", autocommit=True)
    c.execute("LISTEN clch")
    notify_via_psql("psycopg-msg")
    time.sleep(0.3)
    c.execute("SELECT 1")  # poll for incoming data
    seen = [(n.channel, n.payload) for n in c.notifies()]
    result("psycopg3 notifies()", ("clch", "psycopg-msg") in seen,
           "notify delivered", seen, "MEDIUM")
    c.close()


def t_asyncpg():
    import asyncio, asyncpg

    async def run():
        seen = []
        async def handler(connection, pid, channel, payload):
            seen.append((channel, payload))
        c = await asyncpg.connect(host="127.0.0.1", port=T, user="esuyo", database="esuyo")
        await c.add_listener("clch", handler)
        await asyncio.sleep(0.2)
        notify_via_psql("asyncpg-msg")
        for _ in range(30):
            await asyncio.sleep(0.1)
            if seen:
                break
        await c.remove_listener("clch", handler)
        await c.close()
        return seen
    seen = asyncio.run(asyncio.wait_for(run(), timeout=12))
    result("asyncpg add_listener", ("clch", "asyncpg-msg") in seen,
           "notify delivered", seen, "MEDIUM")


def t_sqlalchemy():
    from sqlalchemy import create_engine, text
    eng = create_engine(f"postgresql+psycopg://esuyo@127.0.0.1:{T}/esuyo")
    with eng.connect() as c:
        v = c.execute(text("SELECT 1")).scalar()
    result("SQLAlchemy connect/query", v == 1, "1", v, "INFO")
    eng.dispose()


TESTS = {"psql": t_psql_async, "psycopg": t_psycopg, "asyncpg": t_asyncpg,
         "sqlalchemy": t_sqlalchemy}

if __name__ == "__main__":
    name = sys.argv[1] if len(sys.argv) > 1 else "all"
    if name == "all":
        names = list(TESTS)
    else:
        names = [name]
    for n in names:
        print(f"=== {n} ===", flush=True)
        try:
            TESTS[n]()
        except Exception:
            traceback.print_exc()
    print(f"=== DONE clients {name} ===", flush=True)
