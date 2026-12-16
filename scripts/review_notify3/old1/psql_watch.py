"""psql \watch displays async NOTIFY? and psycopg hang probe."""
import os, sys, subprocess, time, traceback
sys.path.insert(0, os.path.dirname(__file__))
from rn_common import result, ESUYO_PORT
T = int(os.environ.get("RN_PORT", ESUYO_PORT))
HOME = os.path.expanduser("~")
PGBIN = f"{HOME}/bench/tools/pgclient/usr/lib/postgresql/18/bin"
LIBPQ = f"{HOME}/bench/tools/libpq/usr/lib/x86_64-linux-gnu:{HOME}/bench/tools/pgserver/usr/lib/x86_64-linux-gnu"
ENV = dict(os.environ, LD_LIBRARY_PATH=LIBPQ,
           PYTHONPATH=f"{HOME}/bench/pyclient:{HOME}/bench/tools/pylib")


def notify(payload):
    subprocess.run([f"{PGBIN}/psql", "-h", "127.0.0.1", "-p", str(T), "-U", "esuyo",
                    "-d", "esuyo", "-X", "-q", "-c", f"NOTIFY clch, '{payload}'"],
                   env=ENV, capture_output=True, timeout=10)


def t_watch(port=T, user="esuyo", db="esuyo", tag="esuyo"):
    proc = subprocess.Popen([f"{PGBIN}/psql", "-h", "127.0.0.1", "-p", str(port),
                             "-U", user, "-d", db, "-X", "-q"],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, text=True, env=ENV, bufsize=1)
    proc.stdin.write("LISTEN clch;\n"); proc.stdin.flush()
    time.sleep(0.3)
    proc.stdin.write("\\watch 0.2\n"); proc.stdin.flush()
    time.sleep(0.5)
    notify("watch-msg")
    time.sleep(1.5)
    proc.stdin.write("\\q\n"); proc.stdin.flush()
    try:
        out, err = proc.communicate(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill(); out, err = proc.communicate()
    result(f"{tag}: psql \\watch shows async NOTIFY", "watch-msg" in out,
           "payload in output", f"out={out[:300]!r} err={err[:100]!r}", "MEDIUM")


def t_psycopg():
    import psycopg
    print("  psycopg: connecting", flush=True)
    c = psycopg.connect(f"host=127.0.0.1 port={T} dbname=esuyo user=esuyo", autocommit=True)
    print("  psycopg: LISTEN", flush=True)
    c.execute("LISTEN clch")
    print("  psycopg: notifying", flush=True)
    notify("psycopg-msg")
    time.sleep(0.3)
    print("  psycopg: SELECT 1 poll", flush=True)
    c.execute("SELECT 1")
    print("  psycopg: notifies", flush=True)
    seen = [(n.channel, n.payload) for n in c.notifies(timeout=1.0, stop_after=1)]
    result("psycopg3 notifies()", ("clch", "psycopg-msg") in seen, "delivered", seen, "MEDIUM")
    c.close()
    print("  psycopg: done", flush=True)


if __name__ == "__main__":
    which = sys.argv[1] if len(sys.argv) > 1 else "watch"
    if which == "watch":
        t_watch()
    elif which == "watch-pg":
        t_watch(PG := int(os.environ.get("RN_PG18_PORT", "19821")), "postgres", "postgres", "pg18")
    else:
        t_psycopg()
