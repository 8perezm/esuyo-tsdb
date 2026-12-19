#!/usr/bin/env python3
"""Real-client SASLprep login (psql/libpq, psycopg, pgjdbc) + crafted
verifier storm against ES SCRAM on port 22101. Server must stay responsive."""
import base64, os, subprocess, threading, time, unicodedata
import psycopg

PORT = 22101
PW9 = "Role9!Passw0rd1"
BOOT = "bootpw"
PSQL = os.path.expanduser("~/bench/tools/pgclient/usr/lib/postgresql/18/bin/psql")
LIB = os.path.expanduser("~/bench/tools/libpq/usr/lib/x86_64-linux-gnu")
JAVA = os.path.expanduser("~/bench/tools/jre21/bin/java")
JAVAC = os.path.expanduser("~/bench/tools/jdk21/bin/javac")
JAR = os.path.expanduser("~/bench/tools/postgresql-42.7.4.jar")
D = os.path.expanduser("~/bench/wt-review-roles8-srv/run9/clients")


def sup():
    return psycopg.connect("host=127.0.0.1 port=%d user=esuyo password=%s dbname=esuyo connect_timeout=5" % (PORT, BOOT), autocommit=True)


def run(c, sql):
    try:
        cur = c.cursor(); cur.execute(sql)
        if cur.description:
            return ("ok", [tuple(str(x) for x in r) for r in cur.fetchall()[:10]])
        return ("ok", cur.statusmessage or "")
    except Exception as e:
        return ("err", getattr(e, "sqlstate", None) or type(e).__name__, str(e).split("\n")[0][:140])


def psql_login(user, pw):
    env = dict(os.environ); env["PGPASSWORD"] = pw
    env["LD_LIBRARY_PATH"] = LIB + ":" + env.get("LD_LIBRARY_PATH", "")
    p = subprocess.run([PSQL, "-h", "127.0.0.1", "-p", str(PORT), "-U", user, "-d", "esuyo",
                        "-c", "SELECT 1", "-v", "ON_ERROR_STOP=1", "-At"],
                       capture_output=True, text=True, timeout=30, env=env)
    return ("ok" if p.returncode == 0 else "err", (p.stdout + p.stderr).strip()[:160])


def psycopg_login(user, pw):
    try:
        c = psycopg.connect("host=127.0.0.1 port=%d user=%s password=%s dbname=esuyo connect_timeout=5" % (PORT, user, pw), autocommit=True)
        c.execute("SELECT 1").fetchall(); c.close()
        return ("ok", "")
    except Exception as e:
        return ("err", str(e).split("\n")[0][:130])


JDBC_SRC = """
import java.sql.*;
public class Jdbc9 {
  public static void main(String[] a) throws Exception {
    String url = "jdbc:postgresql://127.0.0.1:%d/esuyo";
    try (Connection c = DriverManager.getConnection(url, a[0], a[1])) {
      Statement s = c.createStatement();
      ResultSet r = s.executeQuery("SELECT 1");
      System.out.println(r.next() ? "OK" : "EMPTY");
    }
  }
}
""" % PORT


def jdbc_login(user, pw):
    os.makedirs(D, exist_ok=True)
    src = D + "/Jdbc9.java"
    open(src, "w").write(JDBC_SRC)
    jc = subprocess.run([JAVAC, "-cp", JAR, src], capture_output=True, text=True, timeout=120)
    if jc.returncode != 0:
        return ("skip", jc.stderr[:120])
    p = subprocess.run([JAVA, "-cp", JAR + ":" + D, "Jdbc9", user, pw],
                       capture_output=True, text=True, timeout=60)
    return ("ok" if "OK" in p.stdout else "err", (p.stdout + p.stderr).strip()[:180])


def attempt_login(user, pw, timeout=6):
    out = {}
    def go():
        t0 = time.time()
        try:
            c = psycopg.connect("host=127.0.0.1 port=%d user=%s password=%s dbname=esuyo connect_timeout=3" % (PORT, user, pw), autocommit=True)
            c.execute("SELECT 1").fetchall(); c.close()
            out["r"] = ("ok-connected", round(time.time() - t0, 2))
        except Exception as e:
            out["r"] = ("err", round(time.time() - t0, 2), getattr(e, "sqlstate", None) or type(e).__name__)
    th = threading.Thread(target=go, daemon=True); th.start(); th.join(timeout)
    if th.is_alive():
        return ("client-timeout", timeout)
    return out.get("r", ("no-result", timeout))


def responsive():
    t0 = time.time()
    try:
        c = sup(); c.execute("SELECT 1").fetchall(); c.close()
        return round(time.time() - t0, 2)
    except Exception as e:
        return "UNRESPONSIVE " + str(e)[:100]


def main():
    c = sup()
    nfc = unicodedata.normalize("NFC", "pässwörd12!A")
    nfd = unicodedata.normalize("NFD", "pässwörd12!A")
    full = "Ｐａｓｓ１２３４５６７８！ｘ"
    for role in ("sasl9a", "sasl9b"):
        run(c, "DROP ROLE IF EXISTS " + role)
    print("create_nfc", run(c, "CREATE ROLE sasl9a LOGIN PASSWORD '%s'" % nfc), flush=True)
    print("create_ascii", run(c, "CREATE ROLE sasl9b LOGIN PASSWORD 'Pass12345678!x'"), flush=True)
    for label, fn, user, pw in [
        ("psql_nfc", psql_login, "sasl9a", nfc), ("psql_nfd", psql_login, "sasl9a", nfd),
        ("psql_fullwidth", psql_login, "sasl9b", full),
        ("psql_wrong", psql_login, "sasl9b", "Pass12345678!y"),
        ("psycopg_nfd", psycopg_login, "sasl9a", nfd),
        ("psycopg_fullwidth", psycopg_login, "sasl9b", full),
        ("jdbc_nfd", jdbc_login, "sasl9a", nfd), ("jdbc_nfc", jdbc_login, "sasl9a", nfc),
        ("jdbc_fullwidth", jdbc_login, "sasl9b", full),
    ]:
        print("LOGIN", label, fn(user, pw), flush=True)

    # crafted verifier storm
    salt16 = base64.b64encode(b"salt1234salt1234").decode()
    key32 = base64.b64encode(b"k" * 32).decode()
    hugesalt = base64.b64encode(os.urandom(1 << 20)).decode()
    cases = [
        ("iter0", "SCRAM-SHA-256$0:%s$%s:%s" % (salt16, key32, key32)),
        ("iter1", "SCRAM-SHA-256$1:%s$%s:%s" % (salt16, key32, key32)),
        ("iter4096", "SCRAM-SHA-256$4096:%s$%s:%s" % (salt16, key32, key32)),
        ("badb64salt", "SCRAM-SHA-256$4096:!!!notb64!!!$%s:%s" % (key32, key32)),
        ("badb64key", "SCRAM-SHA-256$4096:%s$@@@:%s" % (salt16, key32)),
        ("hugesalt", "SCRAM-SHA-256$4096:%s$%s:%s" % (hugesalt, key32, key32)),
        ("shortkey", "SCRAM-SHA-256$4096:%s$AAAA:AAAA" % salt16),
        ("iterhuge", "SCRAM-SHA-256$4294967295:%s$%s:%s" % (salt16, key32, key32)),
    ]
    for name, ver in cases:
        role = "storm9_" + name
        run(c, "DROP ROLE IF EXISTS " + role)
        cr = run(c, "CREATE ROLE %s LOGIN PASSWORD '%s'" % (role, ver))
        print("STORM", name, "create", cr, flush=True)
        if cr[0] == "ok":
            print("STORM", name, "login", attempt_login(role, "Whatever1!Passw0rd"),
                  "responsive", responsive(), flush=True)
        else:
            print("STORM", name, "login skipped responsive", responsive(), flush=True)
    c.close()
    print("SASL_STORM_DONE", flush=True)


if __name__ == "__main__":
    main()
