#!/usr/bin/env python3
"""R8: real-client SASLprep (psql/libpq + pgjdbc) against ES SCRAM.
Server-side parity target = PostgreSQL SCRAM: unicode normalization
(NFC/NFD equivalence) and SASLprep mapping (fullwidth -> ascii)."""
import os, subprocess, unicodedata
import psycopg

PORT = 21852
PSQL = os.path.expanduser("~/bench/tools/pgclient/usr/lib/postgresql/18/bin/psql")
LIB = os.path.expanduser("~/bench/tools/pgclient/usr/lib/x86_64-linux-gnu")
JAVA = os.path.expanduser("~/bench/tools/jre21/bin/java")
JAR = os.path.expanduser("~/bench/tools/postgresql-42.7.4.jar")

def sup():
    return psycopg.connect(f"host=127.0.0.1 port={PORT} user=esuyo password=bootpw dbname=esuyo connect_timeout=5", autocommit=True)

def run(c, sql):
    try:
        cur = c.cursor(); cur.execute(sql)
        if cur.description:
            return ("ok", [tuple(str(x) for x in r) for r in cur.fetchall()])
        return ("ok", cur.statusmessage or "")
    except Exception as e:
        return ("err", getattr(e, "sqlstate", None) or type(e).__name__, str(e).split("\n")[0][:140])

def psql_login(user, pw):
    env = dict(os.environ)
    env["PGPASSWORD"] = pw
    env["LD_LIBRARY_PATH"] = LIB + ":" + env.get("LD_LIBRARY_PATH", "")
    p = subprocess.run([PSQL, "-h", "127.0.0.1", "-p", str(PORT), "-U", user, "-d", "esuyo",
                        "-c", "SELECT 1", "-v", "ON_ERROR_STOP=1", "-At"],
                       capture_output=True, text=True, timeout=30, env=env)
    return ("ok" if p.returncode == 0 else "err", (p.stdout + p.stderr).strip()[:160])

def psycopg_login(user, pw):
    try:
        c = psycopg.connect(f"host=127.0.0.1 port={PORT} user={user} password={pw} dbname=esuyo connect_timeout=5", autocommit=True)
        cur = c.cursor(); cur.execute("SELECT 1"); cur.fetchall(); c.close()
        return ("ok", "")
    except Exception as e:
        return ("err", str(e).split("\n")[0][:140])

JDBC_SRC = """
import java.sql.*;
public class JdbcReal {
  public static void main(String[] a) throws Exception {
    String url = "jdbc:postgresql://127.0.0.1:21852/esuyo";
    try (Connection c = DriverManager.getConnection(url, a[0], a[1])) {
      Statement s = c.createStatement();
      ResultSet r = s.executeQuery("SELECT 1");
      System.out.println(r.next() ? "OK" : "EMPTY");
    }
  }
}
"""
def jdbc_login(user, pw):
    d = os.path.expanduser("~/bench/wt-fix-roles7-srv/run8/jdbc")
    os.makedirs(d, exist_ok=True)
    src = os.path.join(d, "JdbcReal.java")
    with open(src, "w") as f: f.write(JDBC_SRC)
    javac = JAVA.replace("/jre21/bin/java", "/jdk21/bin/javac")
    if not os.path.exists(javac):
        return ("skip", "no javac")
    subprocess.run([javac, "-cp", JAR, src], check=True, capture_output=True, timeout=120)
    p = subprocess.run([JAVA, "-cp", JAR + ":" + d, "JdbcReal", user, pw],
                       capture_output=True, text=True, timeout=60)
    return ("ok" if "OK" in p.stdout else "err", (p.stdout + p.stderr).strip()[:200])

c = sup()
nfc = unicodedata.normalize("NFC", "pässwörd12!A")
nfd = unicodedata.normalize("NFD", "pässwörd12!A")
run(c, "DROP ROLE IF EXISTS sasl1"); run(c, "DROP ROLE IF EXISTS sasl2")
print("create sasl1 (NFC pw):", run(c, f"CREATE ROLE sasl1 LOGIN PASSWORD '{nfc}'"), flush=True)
print("create sasl2 (ascii pw):", run(c, "CREATE ROLE sasl2 LOGIN PASSWORD 'Pass12345678!x'"), flush=True)
c.close()

fullwidth = "Ｐａｓｓ１２３４５６７８！ｘ"  # maps to Pass12345678!x under SASLprep/NFKC
for label, user, pw in [
    ("psql sasl1 NFC", "sasl1", nfc),
    ("psql sasl1 NFD", "sasl1", nfd),
    ("psql sasl2 fullwidth", "sasl2", fullwidth),
    ("psql sasl2 ascii wrong", "sasl2", "Pass12345678!y"),
]:
    print(label, psql_login(user, pw), flush=True)
for label, user, pw in [
    ("psycopg sasl1 NFD", "sasl1", nfd),
    ("psycopg sasl2 fullwidth", "sasl2", fullwidth),
]:
    print(label, psycopg_login(user, pw), flush=True)
for label, user, pw in [
    ("pgjdbc sasl1 NFD", "sasl1", nfd),
    ("pgjdbc sasl1 NFC", "sasl1", nfc),
    ("pgjdbc sasl2 fullwidth", "sasl2", fullwidth),
]:
    print(label, jdbc_login(user, pw), flush=True)
print("SASL DONE")
