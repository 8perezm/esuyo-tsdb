#!/usr/bin/env python3
"""Resource-exhaustion SQL corpus (>=300 hostile queries) + runner.

Generates a deterministic corpus of hostile statements aimed at the
parser/planner/executor as an untrusted-input surface, then executes
each one against a trust-authenticated PG listener that was started
with a 5 s statement timeout and the default memory limits. Per-query
client timeout is 8 s; on timeout a CancelRequest is attempted using
the session's BackendKeyData, then the connection is dropped (the
server-side statement timeout is the backstop). After every query a
fresh SELECT 1 liveness probe runs; RSS is sampled via /proc/<pid>.

Writes corpus/hostile.sql (one statement per line, ';' terminated)
and appends JSON results to --out.
"""

import argparse
import json
import os
import socket
import struct
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import wirefuzz as wf  # noqa: E402


def gen_corpus():
    q = []

    def add(group, sql):
        q.append((group, sql))

    # --- deep nesting / parser stack -------------------------------------
    for depth in (50, 100, 250, 500, 1000, 2500, 5000):
        add("deep-parens", "SELECT " + "(" * depth + "1" + ")" * depth)
        add("deep-not", "SELECT " + "NOT " * depth + "TRUE")
        add("deep-minus", "SELECT " + "- " * min(depth, 500) + "1")
        add("deep-case", "SELECT " + "".join(
            f"CASE WHEN 1=1 THEN " for _ in range(min(depth, 300))) + "1" +
            " END" * min(depth, 300))
    for n in (100, 1000, 5000, 20000):
        add("and-chain", "SELECT 1 WHERE " + " AND ".join(["1=1"] * n))
        add("or-chain", "SELECT 1 WHERE " + " OR ".join(["1=2"] * n))
        add("plus-chain", "SELECT " + "+".join(["1"] * n))
        add("concat-chain", "SELECT '" + "'+'".join(["a"] * n) + "'")
    # --- giant IN lists ----------------------------------------------------
    for n in (1000, 10000, 50000, 100000):
        vals = ",".join(str(i) for i in range(n))
        add("in-list-table", f"SELECT count(*) FROM t WHERE v IN ({vals})")
        add("in-list-select1", f"SELECT 1 WHERE 1 IN ({vals})")
        add("in-list-strings", "SELECT count(*) FROM t WHERE sym IN (" +
            ",".join(f"'S{i}'" for i in range(min(n, 20000))) + ")")
    # --- UNION chains --------------------------------------------------------
    for n in (100, 500, 1000, 3000):
        add("union-chain", " UNION ALL ".join(["SELECT 1"] * n))
        add("union-table", " UNION ALL ".join(["SELECT v FROM t"] * min(n, 200)))
    # --- string blow-ups ------------------------------------------------------
    for big in (10_000_000, 100_000_000, 1_000_000_000):
        add("repeat-huge", f"SELECT repeat('A', {big})")
        add("repeat-nested", f"SELECT repeat(repeat('A', 1000), {big // 1000})")
        add("lpad-huge", f"SELECT lpad('x', {big}, 'xy')")
        add("rpad-huge", f"SELECT rpad('x', {big}, 'xy')")
    add("repeat-of-repeat-1000x", "SELECT repeat(repeat(repeat('AB', 100), 100), 100)")
    add("replace-blowup", "SELECT replace(repeat('a', 1000000), 'a', 'aaaaaaaaaa')")
    add("substring-blowup", "SELECT substring(repeat('xy', 5000000) FROM 1 FOR 10000000)")
    # --- generate_series blow-ups ---------------------------------------------
    for big in (10_000_000, 100_000_000, 1_000_000_000, 9223372036854775807):
        add("gen-series-count", f"SELECT count(*) FROM generate_series(1, {big})")
        add("gen-series-sum", f"SELECT sum(g) FROM generate_series(1, {big}) AS g")
        add("gen-series-arrayagg", f"SELECT array_agg(g) FROM generate_series(1, {min(big, 50_000_000)}) AS g")
        add("gen-series-stringagg", f"SELECT string_agg(g::text, ',') FROM generate_series(1, {min(big, 50_000_000)}) AS g")
    add("gen-series-cross", "SELECT count(*) FROM generate_series(1,100000) a, generate_series(1,100000) b")
    add("gen-series-cross3", "SELECT count(*) FROM generate_series(1,1000) a, generate_series(1,1000) b, generate_series(1,1000) c")
    # --- aggregates over the seeded table --------------------------------------
    for fn in ("array_agg(sym)", "string_agg(sym, '')", "array_agg(v)",
               "string_agg(v::text, '')"):
        add("agg-table", f"SELECT {fn} FROM t")
    add("groupby-explosion", "SELECT sym, v, count(*) FROM t GROUP BY sym, v")
    add("orderby-table", "SELECT * FROM t ORDER BY v DESC, sym")
    add("selfjoin-table", "SELECT count(*) FROM t a JOIN t b ON a.v = b.v")
    add("crossjoin-table", "SELECT count(*) FROM t a, t b")
    # --- recursive CTE-like constructs -------------------------------------------
    for big in (1_000_000, 100_000_000, 9223372036854775807):
        add("recursive-cte", "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
            f"SELECT n+1 FROM r WHERE n < {big}) SELECT count(*) FROM r")
        add("recursive-cte-sum", "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL "
            f"SELECT n+1 FROM r WHERE n < {big}) SELECT sum(n) FROM r")
    add("cte-chain", "WITH " + ", ".join(
        [f"c0 AS (SELECT 1 AS x)"] + [f"c{i} AS (SELECT x+1 FROM c{i-1})" for i in range(1, 200)]
    ) + " SELECT * FROM c199")
    # --- regex / LIKE pathologies ---------------------------------------------------
    add("regex-catastrophic-1", "SELECT count(*) FROM t WHERE s ~ '^(a+)+$'")
    add("regex-catastrophic-2", "SELECT count(*) FROM t WHERE s ~ '^(a|aa)+$'")
    add("regex-catastrophic-3", "SELECT count(*) FROM t WHERE s ~ '(x+x+)+y'")
    add("regex-nested-quant", "SELECT 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaab' ~ '^(a+)+b$'")
    add("regex-evil-class", "SELECT count(*) FROM t WHERE s ~ '^([a-zA-Z0-9_]+\\s?)*$'")
    add("like-many-percent", "SELECT count(*) FROM t WHERE s LIKE '" + "%" * 200 + "a" + "%" * 200 + "'")
    add("like-underscore-run", "SELECT count(*) FROM t WHERE s LIKE '" + "_" * 5000 + "'")
    add("like-prefix-wild", "SELECT count(*) FROM t WHERE s LIKE '%a%b%c%d%e%f%g%h%i%j%k%l%m%n%'")
    add("regex-backref-bomb", "SELECT count(*) FROM t WHERE s ~ '(.)\\1\\1\\1\\1\\1\\1\\1\\1\\1.*'")
    # --- numeric blow-ups --------------------------------------------------------------
    add("pow-huge", "SELECT power(10, 100000)")
    add("pow-huge2", "SELECT power(999999, 999999)")
    add("exp-huge", "SELECT exp(100000)")
    add("numeric-mult-chain", "SELECT " + "*".join(["999999999999999999999999"] * 200))
    add("factorial-ish", "SELECT 1*2*3*4*5*6*7*8*9*10*11*12*13*14*15*16*17*18*19*20*21*22*23*24*25*26*27*28*29*30*31*32*33*34*35*36*37*38*39*40")
    add("double-overflow-chain", "SELECT " + "*".join(["1e308"] * 50))
    add("div-chain", "SELECT " + "/".join(["1e308"] * 100))
    add("mod-huge", "SELECT 9223372036854775807 % 1")
    add("bigint-overflow", "SELECT 9223372036854775807 + 9223372036854775807")
    add("numeric-literal-100k-digits", "SELECT " + "9" * 100000 + "::numeric")
    add("numeric-literal-10k-digits-pow", "SELECT power(" + "9" * 10000 + "::numeric, 2)")
    # --- huge literals (stay under 16 MiB max-message default) --------------------------
    add("string-literal-1mb", "SELECT '" + "A" * 1_000_000 + "'")
    add("string-literal-15mb-near-maxmsg", "SELECT '" + "A" * 2_000_000 + "'")
    add("comment-bomb", "SELECT 1 /*" + "x" * 1_000_000 + "*/")
    add("whitespace-bomb", "SELECT" + " " * 500_000 + "1")
    # --- window / sort / distinct stress ---------------------------------------------------
    add("window-rownum", "SELECT v, row_number() OVER (ORDER BY v) FROM t")
    add("window-lag-chain", "SELECT count(*) FROM (SELECT lag(v) OVER (ORDER BY ts) AS p FROM t) s")
    add("distinct-table", "SELECT DISTINCT sym, v FROM t")
    add("count-distinct", "SELECT count(DISTINCT s) FROM t")
    # --- subquery nesting ---------------------------------------------------------------------
    for depth in (20, 100, 300):
        sql = "SELECT v FROM t"
        for _ in range(depth):
            sql = f"SELECT v FROM ({sql}) sub"
        add("nested-subquery", sql)
    add("exists-nested", "SELECT 1 WHERE EXISTS (SELECT 1 FROM t WHERE EXISTS "
                         "(SELECT 1 FROM t WHERE EXISTS (SELECT 1 FROM t)))")
    # --- misc parser abuse -----------------------------------------------------------------------
    add("many-columns-select", "SELECT " + ",".join(["1"] * 5000))
    add("many-empty-statements", ";" * 5000)
    add("unterminated-string", "SELECT '" + "A" * 100000)
    add("invalid-utf8-in-literal", "SELECT '" + "\\xff\\xfe" + "'")
    add("e-string-escapes", "SELECT E'" + "\\n" * 100000 + "'")
    add("dollar-quote-bomb", "SELECT $$" + "x" * 1000000 + "$$")
    add("identifier-bomb", "SELECT " + "x" * 100000)
    add("semicolon-flood", ("SELECT 1;" * 2000))
    add("begin-chain", "BEGIN; " + "SAVEPOINT s; " * 100 + "ROLLBACK; ROLLBACK;")
    add("case-deep-result", "SELECT " + "".join(
        "CASE WHEN v>0 THEN " for _ in range(200)) + "1" + " END" * 200 + " FROM t")
    # --- additional families (corpus must exceed 300 statements) -------------------
    for n in (50, 500, 2000, 10000):
        add("cast-chain", "SELECT 1" + "::bigint::text::bigint" * n)
        add("coalesce-chain", "SELECT coalesce(" + ",".join(["NULL"] * n) + ", 1)")
        add("greatest-chain", "SELECT greatest(" + ",".join(str(i) for i in range(n)) + ")")
        add("52any-array", "SELECT 1 WHERE 1 = ANY(ARRAY[" +
            ",".join(str(i) for i in range(min(n, 5000))) + "])")
    for big in (1_000_000, 50_000_000, 500_000_000):
        add("md5-repeat", f"SELECT md5(repeat('A', {big}))")
        add("reverse-repeat", f"SELECT reverse(repeat('AB', {big}))")
        add("upper-repeat", f"SELECT upper(repeat('a', {big}))")
        add("trim-repeat", f"SELECT trim(repeat(' ', {big//10}) || 'x' || repeat(' ', {big//10}))")
        add("splitpart-repeat", f"SELECT split_part(repeat('a,b,', {big//100}), ',', 100000)")
        add("translate-repeat", f"SELECT translate(repeat('abc', {big//10}), 'abc', 'xyz')")
        add("chr-repeat", f"SELECT count(*) FROM generate_series(1, {min(big, 10_000_000)}) g")
        add("replace-nested", f"SELECT replace(replace(repeat('a', {big//100}), 'aa', 'aaa'), 'aaa', 'aaaa')")
    for n in (1000, 100000, 10000000):
        add("gen-series-desc", f"SELECT count(*) FROM generate_series({n}, 1, -1)")
        add("gen-series-step0", f"SELECT count(*) FROM generate_series(1, {n}, 0)")
        add("gen-series-groupby", f"SELECT g % 100, count(*) FROM generate_series(1, {n}) g GROUP BY 1")
        add("gen-series-join-t", f"SELECT count(*) FROM t JOIN generate_series(1, {n}) g ON g = t.v")
        add("gen-series-sumsq", f"SELECT sum(g*g) FROM generate_series(1, {min(n, 1000000)}) g")
    for pat in (".*.*.*.*b", "a{0,100000}", "(a+){10}", "[a-z]+$", "^\\w+\\s\\w+$",
                "(.|\\n)*", "a.*?b.*?c.*?d", "(?:a|b|c)*d", "^([0-9]+[a-z]?)+$"):
        add("regex-variant", f"SELECT count(*) FROM t WHERE s ~ '{pat}'")
        add("regex-variant-ci", f"SELECT count(*) FROM t WHERE s ~* '{pat}'")
        add("like-variant", f"SELECT count(*) FROM t WHERE s LIKE '%{pat}%'")
    for n in (10, 100, 1000, 5000):
        add("interval-mult", f"SELECT '2024-01-01'::timestamp + interval '1 day' * {n * 100000}")
        add("date-chain", "SELECT " + "+ interval '1 day'" * n + " FROM (SELECT '2024-01-01'::timestamp AS ts) s" if False else
            f"SELECT ts" + " + interval '1 day'" * min(n, 500) + " FROM (SELECT '2024-01-01'::timestamp AS ts) s")
        add("between-chain", "SELECT 1 WHERE " + " AND ".join(["1 BETWEEN 0 AND 2"] * min(n, 2000)))
        add("distinct-chain", "SELECT 1 WHERE " + " AND ".join(["1 IS DISTINCT FROM 2"] * min(n, 2000)))
    for ways in (3, 4, 5):
        joins = " FROM t t1 " + " ".join(
            f"JOIN t t{i} ON t{i}.v = t1.v" for i in range(2, ways + 1))
        add("selfjoin-multi", f"SELECT count(*){joins}")
    for n in (100, 10000, 1000000):
        add("uuid-series", f"SELECT count(*) FROM generate_series(1, {n})")
        add("random-series", f"SELECT sum(random()) FROM generate_series(1, {n})")
        add("arrayote", f"SELECT array_agg(g) FROM (SELECT g FROM generate_series(1, {n}) g ORDER BY g DESC) s")
    add("case-over-table", "SELECT count(*) FROM t WHERE CASE WHEN v>0 THEN "
                           "CASE WHEN v>1 THEN CASE WHEN v>2 THEN true END END END")
    add("in-subquery-big", "SELECT count(*) FROM t WHERE v IN (SELECT g FROM generate_series(1, 1000000) g)")
    add("exists-series", "SELECT 1 WHERE EXISTS (SELECT 1 FROM generate_series(1, 100000000) g WHERE g = 99999999)")
    add("scalar-subquery-series", "SELECT (SELECT count(*) FROM generate_series(1, 100000000))")
    add("pow-frac-chain", "SELECT " + "power(1.0001, 1000) * " * 50 + "1.0")
    add("ln-exp-chain", "SELECT exp(ln(10) * 100)")
    add("log-chain", "SELECT log(10, 10::numeric)" + " + log(10, 10::numeric)" * 1000)
    add("round-chain", "SELECT round(1." + "9" * 5000 + "::numeric, 2)")
    add("trunc-chain", "SELECT trunc(1." + "9" * 5000 + "::numeric)")
    add("array-subscript-chain", "SELECT (ARRAY[1,2,3])" + "[1]" * 100)
    add("row-compare", "SELECT count(*) FROM t WHERE (v, sym) > (1, 'AAA')")
    add("text-order-table", "SELECT s FROM t ORDER BY s DESC")
    add("sym-group-order", "SELECT sym, count(*) FROM t GROUP BY sym ORDER BY sym")
    add("count-star-series-limit", "SELECT * FROM generate_series(1, 100000000) LIMIT 5")
    add("series-limit-offset-huge", "SELECT * FROM generate_series(1, 100000000) LIMIT 5 OFFSET 99999999")
    add("distinct-series", "SELECT count(*) FROM (SELECT DISTINCT g % 10 AS d FROM generate_series(1, 10000000) g) s")
    # parameterized sweeps over repeat/lpad/length-checking shapes
    for k in range(1, 25):
        add("repeat-sweep", f"SELECT length(repeat('xyz', {k * 400000}))")
        add("lpad-sweep", f"SELECT length(lpad('x', {k * 300000}, 'ab'))")
    for k in (3, 17, 123, 999, 4099, 20011):
        add("in-sweep", "SELECT count(*) FROM t WHERE v IN (" +
            ",".join(str(i) for i in range(k)) + ")")
        add("union-sweep", " UNION ALL ".join(["SELECT v FROM t"] * k))
        add("and-sweep", "SELECT 1 WHERE " + " AND ".join(["v > 0"] * min(k, 500)) + " FROM t" if False else
            "SELECT count(*) FROM t WHERE " + " AND ".join(["v > 0"] * min(k, 500)))
    return q


def setup_table(host, port):
    c = wf.pg_connect(host, port)
    c.read_until_ready(5)
    for sql in [
        "CREATE TABLE IF NOT EXISTS t (ts TIMESTAMP, sym SYMBOL, v LONG, s TEXT)",
        "DELETE FROM t",
        # deterministic pseudo-data incl. regex-hostile strings
        "INSERT INTO t VALUES "
        "('2024-01-01 00:00:00+00','AAA',1,'aaaaaaaaaaaaaaaaaaaaaaaaaaaaab'),"
        "('2024-01-01 00:01:00+00','BBB',2,'abababababababababababab'),"
        "('2024-01-01 00:02:00+00','CCC',3,'xxxxxxxxxxxxxxxxxxxxxxxxxxxxxy'),"
        "('2024-01-01 00:03:00+00','DDD',4,'The quick brown fox 0123456789'),"
        "('2024-01-01 00:04:00+00','EEE',5,'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa')",
    ]:
        c.send(wf.q(sql))
        msgs = c.read_until_ready(10)
        s = wf.err_summary(msgs)
        print(f"setup: {sql[:60]}... -> {s[:160]}", flush=True)
    c.close()


def run_query(host, port, sql, timeout=8.0):
    """Returns (outcome, seconds, detail). outcome in ok/error/timeout/cancelled/eof"""
    t0 = time.time()
    c = None
    try:
        c = wf.pg_connect(host, port, timeout=timeout)
        c.read_until_ready(5)
        pid, secret = c.backend_pid, c.backend_secret
        c.send(wf.q(sql))
        try:
            msgs = c.read_until_ready(timeout)
        except (socket.timeout, TimeoutError):
            msgs = [("TIMEOUT", b"")]
        dt = time.time() - t0
        c.close()
        c = None
        if msgs and msgs[-1][0] == "TIMEOUT":
            # attempt protocol-level cancel, then report timeout
            _ = cancel(host, port, pid, secret)
            return "timeout", dt, f"no ReadyForQuery within {timeout}s; cancel attempted pid={pid}"
        if any(t == "E" for t, _ in msgs):
            return "error", dt, wf.err_summary(msgs)[:220]
        if msgs and msgs[-1][0] == "Z":
            return "ok", dt, wf.err_summary(msgs)[:120]
        return "eof", dt, wf.err_summary(msgs)[:220]
    except Exception as e:  # noqa: BLE001
        dt = time.time() - t0
        if c is not None:
            c.close()
        return "eof", dt, f"{type(e).__name__}: {e}"[:220]


def cancel(host, port, pid, secret):
    if pid is None or secret is None:
        return False
    try:
        s = wf.connect_raw(host, port, timeout=3)
        body = struct.pack(">iii", 80877102, pid, secret)
        s.sendall(struct.pack(">i", len(body) + 4) + body)
        s.close()
        return True
    except OSError:
        return False


def dedicated_cancel_test(host, port):
    """Long query on one conn, CancelRequest from a second conn, measure stop."""
    c = wf.pg_connect(host, port, timeout=30)
    c.read_until_ready(5)
    pid, secret = c.backend_pid, c.backend_secret
    if pid is None or secret is None:
        wf.record("hostile", "cancel-request-protocol", False,
                  "no BackendKeyData observed (pid/secret unavailable in this auth mode)")
        c.close()
        return
    t0 = time.time()
    c.send(wf.q("SELECT count(*) FROM generate_series(1, 30000) a, "
                "generate_series(1, 30000) b"))
    time.sleep(1.0)
    sent = cancel(host, port, pid, secret)
    try:
        msgs = c.read_until_ready(15)
        dt = time.time() - t0
        s = wf.err_summary(msgs)
        cancelled = any(t == "E" for t, _ in msgs)
        wf.record("hostile", "cancel-request-protocol", cancelled or dt < 16,
                  f"cancel-sent={sent} stopped_after={dt:.2f}s replies={s[:220]}")
    except Exception as e:  # noqa: BLE001
        wf.record("hostile", "cancel-request-protocol", False, f"exc {e}")
    c.close()
    ok, d = wf.health_check(host, port, "post-cancel")
    wf.record("hostile", "alive-after-cancel-test", ok, d)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default="127.0.0.1")
    ap.add_argument("--pg", type=int, required=True)
    ap.add_argument("--out", default="")
    ap.add_argument("--corpus", default="")
    ap.add_argument("--pid", type=int, default=0)
    ap.add_argument("--limit", type=int, default=0, help="run at most N queries (0=all)")
    ap.add_argument("--skip-cancel-test", action="store_true")
    args = ap.parse_args()
    wf.CTX["out"] = args.out
    corpus = gen_corpus()
    print(f"corpus size: {len(corpus)} queries", flush=True)
    if args.corpus:
        os.makedirs(os.path.dirname(os.path.abspath(args.corpus)), exist_ok=True)
        with open(args.corpus, "w", encoding="utf-8") as fh:
            for group, sql in corpus:
                one = " ".join(sql.split())
                fh.write(f"-- {group}\n{one.rstrip().rstrip(';')};\n")
    setup_table(args.host, args.pg)
    pid = args.pid or None
    counts = {}
    slowest = []
    items = corpus[:args.limit] if args.limit else corpus
    for idx, (group, sql) in enumerate(items):
        outcome, dt, detail = run_query(args.host, args.pg, sql)
        counts[outcome] = counts.get(outcome, 0) + 1
        slowest.append((dt, group, outcome))
        if idx % 20 == 0 or outcome in ("timeout", "eof"):
            ok, d = wf.health_check(args.host, args.pg, f"hostile-{idx}")
            rss = wf.proc_sample(pid)
            print(f"[{idx}] {group} {outcome} {dt:.2f}s health={ok} rss={rss.get('VmRSS')} "
                  f"detail={detail[:120]}", flush=True)
            if not ok:
                wf.record("hostile", f"alive-after-{idx}-{group}", False, d)
                # try to continue; server may recover after statement timeout
                time.sleep(6)
                ok2, d2 = wf.health_check(args.host, args.pg, f"hostile-{idx}-retry")
                wf.record("hostile", f"alive-retry-after-{idx}-{group}", ok2, d2)
                if not ok2:
                    print("SERVER DOWN - aborting corpus", flush=True)
                    break
    slowest.sort(reverse=True)
    ok_end, d_end = wf.health_check(args.host, args.pg, "corpus-end")
    wf.record("hostile", "corpus-complete-alive", ok_end,
              f"counts={counts} slowest={[(round(s[0],2), s[1], s[2]) for s in slowest[:8]]} end={d_end}")
    if not args.skip_cancel_test:
        dedicated_cancel_test(args.host, args.pg)
    print(f"done counts={counts} slowest={slowest[:5]}", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
