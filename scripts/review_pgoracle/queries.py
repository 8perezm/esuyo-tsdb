"""Randomised query generator spanning the SQL surface under test.

Each query carries a category, an ``ordered`` flag (whether the result order
is deterministic and may be compared directly) and a ``known`` flag (features
explicitly in flight on other branches: correlated/LATERAL/FOR UPDATE —
their failures are reported as KNOWN, not as product findings).
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from typing import Callable


@dataclass
class Query:
    name: str
    category: str
    sql: str
    ordered: bool = True
    known: bool = False
    reset_dml: bool = False


def _q(name, cat, sql, ordered=True, known=False, reset_dml=False):
    return Query(name, cat, sql, ordered, known, reset_dml)


# ---------------------------------------------------------------------------
# Generators.  Each returns a list[Query] for one dataset/seed.
# ---------------------------------------------------------------------------

def expressions(rng: random.Random, seed: int) -> list[Query]:
    out = []
    out += [
        _q("arith_i", "expr", "SELECT id, i+1, i-1, i*2, i/2, i%3 FROM t ORDER BY id"),
        _q("arith_bi", "expr", "SELECT id, bi+1, bi-5, bi*2, bi/3 FROM t ORDER BY id"),
        _q("arith_n", "expr", "SELECT id, n+1, n-1, n*2, n/3 FROM t ORDER BY id"),
        _q("arith_d", "expr", "SELECT id, d+1.5, d-2.0, d*2, d/3 FROM t ORDER BY id"),
        _q("neg_zero", "expr", "SELECT -0.0 = 0.0, 0.0 = -0.0, sign(-0.0::double precision)"),
        _q("nan_cmp", "expr", "SELECT 'NaN'::double precision = 'NaN'::double precision, "
                              "'NaN'::double precision > 1.0"),
        _q("inf_arith", "expr", "SELECT 'Infinity'::double precision + 1, "
                                "'-Infinity'::double precision * 2"),
        _q("round", "expr", "SELECT id, round(n,2), round(n,0), trunc(n,1) FROM t ORDER BY id"),
        _q("casts", "format", "SELECT id, i::TEXT, bi::TEXT, d::TEXT, n::TEXT, "
                              "dt::TEXT, ts::TEXT, tstz::TEXT FROM t ORDER BY id"),
        _q("to_char_num", "expr", "SELECT to_char(n, 'FM99999999999990.0000') FROM t ORDER BY id"),
        _q("to_char_ts", "expr", "SELECT to_char(ts, 'YYYY-MM-DD HH24:MI:SS') FROM t ORDER BY id"),
        _q("extract", "expr", "SELECT id, extract(year from ts), extract(month from dt), "
                              "extract(day from ts), extract(dow from dt) FROM t ORDER BY id"),
        _q("date_trunc", "expr", "SELECT id, date_trunc('day',ts), date_trunc('month',ts), "
                                 "date_trunc('year',dt::timestamp) FROM t ORDER BY id"),
        _q("str_funcs", "expr", "SELECT id, lower(s), upper(s), length(s), "
                                "substring(s from 1 for 2), concat(s,'!'), trim(s) "
                                "FROM t ORDER BY id"),
        _q("like_ilike", "expr", "SELECT id, s LIKE 'a%', s ILIKE 'A%', s LIKE '%☃%', "
                                 "s ~ '^[a-z]' FROM t ORDER BY id"),
        _q("coalesce_nullif", "expr", "SELECT coalesce(s,'<null>'), nullif(i,0), "
                                      "coalesce(nullif(i,0), -1) FROM t ORDER BY id"),
        _q("case", "expr", "SELECT id, CASE WHEN i IS NULL THEN 'n' WHEN i>0 THEN 'p' "
                           "ELSE 'm' END FROM t ORDER BY id"),
        _q("in_any_all", "expr", "SELECT id, i IN (1,2,NULL), i = ANY(ARRAY[1,2,NULL]), "
                                 "i > ALL(ARRAY[0,1]) FROM t ORDER BY id"),
        _q("tvl_where", "expr", "SELECT id FROM t WHERE i = NULL OR i > 0 ORDER BY id"),
        _q("tvl_not_in", "expr", "SELECT id FROM t WHERE i NOT IN (1,NULL) ORDER BY id"),
        _q("bool_logic", "expr", "SELECT id, b AND (i>0), b OR (i IS NULL), NOT b "
                                 "FROM t ORDER BY id"),
        _q("interval_expr", "expr", "SELECT dt + INTERVAL '1 day', ts + INTERVAL '2 hours', "
                                    "INTERVAL '1 day 2 hours' FROM t ORDER BY id"),
    ]
    # randomized arithmetic constants
    a, b = rng.choice([0, 1, 2, 7, -1, -7, 100, 2147483647]), rng.choice([0, 1, 2, 3, -3])
    out.append(_q("rand_arith", "expr",
                  f"SELECT id, i + {a}, i * {b}, bi / {b or 1}, n * {b} FROM t ORDER BY id"))
    out.append(_q("overflow_add", "expr",
                  f"SELECT id, i + {2147483647} FROM t ORDER BY id"))
    out.append(_q("overflow_mul", "expr",
                  f"SELECT id, i * {rng.choice([2,100,100000])} FROM t ORDER BY id"))
    return out


def aggregates(rng: random.Random, seed: int) -> list[Query]:
    cols = rng.choice(["i", "bi", "n", "d"])
    out = [
        _q("agg_basic", "agg", f"SELECT count(*), count({cols}), sum({cols}), "
                               f"avg({cols}), min({cols}), max({cols}) FROM t", ordered=True),
        _q("agg_distinct", "agg", f"SELECT count(DISTINCT {cols}), sum(DISTINCT {cols}) FROM t"),
        _q("agg_filter", "agg", "SELECT count(*) FILTER (WHERE i>0), "
                                 "sum(n) FILTER (WHERE b), avg(d) FILTER (WHERE s IS NULL) FROM t"),
        _q("agg_empty", "agg", "SELECT count(*), sum(i), avg(i), min(i), max(i), "
                                 "string_agg(s,',') FROM t WHERE FALSE"),
        _q("stddev_var", "agg", "SELECT stddev(i), stddev_pop(i), variance(bi), var_pop(bi), "
                                 "stddev(d) FROM t"),
        _q("percentile", "agg", "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY i), "
                                 "percentile_disc(0.25) WITHIN GROUP (ORDER BY i) FROM t"),
        _q("string_agg", "agg", "SELECT string_agg(s,',') , string_agg(s,'|' ORDER BY s DESC) "
                                 "FROM t WHERE s IS NOT NULL", ordered=False),
        _q("array_agg", "agg", "SELECT array_agg(i), array_agg(i ORDER BY i DESC), "
                                "array_agg(s ORDER BY s) FROM t", ordered=False),
        _q("group_expr", "agg", "SELECT i%3, count(*), sum(n) FROM t GROUP BY i%3 ORDER BY 1"),
        _q("group_ordinal", "agg", "SELECT b, count(*) FROM t GROUP BY 1 ORDER BY 1"),
        _q("group_having", "agg", "SELECT b, count(*), sum(n) FROM t GROUP BY b "
                                  "HAVING count(*) > 1 ORDER BY b"),
        _q("group_multi", "agg", "SELECT b, i>0, count(*) FROM t GROUP BY b, i>0 ORDER BY 1,2"),
        _q("rollup", "agg", "SELECT b, i>0, count(*) FROM t GROUP BY ROLLUP(b,i>0) ORDER BY 1,2"),
        _q("cube", "agg", "SELECT b, count(*) FROM t GROUP BY CUBE(b) ORDER BY 1"),
        _q("grouping_sets", "agg", "SELECT b, i>0, count(*) FROM t "
                                   "GROUP BY GROUPING SETS ((b),(i>0),()) ORDER BY 1,2"),
        _q("agg_nested", "agg", "SELECT sum(x), max(x) FROM (SELECT sum(bi) x FROM t "
                                "GROUP BY i) s"),
    ]
    key = rng.choice(["b", "i%2", "dt"])
    out.append(_q("rand_group", "agg",
                  f"SELECT {key}, count(*), min(n), max(d) FROM t GROUP BY {key} ORDER BY 1"))
    return out


def windows(rng: random.Random, seed: int) -> list[Query]:
    return [
        _q("win_rownum", "win", "SELECT id, row_number() OVER (ORDER BY id) FROM t ORDER BY id"),
        _q("win_rank", "win", "SELECT id, i, rank() OVER (ORDER BY i, id), "
                              "dense_rank() OVER (ORDER BY i, id) FROM t ORDER BY id"),
        _q("win_rank_desc", "win", "SELECT id, i, rank() OVER (ORDER BY i DESC NULLS LAST, id) r "
                                   "FROM t ORDER BY id"),
        _q("win_lag", "win", "SELECT id, lag(i) OVER (ORDER BY id), "
                             "lead(i,1,-1) OVER (ORDER BY id) FROM t ORDER BY id"),
        _q("win_firstlast", "win", "SELECT id, first_value(s) OVER (ORDER BY id), "
                                   "last_value(s) OVER (ORDER BY id ROWS BETWEEN "
                                   "UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t ORDER BY id"),
        _q("win_frame_rows", "win", "SELECT id, sum(i) OVER (ORDER BY id ROWS BETWEEN "
                                    "UNBOUNDED PRECEDING AND CURRENT ROW), "
                                    "count(*) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING "
                                    "AND 1 FOLLOWING) FROM t ORDER BY id"),
        _q("win_frame_range", "win", "SELECT id, avg(d) OVER (ORDER BY i RANGE BETWEEN "
                                     "UNBOUNDED PRECEDING AND CURRENT ROW) FROM t ORDER BY id"),
        _q("win_partition", "win", "SELECT id, b, row_number() OVER (PARTITION BY b ORDER BY id), "
                                   "sum(n) OVER (PARTITION BY b ORDER BY id) FROM t ORDER BY id"),
        _q("win_nulls", "win", "SELECT id, i, row_number() OVER (ORDER BY i NULLS FIRST, id), "
                               "row_number() OVER (ORDER BY i DESC NULLS LAST, id) FROM t ORDER BY id"),
        _q("win_ntile", "win", "SELECT id, ntile(3) OVER (ORDER BY id), "
                               "percent_rank() OVER (ORDER BY id), "
                               "cume_dist() OVER (ORDER BY id) FROM t ORDER BY id"),
        _q("win_nth", "win", "SELECT id, nth_value(i,2) OVER (ORDER BY id ROWS BETWEEN "
                             "UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) FROM t ORDER BY id"),
        _q("win_agg_order", "win", "SELECT id, string_agg(s,',' ORDER BY s) OVER "
                                   "(PARTITION BY b) FROM t ORDER BY id"),
    ]


def joins(rng: random.Random, seed: int) -> list[Query]:
    out = [
        _q("join_inner", "join", "SELECT t.id, u.id, t.i, u.k FROM t JOIN u ON t.i = u.k "
                                 "ORDER BY t.id, u.id"),
        _q("join_left", "join", "SELECT t.id, u.id FROM t LEFT JOIN u ON t.i = u.k "
                                "ORDER BY t.id, u.id"),
        _q("join_right", "join", "SELECT t.id, u.id FROM t RIGHT JOIN u ON t.i = u.k "
                                 "ORDER BY t.id, u.id"),
        _q("join_full", "join", "SELECT t.id, u.id FROM t FULL JOIN u ON t.i = u.k "
                                "ORDER BY t.id, u.id"),
        _q("join_cross", "join", "SELECT t.id, u.id FROM t CROSS JOIN u ORDER BY t.id, u.id"),
        _q("join_using", "join", "SELECT id, t.i, u.k FROM t JOIN u USING (id) ORDER BY id"),
        _q("join_natural", "join", "SELECT id FROM t NATURAL JOIN u ORDER BY id"),
        _q("join_on_null", "join", "SELECT t.id, u.id FROM t LEFT JOIN u ON t.s = u.s "
                                   "ORDER BY t.id, u.id"),
        _q("join_multi", "join", "SELECT a.id, b.id, c.id FROM t a JOIN u b ON a.i=b.k "
                                 "LEFT JOIN t c ON c.i=b.id ORDER BY a.id,b.id,c.id"),
        _q("join_known_lateral", "join",
           "SELECT t.id, z.v FROM t, LATERAL (SELECT t.i*10 v) z ORDER BY t.id", known=True),
        _q("join_known_correlated", "join",
           "SELECT t.id, (SELECT max(u.k) FROM u WHERE u.k=t.i) m FROM t ORDER BY t.id",
           known=True),
        _q("join_known_forupdate", "join", "SELECT id FROM t ORDER BY id FOR UPDATE", known=True),
    ]
    return out


def setops(rng: random.Random, seed: int) -> list[Query]:
    return [
        _q("set_union", "setop", "SELECT i FROM t UNION SELECT k FROM u ORDER BY 1"),
        _q("set_unionall", "setop", "SELECT i FROM t UNION ALL SELECT k FROM u ORDER BY 1"),
        _q("set_intersect", "setop", "SELECT i FROM t INTERSECT SELECT k FROM u ORDER BY 1"),
        _q("set_except", "setop", "SELECT i FROM t EXCEPT SELECT k FROM u ORDER BY 1"),
        _q("set_mixed", "setop", "SELECT s FROM t UNION ALL SELECT s FROM u "
                                 "INTERSECT SELECT 'abc' ORDER BY 1"),
        _q("set_vals", "setop", "SELECT * FROM (VALUES (1,'a'),(2,NULL),(1,'a')) v(x,y) "
                                "ORDER BY 1,2"),
    ]


def subqueries(rng: random.Random, seed: int) -> list[Query]:
    return [
        _q("subq_scalar", "subq", "SELECT (SELECT max(i) FROM t) AS m, "
                                  "(SELECT count(*) FROM u) AS c"),
        _q("subq_in_null", "subq", "SELECT id, i IN (SELECT k FROM u) FROM t ORDER BY id"),
        _q("subq_notin_null", "subq", "SELECT id FROM t WHERE i NOT IN (SELECT k FROM u) "
                                     "ORDER BY id"),
        _q("subq_exists", "subq", "SELECT id, EXISTS(SELECT 1 FROM u WHERE u.k=t.i) FROM t "
                                  "ORDER BY id", known=True),
        _q("subq_correlated", "subq", "SELECT id FROM t t1 WHERE i > "
                                      "(SELECT avg(k) FROM u WHERE u.k=t1.i) ORDER BY id",
           known=True),
        _q("cte", "subq", "WITH c AS (SELECT i, s FROM t WHERE i IS NOT NULL) "
                          "SELECT sum(i), count(*) FROM c"),
        _q("cte_multi", "subq", "WITH a AS (SELECT i FROM t), b AS (SELECT k FROM u) "
                                "SELECT count(*) FROM a, b"),
        _q("cte_recursive", "subq", "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL "
                                    "SELECT x+1 FROM c WHERE x<5) SELECT * FROM c ORDER BY 1"),
        _q("subq_anyall", "subq", "SELECT id, i = ANY(SELECT k FROM u), "
                                  "i > ALL(SELECT k FROM u) FROM t ORDER BY id"),
    ]


def order_limit(rng: random.Random, seed: int) -> list[Query]:
    return [
        _q("ord_nulls_first", "order", "SELECT id, i FROM t ORDER BY i NULLS FIRST, id"),
        _q("ord_nulls_last", "order", "SELECT id, i FROM t ORDER BY i DESC NULLS LAST, id"),
        _q("ord_multi", "order", "SELECT id, b, i, s FROM t ORDER BY b, i DESC, s NULLS LAST"),
        _q("limit_offset", "order", "SELECT id FROM t ORDER BY id LIMIT 3 OFFSET 2"),
        _q("distinct_on", "order", "SELECT DISTINCT ON (b) id, b, i FROM t ORDER BY b, id DESC"),
        _q("ord_expr", "order", "SELECT id, i%3, s FROM t ORDER BY i%3, length(s) DESC, id"),
        _q("limit_all", "order", "SELECT id FROM t ORDER BY id LIMIT 100 OFFSET 0"),
    ]


def dml_returning(rng: random.Random, seed: int) -> list[Query]:
    return [
        _q("dml_insert", "dml", "INSERT INTO dml VALUES (4,40,'d') RETURNING *",
           reset_dml=True, ordered=False),
        _q("dml_update", "dml", "UPDATE dml SET v=v+1 WHERE id>1 RETURNING *",
           reset_dml=True, ordered=False),
        _q("dml_delete", "dml", "DELETE FROM dml WHERE id=2 RETURNING *",
           reset_dml=True, ordered=False),
        _q("dml_update_expr", "dml", "UPDATE dml SET s=upper(s) RETURNING id,s",
           reset_dml=True, ordered=False),
    ]


def errors(rng: random.Random, seed: int) -> list[Query]:
    return [
        _q("err_divzero", "err", "SELECT id, i/0 FROM t ORDER BY id"),
        _q("err_modzero", "err", "SELECT i%0 FROM t ORDER BY id"),
        _q("err_badcast", "err", "SELECT 'abc'::INT"),
        _q("err_badcast_num", "err", "SELECT 'xyz'::numeric"),
        _q("err_nocol", "err", "SELECT nosuchcol FROM t"),
        _q("err_notable", "err", "SELECT * FROM nosuchtable"),
        _q("err_syntax", "err", "SELEC 1"),
        _q("err_overflow_int", "err", "SELECT 2147483647::INT + 1"),
        _q("err_overflow_big", "err", "SELECT 9223372036854775807::BIGINT + 1"),
        _q("err_agg_wrong", "err", "SELECT sum(id, i) FROM t"),
    ]


ALL_GEN: list[Callable] = [expressions, aggregates, windows, joins, setops,
                           subqueries, order_limit, dml_returning, errors]


def gen_queries(seed: int) -> list[Query]:
    rng = random.Random(seed * 0x85EBCA6B + 0xC2B2AE35)
    out = []
    for gen in ALL_GEN:
        out.extend(gen(rng, seed))
    return out
