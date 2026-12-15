"""Query grammar for review-correlated.

Every spec is a dict with:
  name    short label
  sql     SQL text sent verbatim to both engines
  ordered True when the query ends in ORDER BY with unique keys (so row order
          must be compared literally); otherwise rows are canonically sorted
  group   coarse category, used for reporting
  refused True when the USER-GUIDE documents a clean 0A000 refusal.
"""

from __future__ import annotations

QUERIES: list[dict] = []


def add(name: str, sql: str, group: str, ordered: bool = False,
        refused: bool = False, note: str = "") -> None:
    QUERIES.append(dict(name=name, sql=" ".join(sql.split()), group=group,
                        ordered=ordered, refused=refused, note=note))


# --- scalar aggregate projections -------------------------------------------
add("scalar_count_star", "SELECT o.id, (SELECT count(*) FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_count_col", "SELECT o.id, (SELECT count(i.v) FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_sum_empty", "SELECT o.id, (SELECT sum(i.v) FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_avg", "SELECT o.id, (SELECT avg(i.v) FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_min", "SELECT o.id, (SELECT min(i.v) FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_max", "SELECT o.id, (SELECT max(i.v) FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_sum_d", "SELECT o.id, (SELECT sum(i.d) FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_max_n", "SELECT o.id, (SELECT max(i.n) FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_count_distinct", "SELECT o.id, (SELECT count(DISTINCT i.v) FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_inner_filter", "SELECT o.id, (SELECT count(*) FROM i WHERE i.k = o.k AND i.v IS NOT NULL) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_inner_filter2", "SELECT o.id, (SELECT max(i.v) FROM i WHERE i.k = o.k AND i.v > 0) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_ks_key", "SELECT o.id, (SELECT max(i.v) FROM i WHERE i.ks = o.ks) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_two_keys", "SELECT o.id, (SELECT max(i.v) FROM i WHERE i.k = o.k AND i.ks = o.ks) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_array_agg", "SELECT o.id, (SELECT array_agg(i.v ORDER BY i.v) FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "scalar_agg", True)
add("scalar_string_agg", "SELECT o.id, (SELECT string_agg(i.ks, ',' ORDER BY i.ks) FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "scalar_agg", True)

# --- non-aggregate scalar, no LIMIT (cardinality) ---------------------------
add("scalar_nolimit", "SELECT o.id, (SELECT i.v FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "scalar_nolimit", True, note="0/1 rows -> value/NULL, >1 -> 21000")
add("scalar_nolimit_filter", "SELECT o.id, (SELECT i.v FROM i WHERE i.k = o.k AND i.v > 8) FROM o ORDER BY o.id",
    "scalar_nolimit", True)
add("scalar_nolimit_where", "SELECT o.id FROM o WHERE (SELECT i.v FROM i WHERE i.k = o.k AND i.v > 8) = 9 ORDER BY o.id",
    "scalar_nolimit", True)
add("scalar_nolimit_order", "SELECT o.id FROM o ORDER BY (SELECT i.v FROM i WHERE i.k = o.k AND i.v > 8) DESC NULLS LAST, o.id",
    "scalar_nolimit", True)

# --- scalar in many positions ----------------------------------------------
add("scalar_where", "SELECT o.id FROM o WHERE (SELECT max(i.v) FROM i WHERE i.k = o.k) > 5 ORDER BY o.id",
    "scalar_position", True)
add("scalar_having", "SELECT o.k, count(*) FROM o GROUP BY o.k HAVING (SELECT max(i.v) FROM i WHERE i.k = o.k) > 5 ORDER BY o.k",
    "scalar_position", True)
add("scalar_having_count", "SELECT o.k, count(*) FROM o GROUP BY o.k HAVING (SELECT count(*) FROM i WHERE i.k = o.k) >= 2 ORDER BY o.k",
    "scalar_position", True)
add("scalar_order_by", "SELECT o.id FROM o ORDER BY (SELECT max(i.v) FROM i WHERE i.k = o.k) DESC NULLS LAST, o.id",
    "scalar_position", True)
add("scalar_case", "SELECT o.id, CASE WHEN (SELECT max(i.v) FROM i WHERE i.k = o.k) > 5 THEN 1 ELSE 0 END FROM o ORDER BY o.id",
    "scalar_position", True)
add("scalar_inside_agg", "SELECT sum(v) FROM (SELECT (SELECT max(i.v) FROM i WHERE i.k = o.k) AS v FROM o) s",
    "scalar_position")
add("scalar_where_count_empty", "SELECT count(*) FROM o WHERE (SELECT count(*) FROM i WHERE i.k = o.k) = 0",
    "scalar_position")
add("scalar_nested_case", "SELECT o.id, CASE WHEN (SELECT count(*) FROM i WHERE i.k = o.k) > 0 THEN (SELECT min(i.v) FROM i WHERE i.k = o.k) ELSE -99 END FROM o ORDER BY o.id",
    "scalar_position", True)

# --- EXISTS / NOT EXISTS ----------------------------------------------------
add("exists_eq", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k) ORDER BY o.id",
    "exists", True)
add("not_exists_eq", "SELECT o.id FROM o WHERE NOT EXISTS (SELECT 1 FROM i WHERE i.k = o.k) ORDER BY o.id",
    "exists", True)
add("exists_gt", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v > o.v) ORDER BY o.id",
    "exists", True)
add("exists_lt", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v < o.v) ORDER BY o.id",
    "exists", True)
add("exists_ne", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v <> o.v) ORDER BY o.id",
    "exists", True)
add("exists_eq_mixed", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v = o.v) ORDER BY o.id",
    "exists", True)
add("not_exists_ne", "SELECT o.id, NOT EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v <> o.v) FROM o ORDER BY o.id",
    "exists", True)
add("exists_compound", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v > o.v AND i.d < o.d) ORDER BY o.id",
    "exists", True, refused=True, note="two mixed conjuncts: clean 0A000 (D2), not a wrong answer")
add("exists_inner_filter", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v IS NOT NULL) ORDER BY o.id",
    "exists", True)
add("exists_null_key", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.ks = o.ks) ORDER BY o.id",
    "exists", True)
add("exists_no_key_gt", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.v > o.v) ORDER BY o.id",
    "exists", True)
add("exists_no_key_ne", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.d <> o.d) ORDER BY o.id",
    "exists", True)
add("exists_projection", "SELECT o.id, EXISTS (SELECT 1 FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
    "exists", True)

# --- IN / NOT IN correlated -------------------------------------------------
for _op in ("IN", "NOT IN"):
    _tag = "in" if _op == "IN" else "notin"
    add(f"{_tag}_where", f"SELECT o.id FROM o WHERE o.v {_op} (SELECT i.v FROM i WHERE i.k = o.k) ORDER BY o.id",
        "in_notin", True)
    add(f"{_tag}_select", f"SELECT o.id, o.v {_op} (SELECT i.v FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
        "in_notin", True)
    add(f"{_tag}_filtered", f"SELECT o.id FROM o WHERE o.v {_op} (SELECT i.v FROM i WHERE i.k = o.k AND i.v IS NOT NULL) ORDER BY o.id",
        "in_notin", True)
add("not_in_under_not", "SELECT o.id FROM o WHERE NOT (o.v IN (SELECT i.v FROM i WHERE i.k = o.k)) ORDER BY o.id",
    "in_notin", True)
add("not_in_case", "SELECT o.id, CASE WHEN o.v NOT IN (SELECT i.v FROM i WHERE i.k = o.k) THEN 1 ELSE 0 END FROM o ORDER BY o.id",
    "in_notin", True)
add("in_ks", "SELECT o.id FROM o WHERE o.ks IN (SELECT i.ks FROM i WHERE i.k = o.k) ORDER BY o.id",
    "in_notin", True)
add("in_by_ks", "SELECT o.id FROM o WHERE o.v IN (SELECT i.v FROM i WHERE i.ks = o.ks) ORDER BY o.id",
    "in_notin", True)
add("notin_empty", "SELECT o.id FROM o WHERE o.v NOT IN (SELECT i.v FROM i WHERE i.k = 99) ORDER BY o.id",
    "in_notin", True)

# --- ANY / ALL --------------------------------------------------------------
for _op in ("=", "<>", ">", ">=", "<", "<="):
    for _q in ("ANY", "ALL"):
        add(f"anyall_{_op.replace('=','eq').replace('<>','ne').replace('>','gt').replace('<','lt')}_{_q.lower()}",
            f"SELECT o.id, o.v {_op} {_q} (SELECT i.v FROM i WHERE i.k = o.k) FROM o ORDER BY o.id",
            "anyall", True)
        add(f"anyall_where_{_op.replace('=','eq').replace('<>','ne').replace('>','gt').replace('<','lt')}_{_q.lower()}",
            f"SELECT o.id FROM o WHERE o.v {_op} {_q} (SELECT i.v FROM i WHERE i.k = o.k) ORDER BY o.id",
            "anyall", True)
add("anyall_array_eq", "SELECT o.id, o.v = ANY (ARRAY[1,5]) FROM o ORDER BY o.id", "anyall", True)
add("anyall_array_ne_all_null", "SELECT o.id, o.v <> ALL (ARRAY[NULL,5]) FROM o ORDER BY o.id", "anyall", True)
add("anyall_array_empty", "SELECT o.id, o.v = ANY (ARRAY[]::int[]) FROM o ORDER BY o.id", "anyall", True)
add("anyall_array_lt_all", "SELECT o.id, o.v < ALL (ARRAY[1,3]) FROM o ORDER BY o.id", "anyall", True)
add("anyall_array_gt_any", "SELECT o.id, o.v > ANY (ARRAY[1,5]) FROM o ORDER BY o.id", "anyall", True)
add("anyall_array_where", "SELECT o.id FROM o WHERE o.v > ANY (ARRAY[1,5]) ORDER BY o.id", "anyall", True)
add("anyall_array_text", "SELECT o.id, o.ks = ANY (ARRAY['a','b']) FROM o ORDER BY o.id", "anyall", True)
add("anyall_uncorr_sub", "SELECT o.id, o.v > ANY (SELECT i.v FROM i) FROM o ORDER BY o.id", "anyall", True)
add("anyall_sub_filter", "SELECT o.id, o.v = ANY (SELECT i.v FROM i WHERE i.k = o.k AND i.v IS NOT NULL) FROM o ORDER BY o.id",
    "anyall", True)

# --- LATERAL ---------------------------------------------------------------
add("lateral_comma", "SELECT o.id, s.v FROM o, LATERAL (SELECT i.v FROM i WHERE i.k = o.k) s ORDER BY o.id, s.v",
    "lateral", True)
add("lateral_agg", "SELECT o.id, s.m FROM o, LATERAL (SELECT max(i.v) AS m FROM i WHERE i.k = o.k) s ORDER BY o.id",
    "lateral", True)
add("lateral_left", "SELECT o.id, s.v FROM o LEFT JOIN LATERAL (SELECT i.v FROM i WHERE i.k = o.k) s ON true ORDER BY o.id, s.v",
    "lateral", True)
add("lateral_left_agg", "SELECT o.id, s.m FROM o LEFT JOIN LATERAL (SELECT max(i.v) AS m FROM i WHERE i.k = o.k) s ON true ORDER BY o.id",
    "lateral", True)
add("lateral_cross", "SELECT o.id, s.v FROM o CROSS JOIN LATERAL (SELECT i.v FROM i WHERE i.k = o.k) s ORDER BY o.id, s.v",
    "lateral", True)
add("lateral_limit2", "SELECT o.id, s.tv FROM o, LATERAL (SELECT i.tv FROM i WHERE i.k = o.k ORDER BY i.ts DESC LIMIT 2) s ORDER BY o.id, s.tv",
    "lateral", True)
add("lateral_limit1", "SELECT o.id, s.tv FROM o, LATERAL (SELECT i.tv FROM i WHERE i.k = o.k ORDER BY i.ts DESC LIMIT 1) s ORDER BY o.id",
    "lateral", True)
add("lateral_join_on", "SELECT o.id, s.v FROM o JOIN LATERAL (SELECT i.v FROM i WHERE i.k = o.k) s ON s.v > o.v ORDER BY o.id, s.v",
    "lateral", True)
add("lateral_uncorr", "SELECT count(*) FROM o, LATERAL (SELECT i.v FROM i) s", "lateral")
add("lateral_tvf_refused", "SELECT o.id, g FROM o, LATERAL generate_series(o.lo, o.hi) g ORDER BY o.id, g",
    "lateral", True, refused=True, note="row-dependent LATERAL TVF")
add("lateral_limit_norefused", "SELECT o.id, s.v FROM o, LATERAL (SELECT i.v FROM i WHERE i.k = o.k LIMIT 2) s ORDER BY o.id, s.v",
    "lateral", True, refused=True, note="LIMIT inside LATERAL without ORDER BY")

# --- nested correlation -----------------------------------------------------
add("nested_supported_agg", "SELECT o.id, (SELECT max(i.v) FROM i WHERE i.k = o.k AND i.v > (SELECT min(i2.v) FROM i2 WHERE i2.k2 = o.k2)) FROM o ORDER BY o.id",
    "nested", True, note="inner aggregate correlates to outermost alias")
add("nested_supported_agg2", "SELECT o.id, (SELECT max(i.v) FROM i WHERE i.k = o.k AND i.d > (SELECT min(i2.d) FROM i2 WHERE i2.k2 = o.k2)) FROM o ORDER BY o.id",
    "nested", True, note="inner aggregate over a DOUBLE column, outermost alias")
add("nested_supported_count", "SELECT o.id, (SELECT count(*) FROM i WHERE i.k = o.k AND i.v > (SELECT min(i2.v) FROM i2 WHERE i2.k = o.k)) FROM o ORDER BY o.id",
    "nested", True)
add("nested_refused_skip", "SELECT o.id, (SELECT max(i.v) FROM i WHERE i.k = o.k AND i.v > (SELECT min(i2.v) FROM i2 WHERE i2.k2 = o.k2 AND i2.k = i.k)) FROM o ORDER BY o.id",
    "nested", True, refused=True, note="innermost query also references the middle alias")

# --- derived table / CTE / view / join -------------------------------------
add("derived_outer", "SELECT d.id, (SELECT max(i.v) FROM i WHERE i.k = d.k) FROM (SELECT * FROM o) d ORDER BY d.id",
    "cte_view_join", True)
add("cte_outer", "WITH w AS (SELECT * FROM o) SELECT w.id, (SELECT max(i.v) FROM i WHERE i.k = w.k) FROM w ORDER BY w.id",
    "cte_view_join", True)
add("cte_inner", "WITH w AS (SELECT * FROM i) SELECT o.id, (SELECT max(w.v) FROM w WHERE w.k = o.k) FROM o ORDER BY o.id",
    "cte_view_join", True)
add("view_outer", "SELECT ov.id, (SELECT max(i.v) FROM i WHERE i.k = ov.k) FROM ov ORDER BY ov.id",
    "cte_view_join", True)
add("view_inner", "SELECT o.id, (SELECT max(iv.v) FROM iv WHERE iv.k = o.k) FROM o ORDER BY o.id",
    "cte_view_join", True)
add("join_on_corr", "SELECT o.id, i.v FROM o JOIN i ON i.k = o.k AND i.v > (SELECT max(i2.v) FROM i2 WHERE i2.k = o.k) ORDER BY o.id, i.v",
    "cte_view_join", True)

# --- ASOF / reverse-as-of ---------------------------------------------------
add("asof_preceding", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k AND i.ts <= o.ts ORDER BY i.ts DESC LIMIT 1) FROM o ORDER BY o.id",
    "asof", True)
add("asof_strict", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k AND i.ts < o.ts ORDER BY i.ts DESC LIMIT 1) FROM o ORDER BY o.id",
    "asof", True)
add("asof_following", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k AND i.ts >= o.ts ORDER BY i.ts ASC LIMIT 1) FROM o ORDER BY o.id",
    "asof", True)
add("asof_strict_following", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k AND i.ts > o.ts ORDER BY i.ts ASC LIMIT 1) FROM o ORDER BY o.id",
    "asof", True)
add("asof_no_key", "SELECT o.id, (SELECT i.tv FROM i WHERE i.ts <= o.ts ORDER BY i.ts DESC LIMIT 1) FROM o ORDER BY o.id",
    "asof", True)
add("asof_ks_key", "SELECT o.id, (SELECT i.tv FROM i WHERE i.ks = o.ks AND i.ts <= o.ts ORDER BY i.ts DESC LIMIT 1) FROM o ORDER BY o.id",
    "asof", True)
add("asof_tz", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k AND i.atz <= o.atz ORDER BY i.atz DESC LIMIT 1) FROM o ORDER BY o.id",
    "asof", True)
add("asof_tz_following", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k AND i.atz >= o.atz ORDER BY i.atz ASC LIMIT 1) FROM o ORDER BY o.id",
    "asof", True)
add("asof_where", "SELECT o.id FROM o WHERE (SELECT i.tv FROM i WHERE i.k = o.k AND i.ts <= o.ts ORDER BY i.ts DESC LIMIT 1) > 3 ORDER BY o.id",
    "asof", True)
add("asof_order_by", "SELECT o.id FROM o ORDER BY (SELECT i.tv FROM i WHERE i.k = o.k AND i.ts <= o.ts ORDER BY i.ts DESC LIMIT 1) DESC NULLS LAST, o.id",
    "asof", True)
add("asof_inside_agg", "SELECT sum(v) FROM (SELECT (SELECT i.tv FROM i WHERE i.k = o.k AND i.ts <= o.ts ORDER BY i.ts DESC LIMIT 1) AS v FROM o) s",
    "asof")
add("limit1_no_order", "SELECT o.id, (SELECT 1 FROM i WHERE i.k = o.k LIMIT 1) FROM o ORDER BY o.id",
    "asof", True)
add("limit1_offset", "SELECT o.id, (SELECT 1 FROM i WHERE i.k = o.k LIMIT 1 OFFSET 1) FROM o ORDER BY o.id",
    "asof", True)

# --- scalar subquery with LIMIT n > 1 (PG raises 21000) --------------------
add("scalar_limit2_order", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k ORDER BY i.ts DESC LIMIT 2) FROM o ORDER BY o.id",
    "scalar_limit2", True, note="PG 21000 when the group has >1 row")
add("scalar_limit3_order", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k ORDER BY i.ts DESC LIMIT 3) FROM o ORDER BY o.id",
    "scalar_limit2", True, note="PG 21000 when the group has >2 rows")
add("scalar_limit2_where", "SELECT o.id FROM o WHERE (SELECT i.tv FROM i WHERE i.k = o.k ORDER BY i.ts DESC LIMIT 2) > 3 ORDER BY o.id",
    "scalar_limit2", True)
add("scalar_limit2_agg", "SELECT sum(v) FROM (SELECT (SELECT i.tv FROM i WHERE i.k = o.k ORDER BY i.ts DESC LIMIT 2) AS v FROM o) s",
    "scalar_limit2")
add("scalar_limit2_ties", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k ORDER BY i.ts LIMIT 2) FROM o ORDER BY o.id",
    "scalar_limit2", True)
add("scalar_limit3_no_order", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k LIMIT 3) FROM o ORDER BY o.id",
    "scalar_limit2", True, note="PG 21000 when the group has >1 row")
add("scalar_limit2_nullkey", "SELECT o.id, (SELECT i.tv FROM i WHERE i.ks = o.ks ORDER BY i.ts DESC LIMIT 2) FROM o ORDER BY o.id",
    "scalar_limit2", True, note="NULL keys never match -> NULL")
add("scalar_limit2_filter_one", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k AND i.v > 8 ORDER BY i.ts DESC LIMIT 2) FROM o ORDER BY o.id",
    "scalar_limit2", True, note="single-row group -> value, no error")
add("scalar_limit2_offset", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k ORDER BY i.ts DESC LIMIT 2 OFFSET 1) FROM o ORDER BY o.id",
    "scalar_limit2_refused", True, refused=True, note="LIMIT n>1 with OFFSET needs a ranked row")

# --- expanded D1 shapes: aggregates in LATERAL (incl. HAVING) --------------
add("lat_agg_count_col", "SELECT o.id, s.c FROM o, LATERAL (SELECT count(i.v) AS c FROM i WHERE i.k = o.k) s ORDER BY o.id",
    "lateral_agg_ext", True)
add("lat_agg_sum", "SELECT o.id, s.s FROM o, LATERAL (SELECT sum(i.v) AS s FROM i WHERE i.k = o.k) s ORDER BY o.id",
    "lateral_agg_ext", True)
add("lat_agg_expr", "SELECT o.id, s.c FROM o, LATERAL (SELECT count(*) + 1 AS c FROM i WHERE i.k = o.k) s ORDER BY o.id",
    "lateral_agg_ext", True, note="bare count inside a larger expression")
add("lat_agg_count_distinct", "SELECT o.id, s.c FROM o, LATERAL (SELECT count(DISTINCT i.v) AS c FROM i WHERE i.k = o.k) s ORDER BY o.id",
    "lateral_agg_ext", True)
add("lat_agg_two_keys", "SELECT o.id, s.c FROM o, LATERAL (SELECT count(*) AS c FROM i WHERE i.k = o.k AND i.ks = o.ks) s ORDER BY o.id",
    "lateral_agg_ext", True)
add("lat_agg_null_key", "SELECT o.id, s.c FROM o, LATERAL (SELECT count(*) AS c FROM i WHERE i.ks = o.ks) s ORDER BY o.id",
    "lateral_agg_ext", True)
add("lat_cross_agg", "SELECT o.id, s.c FROM o CROSS JOIN LATERAL (SELECT count(*) AS c FROM i WHERE i.k = o.k) s ORDER BY o.id",
    "lateral_agg_ext", True)
add("lat_agg_having", "SELECT o.id, s.m FROM o, LATERAL (SELECT max(i.v) AS m FROM i WHERE i.k = o.k HAVING count(*) > 1) s ORDER BY o.id",
    "lateral_agg_ext", True, refused=True, note="HAVING inside a LATERAL aggregate")
add("lat_agg_having_count", "SELECT o.id, s.c FROM o CROSS JOIN LATERAL (SELECT count(*) AS c FROM i WHERE i.k = o.k HAVING count(*) > 0) s ORDER BY o.id",
    "lateral_agg_ext", True, refused=True, note="HAVING inside a LATERAL aggregate")
add("lat_left_agg_having", "SELECT o.id, s.m FROM o LEFT JOIN LATERAL (SELECT max(i.v) AS m FROM i WHERE i.k = o.k HAVING count(*) > 1) s ON true ORDER BY o.id",
    "lateral_agg_ext", True, refused=True, note="HAVING inside a LATERAL aggregate")
add("lat_join_agg_on", "SELECT o.id, s.m FROM o JOIN LATERAL (SELECT max(i.v) AS m FROM i WHERE i.k = o.k) s ON s.m > o.v ORDER BY o.id",
    "lateral_agg_ext", True, note="aggregate lateral with an ON filter")

# --- expanded shapes: nested LATERAL ---------------------------------------
add("nested_lateral_chain", "SELECT o.id, s2.v FROM o, LATERAL (SELECT i.v FROM i WHERE i.k = o.k) s1, LATERAL (SELECT i2.v FROM i2 WHERE i2.k = s1.k) s2 ORDER BY o.id, s2.v",
    "nested_lateral", True)
add("nested_lateral_agg", "SELECT o.id, s2.m FROM o, LATERAL (SELECT i.k AS k FROM i WHERE i.k = o.k) s1, LATERAL (SELECT max(i2.v) AS m FROM i2 WHERE i2.k = s1.k) s2 ORDER BY o.id",
    "nested_lateral", True, note="aggregate in the second LATERAL")
add("nested_lateral_left_agg", "SELECT o.id, s2.m FROM o LEFT JOIN LATERAL (SELECT i.k AS k FROM i WHERE i.k = o.k) s1 ON true LEFT JOIN LATERAL (SELECT max(i2.v) AS m FROM i2 WHERE i2.k = s1.k) s2 ON true ORDER BY o.id",
    "nested_lateral", True)
add("nested_lateral_agg_empty", "SELECT o.id, s2.c FROM o, LATERAL (SELECT i.k AS k FROM i WHERE i.k = o.k AND i.v > 8) s1, LATERAL (SELECT count(*) AS c FROM i2 WHERE i2.k = s1.k) s2 ORDER BY o.id",
    "nested_lateral", True, note="empty inner group in the second LATERAL")
add("nested_lateral_two_agg", "SELECT o.id, s1.m, s2.m FROM o, LATERAL (SELECT max(i.v) AS m FROM i WHERE i.k = o.k) s1, LATERAL (SELECT max(i2.v) AS m FROM i2 WHERE i2.k = o.k) s2 ORDER BY o.id",
    "nested_lateral", True)

# --- expanded D2 shapes: EXISTS with 2/3 mixed predicates -------------------
add("exists_2mixed_ne_lt", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v <> o.v AND i.d < o.d) ORDER BY o.id",
    "exists_multi_refused", True, refused=True)
add("exists_2mixed_gt_lt", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v > o.v AND i.d < o.d) ORDER BY o.id",
    "exists_multi_refused", True, refused=True)
add("exists_3mixed", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v > o.v AND i.d < o.d AND i.id <> o.id) ORDER BY o.id",
    "exists_multi_refused", True, refused=True)
add("exists_3mixed_nullkey", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.ks = o.ks AND i.v > o.v AND i.d < o.d) ORDER BY o.id",
    "exists_multi_refused", True, refused=True)
add("exists_2mixed_same_col", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v > o.v AND i.v < o.v + 10) ORDER BY o.id",
    "exists_multi_refused", True, refused=True, note="even on one column, 2 mixed conjuncts refuse")
add("exists_eq_and_2mixed", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.ks = o.ks AND i.v > o.v AND i.d < o.d) ORDER BY o.id",
    "exists_multi_refused", True, refused=True)
add("not_exists_2mixed_proj", "SELECT o.id, NOT EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v <> o.v AND i.d < o.d) FROM o ORDER BY o.id",
    "exists_multi_refused", True, refused=True)
add("exists_2mixed_isnd", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k IS NOT DISTINCT FROM o.k AND i.v > o.v AND i.d < o.d) ORDER BY o.id",
    "exists_multi_refused", True, refused=True, note="NULL-safe equality plus two mixed predicates")
add("exists_isnd_single", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k IS NOT DISTINCT FROM o.k) ORDER BY o.id",
    "exists_multi_refused", True, refused=True, note="NULL-safe correlated equality")
add("exists_2mixed_isnd_null", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.ks IS NOT DISTINCT FROM o.ks AND i.v <> o.v AND i.d > o.d) ORDER BY o.id",
    "exists_multi_refused", True, refused=True)
add("exists_1mixed_isnd", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.v IS NOT DISTINCT FROM o.v AND i.d < o.d) ORDER BY o.id",
    "exists_multi_refused", True, refused=True)
add("exists_2mixed_lt_gt", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k AND i.n < o.n AND i.d > o.d) ORDER BY o.id",
    "exists_multi_refused", True, refused=True)

# --- documented refusals ---------------------------------------------------
add("refused_scalar_non_eq", "SELECT o.id, (SELECT i.v FROM i WHERE i.k > o.k) FROM o ORDER BY o.id",
    "refused", True, refused=True, note="non-equality correlation, no LIMIT")
add("refused_limit2_no_order", "SELECT o.id, (SELECT i.tv FROM i WHERE i.k = o.k LIMIT 2) FROM o ORDER BY o.id",
    "refused", True, refused=True, note="LIMIT n>1 without ORDER BY")
add("refused_outer_join_on", "SELECT o.id FROM o LEFT JOIN i ON i.k = o.k AND i.v > (SELECT max(i2.v) FROM i2 WHERE i2.k = o.k) ORDER BY o.id",
    "refused", True, refused=True, note="correlated subquery in outer-join ON")
add("refused_exists_non_eq", "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k > o.k) ORDER BY o.id",
    "refused", True, refused=True, note="EXISTS non-equality correlation")
add("refused_in_non_eq", "SELECT o.id FROM o WHERE o.v IN (SELECT i.v FROM i WHERE i.k > o.k) ORDER BY o.id",
    "refused", True, refused=True, note="IN non-equality correlation")

# --- DML with correlated subqueries (documented refused) -------------------
add("dml_update_scalar", "UPDATE o SET v = (SELECT max(i.v) FROM i WHERE i.k = o.k)",
    "dml", refused=True, note="correlated subquery in UPDATE")
add("dml_delete_exists", "DELETE FROM o WHERE EXISTS (SELECT 1 FROM i WHERE i.k = o.k)",
    "dml", refused=True, note="correlated subquery in DELETE")
add("dml_update_where", "UPDATE o SET v = 1 WHERE (SELECT max(i.v) FROM i WHERE i.k = o.k) > 5",
    "dml", refused=True, note="correlated subquery in UPDATE WHERE")
add("dml_delete_in", "DELETE FROM o WHERE o.v IN (SELECT i.v FROM i WHERE i.k = o.k)",
    "dml", refused=True, note="correlated IN in DELETE")


def grammar_size() -> int:
    return len(QUERIES)
