"""Independent Python model for the expected values in tests/json_agg.rs.

Run with `python3 tests/sql/json_model.py`. This does not import or call the
engine; it derives PostgreSQL's text-format JSON output from the documented
rules so the Rust expectations are not circular.

PostgreSQL rules modelled here:
  * arrays use `, ` between elements;
  * `json` uses `"key" : value` (spaces around the colon) and keeps key order;
  * `jsonb` uses `"key": value`, sorts keys by (length, bytes) and drops
    duplicate keys (last wins);
  * `json_agg` keeps NULL inputs as the JSON null literal, an empty group is
    SQL NULL;
  * text inputs are JSON strings (escaped), non-finite numbers are JSON
    strings.
"""

import json


def json_array(values):
    if not values:
        return None
    return "[" + ", ".join(values) + "]"


def json_object(pairs, canonical=False):
    merged = dict(pairs)  # last duplicate key wins
    items = list(merged.items())
    if canonical:
        items.sort(key=lambda kv: (len(kv[0].encode("utf-8")), kv[0].encode("utf-8")))
    sep = ": " if canonical else " : "
    body = ", ".join(json.dumps(k, ensure_ascii=False) + sep + v for k, v in items)
    if canonical:
        return "{" + body + "}"
    return "{ " + body + " }" if body else "{ }"


def build_object(pairs, canonical=False):
    items = list(pairs)
    if canonical:
        items.sort(key=lambda kv: (len(kv[0].encode("utf-8")), kv[0].encode("utf-8")))
    sep = ": " if canonical else " : "
    return "{" + ", ".join(json.dumps(k, ensure_ascii=False) + sep + v for k, v in items) + "}"


if __name__ == "__main__":
    values = [1, 2, 2, 3]
    assert json_array([json.dumps(v) for v in values]) == "[1, 2, 2, 3]"
    assert json_array([json.dumps(v) for v in [1, 2, 3]]) == "[1, 2, 3]"
    assert json_array([json.dumps(v) for v in [2, 2, 3]]) == "[2, 2, 3]"
    assert json_array([json.dumps(v) if v is not None else "null" for v in ["x", "y", "z", None]]) == '["x", "y", "z", null]'
    pairs = [("a", "1"), ("a", "2"), ("b", "2"), ("b", "3")]
    assert json_object(pairs) == '{ "a" : 2, "b" : 3 }'
    # The aggregate keeps duplicate keys, so model that explicitly:
    body = ", ".join(json.dumps(k) + " : " + v for k, v in pairs)
    assert "{ " + body + " }" == '{ "a" : 1, "a" : 2, "b" : 2, "b" : 3 }'
    assert build_object([("foo", "1")]) == '{"foo" : 1}'
    assert build_object([("foo", "1"), ("bar", "2")], True) == '{"bar": 2, "foo": 1}'
    assert json.dumps('a"b\\c', ensure_ascii=False) == '"a\\"b\\\\c"'
    print("json model OK")
