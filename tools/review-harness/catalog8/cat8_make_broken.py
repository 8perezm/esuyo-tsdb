import pathlib, sys
root = pathlib.Path.home() / "bench/catalog8/src-broken"
# Fault 1 (executemany): suppress check compares RAW client Parse OIDs
p = root / "src/pg/mod.rs"
s = p.read_text()
start = s.index("suppress_hints = (0..portal.parameters.len())")
end = s.index(".collect();", start) + len(".collect();")
old = s[start:end]
new = "suppress_hints = portal.statement.statement.param_oids.clone();"
s = s[:start] + new + s[end:]
p.write_text(s)
print("fault1 executemany suppress=raw oids: patched", len(old), "->", len(new))
# Fault 2 (info_schema): info_visible always true
p = root / "src/sql/pg_compat.rs"
s = p.read_text()
old = """    let info_visible = |table: &str, cols: &[String]| -> bool {
        if ident.superuser {
            return true;
        }"""
assert old in s
s = s.replace(old, """    let info_visible = |table: &str, cols: &[String]| -> bool {
        if true {
            return true;
        }""")
p.write_text(s)
print("fault2 info_visible always true: patched")
