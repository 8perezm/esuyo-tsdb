import sys, shutil, os
# usage: cat9_make_broken9.py <fixed-src> <dst>
# Re-injects the three catalog9 faults into a scratch copy:
#  1. bare-tableoid OID forced None (breaks bare `tableoid` fold)
#  2. pg_data_type numeric decorated with raw typmod-4 (F2a returns)
#  3. acldefault S/f/d letters collapsed to the relation set (F3 returns)
SRC, DST = sys.argv[1], sys.argv[2]
shutil.rmtree(DST, ignore_errors=True)
shutil.copytree(SRC, DST)

p = os.path.join(DST, "src/sql/pg_compat.rs")
s = open(p).read()
a = "    let bare_tableoid_oid = if catalog_only && stmt_has_bare_tableoid(stmt) {"
assert a in s, "bare anchor"
s = s.replace(a, "    let bare_tableoid_oid = if false && catalog_only && stmt_has_bare_tableoid(stmt) { // BROKEN9", 1)
a = """1184 => "timestamp with time zone".into(),
        1700 => "numeric".into(),"""
assert a in s, "numeric anchor"
s = s.replace(a, """1184 => "timestamp with time zone".into(),
        1700 => match _tm { t if t >= 4 => format!("numeric({})", t - 4), _ => "numeric".to_string() }, // BROKEN9""", 1)
open(p, "w").write(s)

p = os.path.join(DST, "src/sql/expr.rs")
s = open(p).read()
a = """                Some('S') => format!("{owner}=U/{owner}"),
                Some('s') => format!("{owner}=rwU/{owner}"),
                Some('f') => format!("=X/{owner},{owner}=X/{owner}"),
                Some('d') => format!("=Tc/{owner},{owner}=CTc/{owner}"),"""
assert a in s, "acl anchor"
s = s.replace(a, """                Some('S') | Some('s') | Some('f') | Some('d') => format!("{owner}=arwdDxt/{owner}"), // BROKEN9""", 1)
open(p, "w").write(s)
print(f"broken9 tree created: {DST}")
