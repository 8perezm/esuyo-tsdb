import sys
src = sys.argv[1]
extra = sys.argv[2]
s = open(src).read()
needle = '        "EXPLAIN ANALYZE SELECT a FROM {t}",\n    ]'
assert needle in s, "needle not found"
lines = [l.rstrip("\n") for l in open(extra) if l.strip()]
block = '        "EXPLAIN ANALYZE SELECT a FROM {t}",\n'
for l in lines:
    block += '        ' + repr(l).replace("'", '"', 2) + ',\n'
# repr uses single quotes; convert safely
block = '        "EXPLAIN ANALYZE SELECT a FROM {t}",\n' + ''.join(
    '        "' + l.replace('"', '\\"') + '",\n' for l in lines) + '    ]'
s = s.replace(needle, block, 1)
open(sys.argv[3], "w").write(s)
print("inserted", len(lines), "statements")
