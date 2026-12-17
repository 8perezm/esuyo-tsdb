import json, sys
r = json.load(open(sys.argv[1]))
keys = sys.argv[2:]
for x in r:
    if not keys or x['label'] in keys:
        print(x['group'], x['label'], '| PG=', x['pg'], '| ES=', x['es'], '|', x['note'][:80])
