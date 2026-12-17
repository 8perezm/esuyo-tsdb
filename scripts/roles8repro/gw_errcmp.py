import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from gw_wire import probe_login
for label, u, p, su in [("unknown","gw_ghost","whatever1",None),
                        ("wrongpw","gw_bad","WrongPw!123456",None),
                        ("nologin","gw_nologin","Role7!Passw0rd1",None),
                        ("mismatch","gw_bad","Role7!Passw0rd1","gw_ghost")]:
    r = probe_login(22016, u, p, su)
    print(label, r.get("kind"), repr(r.get("err")))
