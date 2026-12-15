#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
s = Server(int(sys.argv[1]) if len(sys.argv) > 1 else 19782, "numsup").start()
for q in ["SELECT to_char(12345.67, '99999.99')",
          "SELECT to_char(123, '999')",
          "SELECT to_char(DATE '2024-06-15', 'YYYY-MM-DD')"]:
    print(q, "=>", s.q(q)[:2], flush=True)
s.stop()
