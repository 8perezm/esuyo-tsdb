#!/usr/bin/env python3
import os, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
s = Server(19629, "int10atz").start()
for sql in [
  "SELECT (TIMESTAMPTZ '2024-01-15 17:00:00+00' AT TIME ZONE 'America/New_York')::text",
  "SELECT (TIMESTAMPTZ '1902-06-19 12:53:33+00' AT TIME ZONE 'Europe/Amsterdam')::text",
  "SELECT (TIMESTAMPTZ '2078-01-15 12:00:00+00' AT TIME ZONE 'America/Vancouver')::text",
  "SELECT (TIMESTAMP '2024-11-03 01:30:00' AT TIME ZONE 'America/New_York')::text",
]:
    s.show(sql)
s.stop()
