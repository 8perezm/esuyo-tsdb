#!/usr/bin/env python3
"""Print ES vs PG outcomes for the CREATE TABLE forms used in probe9
setup (generated column / named CHECK), so ignored setup failures in
probe7-9 are characterised accurately."""
import sys, os
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from util6 import *

pg, es = pgconn(), esconn()
forms = [
 ("drop_c", "DROP TABLE IF EXISTS cc9 CASCADE"),
 ("create_named_check", "CREATE TABLE cc9 (a int, b text, CONSTRAINT cc9_pos CHECK (a > 0))"),
 ("create_unnamed_check", "CREATE TABLE cc9b (a int, b text, CHECK (a > 0))"),
 ("create_generated", "CREATE TABLE gg9 (a int, b text, g int GENERATED ALWAYS AS (a + 1) STORED)"),
 ("insert_cc9", "INSERT INTO cc9 (a,b) VALUES (1,'x')"),
 ("sel_cc9", "SELECT a FROM cc9"),
 ("create_col_check", "CREATE TABLE cc9c (a int CHECK (a > 0), b text)"),
 ("insert_col_check_bad", "INSERT INTO cc9c (a,b) VALUES (-1,'x')"),
 ("create_gen_short", "CREATE TABLE gg9b (a int, b text, g int AS (a + 1))"),
 ("create_gen_nostored", "CREATE TABLE gg9c (a int, b text, g int GENERATED ALWAYS AS (a + 1))"),
]
for label, sql in forms:
    print(label, "PG=", run(pg, sql), " ES=", run(es, sql), flush=True)
