"""Introspection queries that common tools issue at startup (from memory).

Runs the same statements against both servers with psycopg and prints
OK/ERR plus a bounded row preview.

PYTHONPATH=$HOME/bench/pyclient:$SCRIPTDIR python3 extra_introspection.py PORT [LABEL]
"""
import sys
from common import oneline

port = int(sys.argv[1])
label = sys.argv[2] if len(sys.argv) > 2 else str(port)
import psycopg

print(f"### EXTRA-INTROSPECTION {label} port={port}")
try:
    conn = psycopg.connect(f"host=127.0.0.1 port={port} user=esuyo dbname=esuyo connect_timeout=5",
                           autocommit=True)
    cur = conn.cursor()
except Exception as e:
    print("CONNECT-ERR", oneline(e)); sys.exit(0)

QUERIES = [
    # Generic JDBC / pgAdmin / DBeaver / DataGrip server info
    ("version", "SELECT version()"),
    ("server_version_num", "SHOW server_version_num"),
    ("server_encoding", "SHOW server_encoding"),
    ("client_encoding", "SHOW client_encoding"),
    ("standard_conforming_strings", "SHOW standard_conforming_strings"),
    ("integer_datetimes", "SHOW integer_datetimes"),
    ("timezone", "SHOW TimeZone"),
    ("transaction_isolation", "SHOW transaction_isolation"),
    ("current_schema", "SELECT current_schema()"),
    ("current_database", "SELECT current_database()"),
    ("current_user", "SELECT current_user, session_user"),
    ("pg_is_in_recovery", "SELECT pg_is_in_recovery()"),
    ("now", "SELECT now()"),
    ("max_identifier_length", "SELECT setting FROM pg_settings WHERE name IN ('max_identifier_length','max_index_keys') ORDER BY name"),
    ("pg_settings_sample", "SELECT name, setting FROM pg_settings WHERE name IN ('server_version','server_encoding','TimeZone','DateStyle','IntervalStyle') ORDER BY name"),
    ("encoding_to_char", "SELECT pg_encoding_to_char(encoding), datcollate, datctype FROM pg_database WHERE datname = current_database()"),
    # pgAdmin / pgjdbc schema queries
    ("getSchemas", "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname NOT LIKE 'pg\\_%' AND nspname <> 'information_schema' ORDER BY 1"),
    ("pg_database", "SELECT oid, datname, datencoding FROM pg_database ORDER BY 1"),
    ("pg_roles", "SELECT oid, rolname, rolsuper, rolinherit, rolcreaterole, rolcreatedb, rolcanlogin, rolreplication, rolconnlimit, rolpassword IS NOT NULL, rolvaliduntil, rolbypassrls FROM pg_authid ORDER BY oid"),
    ("pg_roles_view", "SELECT rolname, rolsuper, rolcanlogin FROM pg_roles ORDER BY rolname"),
    ("pg_extension", "SELECT extname, extversion FROM pg_extension ORDER BY extname"),
    ("pg_tablespace", "SELECT spcname FROM pg_tablespace ORDER BY 1"),
    ("pg_am", "SELECT oid, amname FROM pg_am ORDER BY oid"),
    ("pg_collation", "SELECT collname FROM pg_collation ORDER BY 1 LIMIT 5"),
    ("pg_enum", "SELECT enumtypid, enumlabel FROM pg_enum ORDER BY 1,2"),
    ("pg_range", "SELECT rngtypid, rngsubtype FROM pg_range"),
    ("pg_language", "SELECT lanname FROM pg_language ORDER BY 1"),
    ("pg_trigger", "SELECT tgname FROM pg_trigger LIMIT 1"),
    ("pg_inherits", "SELECT inhrelid, inhparent FROM pg_inherits"),
    ("pg_rewrite", "SELECT rulename FROM pg_rewrite LIMIT 1"),
    ("pg_publication", "SELECT pubname FROM pg_publication"),
    ("pg_subscription", "SELECT subname FROM pg_subscription"),
    # information_schema (Metabase, Grafana, DBeaver, pgAdmin)
    ("is_schemata", "SELECT schema_name FROM information_schema.schemata ORDER BY 1"),
    ("is_tables", "SELECT table_schema, table_name, table_type FROM information_schema.tables WHERE table_schema NOT IN ('pg_catalog','information_schema') ORDER BY 1,2"),
    ("is_columns", "SELECT table_name, column_name, ordinal_position, column_default, is_nullable, data_type, character_maximum_length, numeric_precision, numeric_scale, datetime_precision, udt_name FROM information_schema.columns WHERE table_name IN ('rv_pk2','rv_types') ORDER BY table_name, ordinal_position"),
    ("is_views", "SELECT table_schema, table_name FROM information_schema.views ORDER BY 1,2"),
    ("is_table_constraints", "SELECT constraint_name, table_name, constraint_type FROM information_schema.table_constraints WHERE table_name IN ('rv_pk2','rv_parent','rv_child') ORDER BY table_name, constraint_name"),
    ("is_key_column_usage", "SELECT constraint_name, table_name, column_name, ordinal_position FROM information_schema.key_column_usage WHERE table_name IN ('rv_pk2','rv_pk3','rv_child') ORDER BY table_name, constraint_name, ordinal_position"),
    ("is_constraint_column_usage", "SELECT constraint_name, table_name, column_name FROM information_schema.constraint_column_usage WHERE table_name = 'rv_parent' ORDER BY 1"),
    ("is_referential_constraints", "SELECT constraint_name, unique_constraint_name, update_rule, delete_rule FROM information_schema.referential_constraints ORDER BY 1"),
    ("is_check_constraints", "SELECT constraint_name, check_clause FROM information_schema.check_constraints ORDER BY 1"),
    ("is_routines", "SELECT routine_schema, routine_name, routine_type FROM information_schema.routines WHERE routine_schema = 'public' ORDER BY 2"),
    ("is_parameters", "SELECT specific_name, ordinal_position, parameter_mode, parameter_name, data_type FROM information_schema.parameters WHERE specific_schema = 'public' ORDER BY 1,2 LIMIT 20"),
    ("is_sequences", "SELECT sequence_schema, sequence_name FROM information_schema.sequences ORDER BY 1,2"),
    ("is_triggers", "SELECT trigger_name FROM information_schema.triggers LIMIT 1"),
    # DBeaver / DataGrip pg_catalog queries
    ("pg_class_relkind", "SELECT c.relname, c.relkind, c.relispartition, c.relpersistence, c.relrowsecurity FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='public' ORDER BY 1"),
    ("pg_attr_types", "SELECT a.attname, a.atttypid, a.atttypmod, a.attnotnull, a.attnum, a.attidentity, a.attgenerated FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid WHERE c.relname='rv_pk2' AND a.attnum > 0 ORDER BY a.attnum"),
    ("pg_attrdef", "SELECT adrelid, adnum, pg_get_expr(adbin, adrelid) FROM pg_attrdef"),
    ("pg_description", "SELECT objoid, classoid, objsubid, description FROM pg_description WHERE objoid = (SELECT oid FROM pg_class WHERE relname='rv_pk2')"),
    ("pg_type_all", "SELECT oid, typname, typnamespace, typowner, typlen, typbyval, typtype, typcategory, typispreferred, typisdefined, typdelim, typrelid, typelem, typarray FROM pg_type WHERE typname IN ('int8','text','varchar','numeric','timestamp','timestamptz','date','uuid','jsonb','bpchar','interval','bool','float8','int2','int4','symbol','long') ORDER BY oid"),
    ("pg_type_full", "SELECT t.* FROM pg_type t WHERE t.oid IN (23,25,1043,1700,1114,1184,1082,2950,3802) ORDER BY t.oid"),
    ("pg_constraint_cols", "SELECT conname, contype, conkey, confkey, condeferrable, condeferred, convalidated FROM pg_constraint WHERE conrelid IN (SELECT oid FROM pg_class WHERE relname IN ('rv_pk2','rv_parent','rv_child')) ORDER BY conname"),
    ("pg_index_cols", "SELECT i.indrelid::regclass::text, i.indisunique, i.indisprimary, i.indkey, i.indnkeyatts, i.indnatts, i.indpred IS NOT NULL FROM pg_index i WHERE i.indrelid IN (SELECT oid FROM pg_class WHERE relname IN ('rv_pk2','rv_child')) ORDER BY 1"),
    ("pg_indexes_view", "SELECT schemaname, tablename, indexname, indexdef FROM pg_indexes WHERE schemaname='public' ORDER BY tablename, indexname"),
    ("pg_tables_view", "SELECT schemaname, tablename, tableowner, tablespace, hasindexes, hasrules, hastriggers, rowsecurity FROM pg_tables WHERE schemaname='public' ORDER BY tablename"),
    ("pg_views_view", "SELECT schemaname, viewname, viewowner FROM pg_views ORDER BY 1,2"),
    ("pg_stat_activity", "SELECT datname, usename, application_name, client_addr, state, query FROM pg_stat_activity LIMIT 2"),
    ("pg_stat_user_tables", "SELECT relname, n_live_tup FROM pg_stat_user_tables ORDER BY 1 LIMIT 5"),
    ("pg_stat_database", "SELECT datname FROM pg_stat_database ORDER BY 1"),
    # pg_get_* helper functions (used by pg_dump and tools)
    ("pg_get_constraintdef", "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid IN (SELECT oid FROM pg_class WHERE relname IN ('rv_pk2','rv_parent','rv_child')) ORDER BY conname"),
    ("pg_get_indexdef", "SELECT indexname, pg_get_indexdef(indexrelid) FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid WHERE i.indrelid = (SELECT oid FROM pg_class WHERE relname='rv_child') ORDER BY 1"),
    ("pg_get_expr_default", "SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef LIMIT 1"),
    ("obj_description", "SELECT obj_description('rv_pk2'::regclass, 'pg_class')"),
    ("pg_table_is_visible", "SELECT pg_table_is_visible('rv_pk2'::regclass), 'rv_pk2'::regclass::oid"),
    ("format_type", "SELECT format_type(23,-1), format_type(25,-1), format_type(1700,655366), format_type(1043,24)"),
    ("has_table_privilege", "SELECT has_table_privilege(current_user, 'rv_pk2', 'SELECT')"),
    ("has_schema_privilege", "SELECT has_schema_privilege(current_user, 'public', 'USAGE')"),
    ("current_schemas", "SELECT current_schemas(true), current_schemas(false)"),
    ("pg_search_path", "SHOW search_path"),
    ("pg_function_query", "SELECT proname, oid FROM pg_proc WHERE proname IN ('to_regclass','to_regtype','version','current_database','pg_get_expr') ORDER BY proname LIMIT 8"),
    # Metabase / Grafana sync
    ("metabase_tables", "SELECT t.table_schema, t.table_name, t.table_type FROM information_schema.tables t WHERE t.table_schema NOT IN ('pg_catalog','information_schema') ORDER BY 1,2 LIMIT 50"),
    ("metabase_fks", "SELECT tc.constraint_name, tc.table_name, kcu.column_name, ccu.table_name AS foreign_table_name, ccu.column_name AS foreign_column_name FROM information_schema.table_constraints tc JOIN information_schema.key_column_usage kcu ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema JOIN information_schema.constraint_column_usage ccu ON ccu.constraint_name = tc.constraint_name AND ccu.table_schema = tc.table_schema WHERE tc.constraint_type = 'FOREIGN KEY' ORDER BY 1 LIMIT 20"),
    ("grafana_table_columns", "SELECT column_name, data_type, is_nullable FROM information_schema.columns WHERE table_schema='public' AND table_name='rv_types' ORDER BY ordinal_position"),
    ("grafana_metric_columns", "SELECT column_name, data_type FROM information_schema.columns WHERE table_schema='public' AND table_name='rv_pk2' ORDER BY ordinal_position"),
    ("dbeaver_catalog_tree", "SELECT n.nspname, c.relname, c.relkind FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON c.relnamespace=n.oid WHERE n.nspname NOT IN ('pg_catalog','pg_toast','information_schema') AND c.relkind IN ('r','p','v','m','f','S') ORDER BY 1,2 LIMIT 100"),
    ("datagrip_objects", "SELECT c.oid, n.nspname, c.relname, c.relkind FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r','v','f','p') AND n.nspname='public' ORDER BY c.relname"),
    ("datagrip_columns", "SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnotnull, a.atthasdef, a.attnum FROM pg_catalog.pg_attribute a WHERE a.attrelid = 'rv_pk2'::regclass AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum"),
    ("pg_settings_all", "SELECT count(*) FROM pg_settings"),
    ("pg_type_count", "SELECT count(*) FROM pg_type"),
    ("pg_proc_count", "SELECT count(*) FROM pg_proc"),
    ("pg_operator_lookup", "SELECT oprname, oprleft, oprright, oprresult FROM pg_operator WHERE oprname IN ('+','=') ORDER BY oid LIMIT 10"),
]

for name, q in QUERIES:
    try:
        cur.execute(q)
        rows = cur.fetchall()
        print(f"Q {name} OK rows={len(rows)} desc={[(d.name, d.type_code) for d in (cur.description or [])]} data={str(rows[:3])[:500]}")
    except Exception as e:
        print(f"Q {name} ERR {oneline(e)}")

conn.close()
print("EXTRA-INTROSPECTION DONE")
