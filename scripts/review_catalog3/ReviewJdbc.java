import java.math.BigDecimal;
import java.sql.*;
import java.util.*;

public class ReviewJdbc {
    static String one(Throwable e) {
        String s = e.toString().replace("\r", " ").replace("\n", " | ");
        return s.length() > 300 ? s.substring(0, 300) : s;
    }

    static void showRS(String tag, ResultSet rs) throws Exception {
        StringBuilder sb = new StringBuilder(tag).append(" => ");
        ResultSetMetaData md = rs.getMetaData();
        int n = md.getColumnCount();
        List<String> cols = new ArrayList<>();
        for (int i = 1; i <= n; i++) cols.add(md.getColumnLabel(i));
        sb.append(cols).append(" ");
        int rows = 0;
        while (rs.next() && rows < 40) {
            sb.append("\n  ROW [");
            for (int i = 1; i <= n; i++) {
                Object v = rs.getObject(i);
                if (i > 1) sb.append(", ");
                sb.append(v == null ? "null" : v.getClass().getSimpleName() + ":" + v);
                if (v instanceof java.sql.Array) {
                    try {
                        Object arr = ((java.sql.Array) v).getArray();
                        sb.append("{").append(arr instanceof Object[] ? Arrays.deepToString((Object[]) arr) : String.valueOf(arr)).append("}");
                    } catch (Exception ex) { sb.append("{ERR " + one(ex) + "}"); }
                }
            }
            sb.append("]");
            rows++;
        }
        System.out.println(sb);
    }

    static void meta(String label, Callable<ResultSet> f) {
        try {
            ResultSet rs = f.call();
            if (rs == null) { System.out.println(label + " => NULL"); return; }
            showRS(label, rs);
            rs.close();
        } catch (Throwable e) {
            System.out.println(label + " => ERR " + one(e));
        }
    }

    interface Callable<T> { T call() throws Exception; }

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(args[0]);
        String label = args.length > 1 ? args[1] : String.valueOf(port);
        String url = "jdbc:postgresql://127.0.0.1:" + port + "/esuyo?user=esuyo&connectTimeout=5&socketTimeout=20";
        System.out.println("### JDBC " + label + " port=" + port);
        Connection conn;
        try {
            conn = DriverManager.getConnection(url);
            DatabaseMetaData dmd0 = conn.getMetaData();
            System.out.println("CONNECT driver=" + dmd0.getDriverName() + " " + dmd0.getDriverVersion()
                    + " product=" + dmd0.getDatabaseProductName() + " " + dmd0.getDatabaseProductVersion());
        } catch (Throwable e) {
            System.out.println("CONNECT-ERR " + one(e));
            return;
        }
        conn.setAutoCommit(true);

        // Setup tables via plain statements.
        String[] drops = {"DROP TABLE IF EXISTS rv_child", "DROP TABLE IF EXISTS rv_parent",
                "DROP TABLE IF EXISTS rv_pk2", "DROP TABLE IF EXISTS rv_pk3", "DROP TABLE IF EXISTS rv_nopk",
                "DROP TABLE IF EXISTS rv_types", "DROP TABLE IF EXISTS rv_copy", "DROP TABLE IF EXISTS rv_orm",
                "DROP TABLE IF EXISTS \"RvMixed\"", "DROP TABLE IF EXISTS rv_serial",
                "DROP TABLE IF EXISTS rv_interval_test", "DROP TABLE IF EXISTS rv_bytea_test",
                "DROP TABLE IF EXISTS rv_uniq_test", "DROP TABLE IF EXISTS rv_check_test"};
        String[] ddls = {
                "CREATE TABLE rv_pk2 (ts TIMESTAMP, a BIGINT, b TEXT, val DOUBLE PRECISION, PRIMARY KEY (a, b))",
                "CREATE TABLE rv_pk3 (x SMALLINT, y BIGINT, z TEXT, note TEXT, PRIMARY KEY (x, z, y))",
                "CREATE TABLE rv_nopk (id INT, note TEXT)",
                "CREATE TABLE \"RvMixed\" (\"Id\" BIGINT PRIMARY KEY, \"MixedCol\" TEXT, \"Select\" INT)",
                "CREATE TABLE rv_types (id BIGINT PRIMARY KEY, c_small SMALLINT, c_int INT, c_big BIGINT, c_bool BOOLEAN, c_real REAL, c_dbl DOUBLE PRECISION, c_num NUMERIC, c_num2 NUMERIC(12,3), c_text TEXT, c_varchar VARCHAR(20), c_char CHAR(3), c_date DATE, c_time TIME, c_ts TIMESTAMP, c_tstz TIMESTAMPTZ, c_uuid UUID, c_json JSON, c_jsonb JSONB, c_arr TEXT[], c_iarr BIGINT[])",
                "CREATE TABLE rv_parent (id BIGINT PRIMARY KEY, code TEXT, n INT)",
                "CREATE TABLE rv_child (cid BIGINT PRIMARY KEY, pid BIGINT REFERENCES rv_parent(id), note TEXT)",
                "CREATE TABLE rv_interval_test (id BIGINT PRIMARY KEY, c_interval INTERVAL)",
                "CREATE TABLE rv_bytea_test (id BIGINT PRIMARY KEY, c_bytea BYTEA)",
                "CREATE TABLE rv_uniq_test (id BIGINT PRIMARY KEY, code TEXT UNIQUE)",
                "CREATE TABLE rv_check_test (id BIGINT PRIMARY KEY, n INT CHECK (n > 0))",
                "CREATE UNIQUE INDEX rv_child_cid_uidx ON rv_child (cid)",
                "CREATE INDEX rv_child_pid_idx ON rv_child (pid)",
                "CREATE TABLE rv_copy (a BIGINT, b TEXT)",
                "CREATE TABLE rv_orm (id BIGINT, seq INT, name TEXT, amount NUMERIC(10,2), PRIMARY KEY (id, seq))",
                "CREATE TABLE rv_serial (id BIGSERIAL PRIMARY KEY, v INT)"
        };
        try (Statement st = conn.createStatement()) {
            for (String s : drops) { try { st.execute(s); } catch (Throwable e) { System.out.println("SETUP-ERR " + s + " => " + one(e)); } }
            for (String s : ddls) { try { st.execute(s); } catch (Throwable e) { System.out.println("SETUP-ERR " + s.substring(0, Math.min(50, s.length())) + " => " + one(e)); } }
        }
        DatabaseMetaData md = conn.getMetaData();

        System.out.println("--- METADATA ---");
        meta("getCatalogs", () -> md.getCatalogs());
        meta("getSchemas", () -> md.getSchemas());
        meta("getSchemas-cat", () -> md.getSchemas(null, null));
        meta("getTableTypes", () -> md.getTableTypes());
        meta("getTables-rv", () -> md.getTables(null, null, "rv_%", new String[]{"TABLE"}));
        meta("getTables-mixed", () -> md.getTables(null, null, "RvMixed", new String[]{"TABLE"}));
        meta("getTables-all-type", () -> md.getTables(null, null, "rv_pk2", null));
        meta("getColumns-rv_pk2", () -> md.getColumns(null, null, "rv_pk2", "%"));
        meta("getColumns-rv_pk3", () -> md.getColumns(null, null, "rv_pk3", "%"));
        meta("getColumns-rv_types", () -> md.getColumns(null, null, "rv_types", "%"));
        meta("getColumns-mixed", () -> md.getColumns(null, null, "RvMixed", "%"));
        meta("getPrimaryKeys-rv_pk2", () -> md.getPrimaryKeys(null, null, "rv_pk2"));
        meta("getPrimaryKeys-rv_pk3", () -> md.getPrimaryKeys(null, null, "rv_pk3"));
        meta("getPrimaryKeys-rv_nopk", () -> md.getPrimaryKeys(null, null, "rv_nopk"));
        meta("getPrimaryKeys-mixed", () -> md.getPrimaryKeys(null, null, "RvMixed"));
        meta("getIndexInfo-rv_child", () -> md.getIndexInfo(null, null, "rv_child", false, false));
        meta("getIndexInfo-rv_pk2-unique", () -> md.getIndexInfo(null, null, "rv_pk2", true, false));
        meta("getImportedKeys-rv_child", () -> md.getImportedKeys(null, null, "rv_child"));
        meta("getExportedKeys-rv_parent", () -> md.getExportedKeys(null, null, "rv_parent"));
        meta("getImportedKeys-rv_pk2", () -> md.getImportedKeys(null, null, "rv_pk2"));
        meta("getTypeInfo-count", () -> {
            ResultSet rs = md.getTypeInfo();
            int n = 0;
            while (rs.next()) n++;
            System.out.println("TYPECOUNT " + n);
            return md.getTypeInfo();
        });
        try {
            ResultSet ti = md.getTypeInfo();
            while (ti.next()) {
                String tn = ti.getString("TYPE_NAME");
                if (tn != null && List.of("int2", "int4", "int8", "text", "varchar", "numeric", "float8", "bool", "timestamp", "timestamptz", "date", "uuid", "jsonb", "bpchar").contains(tn.toLowerCase())) {
                    System.out.println("TYPEINFO " + tn + " dataType=" + ti.getInt("DATA_TYPE")
                            + " precision=" + ti.getInt("PRECISION") + " literals=" + ti.getString("LITERAL_PREFIX")
                            + " minScale=" + ti.getInt("MINIMUM_SCALE") + " maxScale=" + ti.getInt("MAXIMUM_SCALE")
                            + " nullable=" + ti.getInt("NULLABLE") + " caseSens=" + ti.getBoolean("CASE_SENSITIVE")
                            + " searchable=" + ti.getInt("SEARCHABLE") + " unsigned=" + ti.getBoolean("UNSIGNED_ATTRIBUTE")
                            + " fixedPrecScale=" + ti.getBoolean("FIXED_PREC_SCALE"));
                }
            }
            ti.close();
        } catch (Throwable e) { System.out.println("TYPEINFO-ERR " + one(e)); }

        // PreparedStatement: every setXxx type + ParameterMetaData.
        System.out.println("--- PREPARED ---");
        String psql = "SELECT ?::int2, ?::int4, ?::int8, ?::float4, ?::float8, ?::numeric, ?::bool, ?::text, ?::date, ?::time, ?::timestamp, ?::timestamptz, ?::uuid, ?::jsonb, ?::text[]";
        try (PreparedStatement ps = conn.prepareStatement(psql)) {
            ps.setShort(1, (short) 7);
            ps.setInt(2, 42);
            ps.setLong(3, 1L << 40);
            ps.setFloat(4, 1.5f);
            ps.setDouble(5, 2.5);
            ps.setBigDecimal(6, new BigDecimal("123.450"));
            ps.setBoolean(7, true);
            ps.setString(8, "héllo");
            ps.setDate(9, java.sql.Date.valueOf("2026-12-15"));
            ps.setTime(10, java.sql.Time.valueOf("10:11:12"));
            ps.setTimestamp(11, java.sql.Timestamp.valueOf("2026-12-15 10:11:12"));
            ps.setTimestamp(12, java.sql.Timestamp.valueOf("2026-12-15 10:11:12"));
            ps.setObject(13, java.util.UUID.fromString("12345678-1234-5678-1234-567812345678"));
            ps.setString(14, "{\"k\": [1, 2]}");
            ps.setArray(15, conn.createArrayOf("text", new Object[]{"a", "b,c", null}));
            try {
                ParameterMetaData pmd = ps.getParameterMetaData();
                int n = pmd.getParameterCount();
                System.out.println("PMD count=" + n);
                for (int i = 1; i <= n; i++) {
                    String tname, tclass;
                    Object mode;
                    int ptype = 0, prec = 0, scale = 0, nullable = 0;
                    try { tname = pmd.getParameterTypeName(i); } catch (Throwable e) { tname = "ERR:" + e.getClass().getSimpleName(); }
                    try { tclass = pmd.getParameterClassName(i); } catch (Throwable e) { tclass = "ERR:" + e.getClass().getSimpleName(); }
                    try { mode = String.valueOf(pmd.getParameterMode(i)); } catch (Throwable e) { mode = "ERR:" + e.getClass().getSimpleName(); }
                    try { ptype = pmd.getParameterType(i); } catch (Throwable e) { ptype = -999; }
                    try { prec = pmd.getPrecision(i); } catch (Throwable e) { prec = -999; }
                    try { scale = pmd.getScale(i); } catch (Throwable e) { scale = -999; }
                    try { nullable = pmd.isNullable(i); } catch (Throwable e) { nullable = -999; }
                    System.out.println("PMD " + i + " type=" + ptype + " name=" + tname + " class=" + tclass + " mode=" + mode + " prec=" + prec + " scale=" + scale + " nullable=" + nullable);
                }
            } catch (Throwable e) { System.out.println("PMD-ERR " + one(e)); }
            try (ResultSet rs = ps.executeQuery()) {
                showRS("PREPARED-RESULT", rs);
                rs.next();
                System.out.println("GETTERS " + rs.getString(8) + " " + rs.getBigDecimal(6) + " " + rs.getDate(9)
                        + " " + rs.getTime(10) + " " + rs.getTimestamp(11) + " " + rs.getTimestamp(12)
                        + " uuid=" + rs.getObject(13) + " arr=" + Arrays.deepToString((Object[]) rs.getArray(15).getArray()));
            }
        } catch (Throwable e) { System.out.println("PREPARED-ERR " + one(e)); }
        try (PreparedStatement ps = conn.prepareStatement("SELECT ?::bytea")) {
            ps.setBytes(1, new byte[]{0, 1, 2});
            try (ResultSet rs = ps.executeQuery()) { showRS("BYTEA", rs); }
        } catch (Throwable e) { System.out.println("BYTEA-ERR " + one(e)); }

        // setObject typed + setNull + batch inserts.
        System.out.println("--- BATCH/GENKEYS ---");
        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO rv_copy (a, b) VALUES (?, ?)")) {
            for (int i = 1; i <= 3; i++) {
                ps.setLong(1, i * 100L + 7);
                if (i == 3) ps.setNull(2, Types.VARCHAR); else ps.setString(2, "v" + i);
                ps.addBatch();
            }
            int[] counts = ps.executeBatch();
            System.out.println("BATCH counts=" + Arrays.toString(counts));
            try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT a, b FROM rv_copy ORDER BY a")) {
                showRS("BATCH-SELECT", rs);
            }
        } catch (Throwable e) { System.out.println("BATCH-ERR " + one(e)); }

        try (PreparedStatement ps = conn.prepareStatement("INSERT INTO rv_serial (v) VALUES (?)", Statement.RETURN_GENERATED_KEYS)) {
            ps.setInt(1, 5);
            ps.executeUpdate();
            try (ResultSet rs = ps.getGeneratedKeys()) {
                System.out.println("GENKEYS metadata cols=" + rs.getMetaData().getColumnCount()
                        + " names=" + rs.getMetaData().getColumnName(1));
                showRS("GENKEYS", rs);
            }
        } catch (Throwable e) { System.out.println("GENKEYS-ERR " + one(e)); }

        // ResultSetMetaData for every column type + getters.
        System.out.println("--- RSMETA ---");
        try (Statement st = conn.createStatement()) {
            st.execute("INSERT INTO rv_types (id, c_small, c_int, c_big, c_bool, c_real, c_dbl, c_num, c_num2, c_text, c_varchar, c_char, c_date, c_time, c_ts, c_tstz, c_uuid, c_json, c_jsonb, c_arr, c_iarr) VALUES (1, 2, 3, 4, true, 1.5, 2.5, 123.450, 12.345, 't', 'vc', 'abc', '2026-12-15', '10:11:12', '2026-12-15 10:11:12', '2026-12-15 10:11:12+00', '12345678-1234-5678-1234-567812345678', '{\"a\":1}', '{\"b\":2}', '{x,\"y,z\"}', '{1,2}')");
        } catch (Throwable e) { System.out.println("INSERT-rv_types-ERR " + one(e)); }
        try (Statement st = conn.createStatement()) {
            String sql = "SELECT id, c_small, c_int, c_big, c_bool, c_real, c_dbl, c_num, c_num2, c_text, c_varchar, c_char, c_date, c_time, c_ts, c_tstz, c_uuid, c_json, c_jsonb, c_arr, c_iarr FROM rv_types";
            try (ResultSet rs = st.executeQuery(sql)) {
                ResultSetMetaData rmd = rs.getMetaData();
                for (int i = 1; i <= rmd.getColumnCount(); i++) {
                    System.out.println("RSMD " + rmd.getColumnName(i) + " type=" + rmd.getColumnType(i)
                            + " typeName=" + rmd.getColumnTypeName(i) + " display=" + rmd.getColumnDisplaySize(i)
                            + " prec=" + rmd.getPrecision(i) + " scale=" + rmd.getScale(i)
                            + " nullable=" + rmd.isNullable(i) + " class=" + rmd.getColumnClassName(i)
                            + " autoInc=" + rmd.isAutoIncrement(i) + " currency=" + rmd.isCurrency(i));
                }
                if (rs.next()) {
                    System.out.println("GETTER-ROW " + rs.getLong(1) + " sm=" + rs.getShort(2) + " i=" + rs.getInt(3)
                            + " b=" + rs.getLong(4) + " bool=" + rs.getBoolean(5) + " f=" + rs.getFloat(6)
                            + " d=" + rs.getDouble(7) + " num=" + rs.getBigDecimal(8) + " num2=" + rs.getBigDecimal(9)
                            + " txt=" + rs.getString(10) + " vc=" + rs.getString(11) + " ch=" + rs.getString(12));
                    try { System.out.println("GETTER-DATE " + rs.getDate(13)); } catch (Throwable e) { System.out.println("GETTER-DATE-ERR " + one(e)); }
                    try { System.out.println("GETTER-TIME " + rs.getTime(14)); } catch (Throwable e) { System.out.println("GETTER-TIME-ERR " + one(e)); }
                    try { System.out.println("GETTER-TS " + rs.getTimestamp(15)); } catch (Throwable e) { System.out.println("GETTER-TS-ERR " + one(e)); }
                    try { System.out.println("GETTER-TSTZ " + rs.getTimestamp(16)); } catch (Throwable e) { System.out.println("GETTER-TSTZ-ERR " + one(e)); }
                    try { System.out.println("GETTER-UUID " + rs.getObject(17)); } catch (Throwable e) { System.out.println("GETTER-UUID-ERR " + one(e)); }
                    try { System.out.println("GETTER-JSON " + rs.getString(18)); } catch (Throwable e) { System.out.println("GETTER-JSON-ERR " + one(e)); }
                    try { System.out.println("GETTER-JSONB " + rs.getObject(19)); } catch (Throwable e) { System.out.println("GETTER-JSONB-ERR " + one(e)); }
                    try { System.out.println("GETTER-ARRAY " + Arrays.deepToString((Object[]) rs.getArray(20).getArray())); } catch (Throwable e) { System.out.println("GETTER-ARRAY-ERR " + one(e)); }
                    try { System.out.println("GETTER-IARRAY " + Arrays.deepToString((Object[]) rs.getArray(21).getArray())); } catch (Throwable e) { System.out.println("GETTER-IARRAY-ERR " + one(e)); }
                }
            }
        } catch (Throwable e) { System.out.println("RSMD-ERR " + one(e)); }

        // DatabaseMetaData extras used by tools.
        try {
            System.out.println("SUPPORTS getCatalogs=" + md.supportsCatalogsInTableDefinitions()
                    + " transactions=" + md.supportsTransactions()
                    + " batchUpdates=" + md.supportsBatchUpdates()
                    + " getGeneratedKeys=" + md.supportsGetGeneratedKeys()
                    + " storeProcedures=" + md.supportsStoredProcedures()
                    + " identifierQuote=" + md.getIdentifierQuoteString()
                    + " searchEscape=" + md.getSearchStringEscape());
        } catch (Throwable e) { System.out.println("SUPPORTS-ERR " + one(e)); }

        conn.close();
        System.out.println("JDBC DONE");
    }
}
