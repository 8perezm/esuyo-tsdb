import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

/**
 * Real-client check with pgjdbc (PostgreSQL JDBC driver) against a
 * running esuyo-server.
 *
 * Usage:
 *   java -cp postgresql-42.7.4.jar:. JdbcCheck [host] [port] [user] [password]
 *
 * Defaults: 127.0.0.1 5433 esuyo $ESUYO_PASSWORD (or "esuyo-test-pw").
 * Exercises: metadata (getTables/getColumns/getSchemas/getTypeInfo,
 * getPrimaryKeys/getIndexInfo/getImportedKeys/getSQLKeywords/
 * getTransactionIsolation), typed PreparedStatement parameters,
 * executeBatch, generated keys (RETURN_GENERATED_KEYS), fetchSize
 * cursors, scroll-insensitive result sets, savepoints, COPY in/out,
 * manual commit/rollback transaction handling, time-series SQL and a
 * Grafana-shaped epoch query.
 * Exits non-zero on the first failed check.
 */
public final class JdbcCheck {
    private static int failures = 0;

    private static void check(String name, boolean cond, String detail) {
        System.out.println("[" + (cond ? "PASS" : "FAIL") + "] " + name + " " + (cond ? "" : detail));
        if (!cond) {
            failures++;
        }
    }

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        String port = args.length > 1 ? args[1] : "5433";
        String user = args.length > 2 ? args[2] : "esuyo";
        String password = args.length > 3 ? args[3]
                : System.getenv().getOrDefault("ESUYO_PASSWORD", "esuyo-test-pw");
        String url = "jdbc:postgresql://" + host + ":" + port + "/esuyo?user=" + user
                + "&password=" + password;

        try (Connection conn = DriverManager.getConnection(url)) {
            check("connect", true, "");
            check("autocommit default", conn.getAutoCommit(), "");

            try (Statement st = conn.createStatement()) {
                st.execute("DROP TABLE IF EXISTS trades");
                st.execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)");
                st.execute("INSERT INTO trades VALUES "
                        + "('2026-12-11 10:00:00', 'AAPL', 191.5, 100), "
                        + "('2026-12-11 10:00:30', 'AAPL', 192.0, 50), "
                        + "('2026-12-11 10:01:00', 'MSFT', 402.25, 25), "
                        + "('2026-12-11 11:00:00', 'AAPL', 193.0, 10)");
            }
            check("ddl+dml", true, "");

            // --- PreparedStatement with typed parameters -----------------
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT sym, px FROM trades WHERE px > ? ORDER BY px")) {
                ps.setDouble(1, 300.0);
                try (ResultSet rs = ps.executeQuery()) {
                    boolean found = false;
                    while (rs.next()) {
                        if ("MSFT".equals(rs.getString(1)) && rs.getDouble(2) == 402.25) {
                            found = true;
                        }
                    }
                    check("prepared double param", found, "");
                }
            }

            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT count(*) FROM trades WHERE qty > ?")) {
                ps.setLong(1, 60L);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    check("prepared long param", rs.getLong(1) == 1L, "got " + rs.getLong(1));
                }
            }

            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT count(*) FROM trades WHERE sym = ?")) {
                ps.setString(1, "AAPL");
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    check("prepared string param", rs.getLong(1) == 3L, "got " + rs.getLong(1));
                }
            }

            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT count(*) FROM trades WHERE ts >= ?")) {
                ps.setTimestamp(1, Timestamp.valueOf("2026-12-11 11:00:00"));
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    check("prepared timestamp param", rs.getLong(1) == 1L, "got " + rs.getLong(1));
                }
            }

            // ResultSet getters on every column kind.
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT ts, sym, px, qty FROM trades ORDER BY ts LIMIT 1")) {
                rs.next();
                check("getter timestamp", rs.getTimestamp(1) != null
                        && rs.getTimestamp(1).toString().startsWith("2026-12-11 10:00:00"), "" + rs.getTimestamp(1));
                check("getter string", "AAPL".equals(rs.getString(2)), "" + rs.getString(2));
                check("getter double", rs.getDouble(3) == 191.5, "" + rs.getDouble(3));
                check("getter long", rs.getLong(4) == 100L, "" + rs.getLong(4));
                ResultSetMetaData md = rs.getMetaData();
                check("meta float8 type", md.getColumnType(3) == Types.DOUBLE,
                        "type=" + md.getColumnType(3) + " name=" + md.getColumnTypeName(3));
                check("meta int8 type", md.getColumnType(4) == Types.BIGINT,
                        "type=" + md.getColumnType(4) + " name=" + md.getColumnTypeName(4));
            }

            // --- executeBatch --------------------------------------------
            try (PreparedStatement ps = conn.prepareStatement(
                    "INSERT INTO trades VALUES (?, ?, ?, ?)")) {
                ps.setTimestamp(1, Timestamp.valueOf("2026-12-11 12:00:00"));
                ps.setString(2, "TSLA");
                ps.setDouble(3, 200.0);
                ps.setLong(4, 5L);
                ps.addBatch();
                ps.setTimestamp(1, Timestamp.valueOf("2026-12-11 12:01:00"));
                ps.setString(2, "TSLA");
                ps.setDouble(3, 201.0);
                ps.setLong(4, 6L);
                ps.addBatch();
                int[] counts = ps.executeBatch();
                check("executeBatch", counts.length == 2, "counts=" + java.util.Arrays.toString(counts));
            }
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT count(*) FROM trades WHERE sym = 'TSLA'")) {
                rs.next();
                check("batch rows visible", rs.getLong(1) == 2L, "got " + rs.getLong(1));
            }

            // --- COPY IN/OUT via CopyManager --------------------------------
            org.postgresql.copy.CopyManager cm =
                    conn.unwrap(org.postgresql.PGConnection.class).getCopyAPI();
            long copiedIn = cm.copyIn("COPY trades FROM STDIN",
                    new java.io.StringReader(
                            "2026-12-11 12:02:00\tNVDA\t300.5\t11\n"
                                    + "2026-12-11 12:03:00\tNVDA\t301.5\t12\n"
                                    + "2026-12-11 12:04:00\tNVDA\t302.5\t13\n"));
            check("copy in text", copiedIn == 3L, "n=" + copiedIn);

            long copiedCsv = cm.copyIn(
                    "COPY trades FROM STDIN WITH (FORMAT csv, HEADER true)",
                    new java.io.StringReader(
                            "ts,sym,px,qty\n"
                                    + "2026-12-11 12:05:00,NVDA,303.5,14\n"
                                    + "2026-12-11 12:06:00,\"NVDA\",304.5,15\n"));
            check("copy in csv header", copiedCsv == 2L, "n=" + copiedCsv);

            java.io.StringWriter sw = new java.io.StringWriter();
            long copiedOut = cm.copyOut("COPY trades TO STDOUT", sw);
            check("copy out text", copiedOut == 11L && sw.toString().contains("NVDA"),
                    "n=" + copiedOut);

            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT count(*) FROM trades WHERE sym = 'NVDA'")) {
                rs.next();
                check("copy rows visible", rs.getLong(1) == 5L, "got " + rs.getLong(1));
            }

            // COPY error recovery: bad row raises; chunk-prefix
            // semantics commit only the row before it. Connection
            // stays usable.
            boolean copyRaised = false;
            try {
                cm.copyIn("COPY trades FROM STDIN",
                        new java.io.StringReader(
                                "2026-12-11 12:07:00\tBAD\t1.0\t1\n"
                                        + "2026-12-11 12:08:00\tBAD\t1.0\tnot-a-number\n"));
            } catch (SQLException e) {
                copyRaised = true;
            }
            check("copy bad row raises", copyRaised, "");
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT count(*) FROM trades WHERE sym = 'BAD'")) {
                rs.next();
                check("copy bad row chunk-prefix only", rs.getLong(1) == 1L,
                        "got " + rs.getLong(1));
            }

            // --- DatabaseMetaData -----------------------------------------
            DatabaseMetaData meta = conn.getMetaData();
            List<String> tables = new ArrayList<>();
            try (ResultSet rs = meta.getTables(null, "public", "trades", new String[]{"TABLE"})) {
                while (rs.next()) {
                    tables.add(rs.getString("TABLE_NAME"));
                }
            }
            check("getTables", tables.contains("trades"), "tables=" + tables);

            List<String> columns = new ArrayList<>();
            try (ResultSet rs = meta.getColumns(null, "public", "trades", "%")) {
                while (rs.next()) {
                    columns.add(rs.getString("COLUMN_NAME"));
                }
            }
            check("getColumns", columns.containsAll(List.of("ts", "sym", "px", "qty")),
                    "columns=" + columns);

            List<String> schemas = new ArrayList<>();
            try (ResultSet rs = meta.getSchemas()) {
                while (rs.next()) {
                    schemas.add(rs.getString("TABLE_SCHEM"));
                }
            }
            check("getSchemas", schemas.contains("public"), "schemas=" + schemas);

            boolean hasFloat8 = false;
            try (ResultSet rs = meta.getTypeInfo()) {
                while (rs.next()) {
                    if ("float8".equals(rs.getString("TYPE_NAME"))) {
                        hasFloat8 = true;
                    }
                }
            }
            check("getTypeInfo float8", hasFloat8, "");

            // --- Transactions: commit persists; rollback is a no-op -------
            conn.setAutoCommit(false);
            try (Statement st = conn.createStatement()) {
                st.executeUpdate("INSERT INTO trades VALUES "
                        + "('2026-12-11 13:00:00', 'AMD', 10.0, 2)");
            }
            conn.commit();
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT count(*) FROM trades WHERE sym = 'AMD'")) {
                rs.next();
                check("tx commit persists", rs.getLong(1) == 1L, "got " + rs.getLong(1));
            }

            try (Statement st = conn.createStatement()) {
                st.executeUpdate("INSERT INTO trades VALUES "
                        + "('2026-12-11 13:05:00', 'INTC', 20.0, 3)");
            }
            conn.rollback();
            conn.setAutoCommit(true);
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT count(*) FROM trades WHERE sym = 'INTC'")) {
                rs.next();
                // Documented deviation: rollback does not undo writes.
                check("tx rollback deviation (write remains)", rs.getLong(1) == 1L,
                        "got " + rs.getLong(1));
            }

            // --- fetchSize cursors / scroll / generated keys --------------
            try (Statement st = conn.createStatement()) {
                st.execute("DROP TABLE IF EXISTS extra");
                st.execute("CREATE TABLE extra (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, ok BOOLEAN)");
                for (int i = 0; i < 5; i++) {
                    st.executeUpdate(String.format(
                            "INSERT INTO extra VALUES ('2026-12-11 10:0%d:00', 'S%d', %d.5, %d, true)",
                            i, i, 100 + i, i));
                }
            }

            conn.setAutoCommit(false);
            try {
                try (Statement st = conn.createStatement(
                         ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                    st.setFetchSize(2);
                    int n = 0;
                    long sum = 0;
                    try (ResultSet rs = st.executeQuery("SELECT qty FROM extra ORDER BY qty")) {
                        while (rs.next()) {
                            n++;
                            sum += rs.getLong(1);
                        }
                    }
                    check("stmt fetchSize=2 autocommit=false", n == 5 && sum == 10,
                            "n=" + n + " sum=" + sum);
                }
            } catch (SQLException e) {
                check("stmt fetchSize=2 autocommit=false", false, e.toString());
            }
            conn.commit();
            conn.setAutoCommit(true);

            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT qty FROM extra ORDER BY qty")) {
                ps.setFetchSize(2);
                int n = 0;
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        n++;
                    }
                }
                check("prepared fetchSize=2", n == 5, "n=" + n);
            } catch (SQLException e) {
                check("prepared fetchSize=2", false, e.toString());
            }

            try (Statement st = conn.createStatement(
                     ResultSet.TYPE_SCROLL_INSENSITIVE, ResultSet.CONCUR_READ_ONLY);
                 ResultSet rs = st.executeQuery("SELECT qty FROM extra ORDER BY qty")) {
                check("scroll insensitive last()",
                        rs.last() && rs.getRow() == 5 && rs.getLong(1) == 4,
                        "row=" + rs.getRow());
            } catch (SQLException e) {
                check("scroll insensitive last()", false, e.toString());
            }

            // pgjdbc appends RETURNING * for RETURN_GENERATED_KEYS; the
            // inserted row must come back as the generated-keys result.
            try (Statement st = conn.createStatement()) {
                st.executeUpdate(
                        "INSERT INTO extra VALUES ('2026-12-11 11:00:00','K',1.5,9,false)",
                        Statement.RETURN_GENERATED_KEYS);
                try (ResultSet gk = st.getGeneratedKeys()) {
                    boolean hasRow = gk != null && gk.next();
                    check("generated keys row", hasRow && "K".equals(gk.getString("sym")),
                            "hasRow=" + hasRow);
                }
            } catch (SQLException e) {
                check("generated keys row", false, e.toString());
            }

            // --- Typed setters / getObject --------------------------------
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT count(*) FROM extra WHERE ok = ? AND qty > ? AND px < ? AND sym = ?")) {
                ps.setBoolean(1, true);
                ps.setInt(2, 1);
                ps.setFloat(3, 200f);
                ps.setString(4, "S2");
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    check("setBoolean/Int/Float/String", rs.getLong(1) == 1, "");
                }
            } catch (SQLException e) {
                check("setBoolean/Int/Float/String", false, e.toString());
            }
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT count(*) FROM extra WHERE qty > ?")) {
                ps.setNull(1, Types.BIGINT);
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    check("setNull bigint (count 0)", rs.getLong(1) == 0,
                            "got " + rs.getLong(1));
                }
            } catch (SQLException e) {
                check("setNull bigint (count 0)", false, e.toString());
            }
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT sym, px, ok FROM extra ORDER BY qty LIMIT 1");
                 ResultSet rs = ps.executeQuery()) {
                rs.next();
                check("getObject types",
                        rs.getObject(1) instanceof String
                                && rs.getObject(2) instanceof Double
                                && rs.getObject(3) instanceof Boolean,
                        rs.getObject(1).getClass() + "," + rs.getObject(2).getClass()
                                + "," + rs.getObject(3).getClass());
            } catch (SQLException e) {
                check("getObject types", false, e.toString());
            }

            // --- Metadata extras ------------------------------------------
            try (ResultSet rs = meta.getPrimaryKeys(null, "public", "extra")) {
                int n = 0;
                while (rs.next()) {
                    n++;
                }
                check("getPrimaryKeys (0 expected, no PK concept)", n == 0, "n=" + n);
            } catch (SQLException e) {
                check("getPrimaryKeys (0 expected, no PK concept)", false, e.toString());
            }
            try (ResultSet rs = meta.getIndexInfo(null, "public", "extra", false, false)) {
                while (rs.next()) {
                    // no indexes exist; consuming the result must not throw
                }
                check("getIndexInfo no-throw", true, "");
            } catch (SQLException e) {
                check("getIndexInfo no-throw", false, e.toString());
            }
            try (ResultSet rs = meta.getImportedKeys(null, "public", "extra")) {
                while (rs.next()) {
                    // no foreign keys exist
                }
                check("getImportedKeys no-throw", true, "");
            } catch (SQLException e) {
                check("getImportedKeys no-throw", false, e.toString());
            }
            check("getTransactionIsolation",
                    conn.getTransactionIsolation() == Connection.TRANSACTION_READ_COMMITTED,
                    "iso=" + conn.getTransactionIsolation());
            check("getDefaultTransactionIsolation",
                    meta.getDefaultTransactionIsolation()
                            == Connection.TRANSACTION_READ_COMMITTED,
                    "iso=" + meta.getDefaultTransactionIsolation());
            try {
                // pgjdbc asks the server for the non-standard keywords
                // (standard ones are filtered out with <> ALL server-side
                // and re-added client-side); the result must be non-empty.
                String kw = meta.getSQLKeywords();
                check("getSQLKeywords",
                        kw != null && kw.contains("analyse"),
                        "kw=" + kw);
            } catch (SQLException e) {
                check("getSQLKeywords", false, e.toString());
            }

            // --- Savepoint cycle (accepted no-op; writes are not undone) --
            conn.setAutoCommit(false);
            try {
                java.sql.Savepoint sp = conn.setSavepoint("s1");
                try (Statement st = conn.createStatement()) {
                    st.executeUpdate(
                            "INSERT INTO extra VALUES ('2026-12-11 12:00:00','SP',1.0,1,true)");
                }
                conn.rollback(sp);
                conn.commit();
                try (Statement st = conn.createStatement();
                     ResultSet rs = st.executeQuery(
                             "SELECT count(*) FROM extra WHERE sym='SP'")) {
                    rs.next();
                    check("savepoint cycle (write remains, documented deviation)",
                            rs.getLong(1) == 1, "count=" + rs.getLong(1));
                }
            } catch (SQLException e) {
                check("savepoint cycle (write remains, documented deviation)", false,
                        e.toString());
            }
            conn.setAutoCommit(true);

            try (Statement st = conn.createStatement()) {
                st.setMaxRows(2);
                try (ResultSet rs = st.executeQuery("SELECT qty FROM extra ORDER BY qty")) {
                    int n = 0;
                    while (rs.next()) {
                        n++;
                    }
                    check("setMaxRows(2)", n == 2, "n=" + n);
                }
            } catch (SQLException e) {
                check("setMaxRows(2)", false, e.toString());
            }
            check("isValid", conn.isValid(1), "");
            check("isReadOnly false", !conn.isReadOnly(), "ro=" + conn.isReadOnly());

            // --- Time-series + Grafana shapes -----------------------------
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT ts, sym, avg(px) FROM trades SAMPLE BY 1h ORDER BY ts, sym")) {
                int n = 0;
                while (rs.next()) {
                    n++;
                }
                check("SAMPLE BY", n >= 3, "n=" + n);
            }

            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT floor(extract(epoch from ts)/60)*60 AS \"time\", avg(px) AS \"avg\" "
                                 + "FROM trades "
                                 + "WHERE ts BETWEEN '2026-12-11T10:00:00Z' "
                                 + "AND '2026-12-11T11:00:00Z' GROUP BY 1 ORDER BY 1")) {
                int n = 0;
                double firstAvg = Double.NaN;
                while (rs.next()) {
                    if (n == 0) {
                        firstAvg = rs.getDouble(2);
                    }
                    n++;
                }
                check("grafana buckets", n == 3, "n=" + n);
                check("grafana avg", Math.abs(firstAvg - 191.75) < 1e-9, "avg=" + firstAvg);
            }

            // --- Error handling: bad SQL raises, connection survives ------
            boolean raised = false;
            try (Statement st = conn.createStatement()) {
                st.executeQuery("SELECT * FROM no_such_table");
            } catch (SQLException e) {
                raised = true;
                check("undefined table sqlstate", "42P01".equals(e.getSQLState()),
                        "sqlstate=" + e.getSQLState());
            }
            check("undefined table raises", raised, "");
            try (Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT 1")) {
                rs.next();
                check("connection usable after error", rs.getLong(1) == 1L, "");
            }
        }

        if (failures > 0) {
            System.out.println("JDBC CHECK FAILED: " + failures + " failure(s)");
            System.exit(1);
        }
        System.out.println("ALL JDBC CHECKS PASSED");
    }
}
