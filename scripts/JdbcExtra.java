import java.sql.*;
import java.util.*;

public class JdbcExtra {
    static int fail = 0;
    static void ck(String n, boolean c, String d) {
        System.out.println("[" + (c ? "PASS" : "FAIL") + "] " + n + " " + d);
        if (!c) fail++;
    }
    public static void main(String[] a) throws Exception {
        String port = a.length > 0 ? a[0] : "15432";
        String url = "jdbc:postgresql://127.0.0.1:" + port + "/esuyo?user=esuyo&password=x";
        try (Connection conn = DriverManager.getConnection(url)) {
            try (Statement st = conn.createStatement()) {
                st.execute("DROP TABLE IF EXISTS extra");
                st.execute("CREATE TABLE extra (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, ok BOOLEAN)");
                for (int i = 0; i < 5; i++) {
                    st.executeUpdate(String.format(
                        "INSERT INTO extra VALUES ('2026-12-11 10:0%d:00', 'S%d', %d.5, %d, true)", i, i, 100 + i, i));
                }
            }
            // fetchSize cursor (autocommit off)
            conn.setAutoCommit(false);
            try {
                try (Statement st = conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                    st.setFetchSize(2);
                    int n = 0; long sum = 0;
                    try (ResultSet rs = st.executeQuery("SELECT qty FROM extra ORDER BY qty")) {
                        while (rs.next()) { n++; sum += rs.getLong(1); }
                    }
                    ck("stmt fetchSize=2 autocommit=false", n == 5 && sum == 10, "n=" + n + " sum=" + sum);
                }
            } catch (SQLException e) { ck("stmt fetchSize=2 autocommit=false", false, e.toString() + " state=" + e.getSQLState()); }
            try {
                try (PreparedStatement ps = conn.prepareStatement("SELECT qty FROM extra ORDER BY qty")) {
                    ps.setFetchSize(2);
                    int n = 0;
                    try (ResultSet rs = ps.executeQuery()) { while (rs.next()) n++; }
                    ck("ps fetchSize=2", n == 5, "n=" + n);
                }
            } catch (SQLException e) { ck("ps fetchSize=2", false, e.toString() + " state=" + e.getSQLState()); }
            conn.commit();
            conn.setAutoCommit(true);
            try {
                try (Statement st = conn.createStatement()) {
                    st.setFetchSize(2);
                    int n = 0;
                    try (ResultSet rs = st.executeQuery("SELECT qty FROM extra ORDER BY qty")) { while (rs.next()) n++; }
                    ck("stmt fetchSize=2 autocommit=true", n == 5, "n=" + n);
                }
            } catch (SQLException e) { ck("stmt fetchSize=2 autocommit=true", false, e.toString() + " state=" + e.getSQLState()); }

            // scrollable result set
            try {
                try (Statement st = conn.createStatement(ResultSet.TYPE_SCROLL_INSENSITIVE, ResultSet.CONCUR_READ_ONLY);
                     ResultSet rs = st.executeQuery("SELECT qty FROM extra ORDER BY qty")) {
                    boolean ok = rs.last() && rs.getRow() == 5 && rs.getLong(1) == 4;
                    ck("scroll insensitive last()", ok, "row=" + rs.getRow());
                }
            } catch (SQLException e) { ck("scroll insensitive", false, e.toString()); }

            // generated keys
            try (Statement st = conn.createStatement()) {
                int n = st.executeUpdate("INSERT INTO extra VALUES ('2026-12-11 11:00:00','K',1.5,9,false)",
                        Statement.RETURN_GENERATED_KEYS);
                try (ResultSet gk = st.getGeneratedKeys()) {
                    ck("generated keys (expect empty ok)", gk != null, "n=" + n);
                    boolean any = gk.next();
                    System.out.println("  generatedKeys rows=" + any);
                }
            } catch (SQLException e) { ck("generated keys", false, e.toString() + " state=" + e.getSQLState()); }

            // typed setters
            try (PreparedStatement ps = conn.prepareStatement(
                    "SELECT count(*) FROM extra WHERE ok = ? AND qty > ? AND px < ? AND sym = ?")) {
                ps.setBoolean(1, true); ps.setInt(2, 1); ps.setFloat(3, 200f); ps.setString(4, "S2");
                try (ResultSet rs = ps.executeQuery()) { rs.next(); ck("setBoolean/Int/Float/String", rs.getLong(1) == 1, ""); }
            } catch (SQLException e) { ck("typed setters", false, e.toString() + " state=" + e.getSQLState()); }
            try (PreparedStatement ps = conn.prepareStatement("SELECT count(*) FROM extra WHERE qty > ?")) {
                ps.setNull(1, Types.BIGINT);
                try (ResultSet rs = ps.executeQuery()) { rs.next(); ck("setNull bigint (count 0)", rs.getLong(1) == 0, "got " + rs.getLong(1) + " wasNull=" + rs.wasNull()); }
            } catch (SQLException e) { ck("setNull", false, e.toString() + " state=" + e.getSQLState()); }
            try (PreparedStatement ps = conn.prepareStatement("SELECT sym, px, ok FROM extra ORDER BY qty LIMIT 1")) {
                try (ResultSet rs = ps.executeQuery()) { rs.next();
                    ck("getObject types", rs.getObject(1) instanceof String && rs.getObject(2) instanceof Double && rs.getObject(3) instanceof Boolean,
                        rs.getObject(1).getClass() + "," + rs.getObject(2).getClass() + "," + rs.getObject(3).getClass()); }
            } catch (SQLException e) { ck("getObject", false, e.toString()); }

            // metadata extras
            DatabaseMetaData m = conn.getMetaData();
            try { try (ResultSet rs = m.getPrimaryKeys(null, "public", "extra")) {
                int n = 0; while (rs.next()) n++;
                ck("getPrimaryKeys (0 expected, no PK concept)", n == 0, "n=" + n);
            } } catch (SQLException e) { ck("getPrimaryKeys", false, e.toString() + " " + e.getSQLState()); }
            try { try (ResultSet rs = m.getIndexInfo(null, "public", "extra", false, false)) {
                int n = 0; while (rs.next()) n++;
                System.out.println("  getIndexInfo rows=" + n);
                ck("getIndexInfo no-throw", true, "");
            } } catch (SQLException e) { ck("getIndexInfo", false, e.toString() + " " + e.getSQLState()); }
            try { try (ResultSet rs = m.getCatalogs()) {
                int n = 0; while (rs.next()) n++; ck("getCatalogs", n >= 1, "n=" + n);
            } } catch (SQLException e) { ck("getCatalogs", false, e.toString() + " " + e.getSQLState()); }
            try { try (ResultSet rs = m.getSchemas()) {
                List<String> s = new ArrayList<>(); while (rs.next()) s.add(rs.getString(1));
                ck("getSchemas cols", s.contains("public"), "" + s);
            } } catch (SQLException e) { ck("getSchemas", false, e.toString()); }
            try { try (ResultSet rs = m.getUDTs(null, "public", "%", null)) {
                System.out.println("  getUDTs ok");
                ck("getUDTs no-throw", true, "");
            } } catch (SQLException e) { ck("getUDTs", false, e.toString() + " " + e.getSQLState()); }
            try { try (ResultSet rs = m.getImportedKeys(null, "public", "extra")) {
                ck("getImportedKeys no-throw", true, "");
            } } catch (SQLException e) { ck("getImportedKeys", false, e.toString()); }
            System.out.println("  supportsBatchUpdates=" + m.supportsBatchUpdates()
                + " prod=" + m.getDatabaseProductName() + " " + m.getDatabaseProductVersion()
                + " driver=" + m.getDriverName() + " " + m.getDriverVersion()
                + " url=" + m.getURL() + " user=" + m.getUserName()
                + " maxCols=" + m.getMaxColumnsInTable());
            try { System.out.println("  iso=" + conn.getTransactionIsolation()); ck("getTransactionIsolation", conn.getTransactionIsolation() == Connection.TRANSACTION_READ_COMMITTED, ""); }
            catch (SQLException e) { ck("getTransactionIsolation", false, e.toString() + " " + e.getSQLState()); }
            try { ck("defaultTransactionIsolation", m.getDefaultTransactionIsolation() == Connection.TRANSACTION_READ_COMMITTED, "" + m.getDefaultTransactionIsolation()); }
            catch (SQLException e) { ck("getDefaultTransactionIsolation", false, e.toString() + " " + e.getSQLState()); }
            try { String kw = m.getSQLKeywords(); ck("getSQLKeywords", kw != null && !kw.isEmpty() && (kw.contains("analyse") || kw.contains("ANALYSE")), "len=" + (kw == null ? 0 : kw.length()) + " kw=" + kw); }
            catch (SQLException e) { ck("getSQLKeywords", false, e.toString() + " " + e.getSQLState()); }

            // savepoints
            conn.setAutoCommit(false);
            try {
                Savepoint sp = conn.setSavepoint("s1");
                try (Statement st = conn.createStatement()) {
                    st.executeUpdate("INSERT INTO extra VALUES ('2026-12-11 12:00:00','SP',1.0,1,true)");
                }
                conn.rollback(sp);
                conn.commit();
                try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery("SELECT count(*) FROM extra WHERE sym='SP'")) {
                    rs.next(); System.out.println("  savepoint rollback count=" + rs.getLong(1) + " (deviation: 1 = not undone)");
                    ck("savepoint cycle no-throw", true, "");
                }
            } catch (SQLException e) { ck("savepoint", false, e.toString() + " state=" + e.getSQLState()); }
            conn.setAutoCommit(true);

            // multi-statement via simple query + getMoreResults
            try (Statement st = conn.createStatement()) {
                boolean has = st.execute("SELECT qty FROM extra ORDER BY qty LIMIT 1");
                int total = 0;
                while (true) {
                    if (has) { try (ResultSet rs = st.getResultSet()) { while (rs.next()) total++; } }
                    if (!st.getMoreResults()) break;
                }
                ck("multi-result getMoreResults", total >= 1, "total=" + total);
            } catch (SQLException e) { ck("multi-result", false, e.toString()); }

            // setMaxRows / queryTimeout
            try (Statement st = conn.createStatement()) {
                st.setMaxRows(2);
                try (ResultSet rs = st.executeQuery("SELECT qty FROM extra ORDER BY qty")) {
                    int n = 0; while (rs.next()) n++;
                    ck("setMaxRows(2)", n == 2, "n=" + n);
                }
            } catch (SQLException e) { ck("setMaxRows", false, e.toString() + " " + e.getSQLState()); }
            ck("isValid", conn.isValid(1), "");
            ck("isReadOnly false-ish", !conn.isReadOnly(), "ro=" + conn.isReadOnly());
        }
        System.out.println(fail == 0 ? "ALL EXTRA JDBC PASS" : "EXTRA JDBC FAILURES=" + fail);
        System.exit(fail == 0 ? 0 : 1);
    }
}
