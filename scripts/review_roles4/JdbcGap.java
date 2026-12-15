import java.sql.*;

public class JdbcGap {
    static final String[] TESTS = {
        "SELECT 1",
        "CREATE TABLE jg_t (a bigint)",
        "DROP TABLE jg_t",
        "CREATE SEQ",
        "GRANT",
        "CREATE ROLE",
        "ALTER ROLE",
        "DROP ROLE",
        "ALTER DEFAULT",
        "SET",
        "SHOW",
        "LISTEN",
        "EXPLAIN"
    };
    static String sql(String t) throws Exception {
        switch (t) {
            case "CREATE SEQ": return "CREATE SEQUENCE jg_seq";
            case "GRANT": return "GRANT SELECT ON jg_pt TO jg_r";
            case "CREATE ROLE": return "CREATE ROLE jg_r LOGIN PASSWORD 'pw'";
            case "ALTER ROLE": return "ALTER ROLE jg_r PASSWORD 'pw2'";
            case "DROP ROLE": return "DROP ROLE jg_r";
            case "ALTER DEFAULT": return "ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO jg_r";
            case "SET": return "SET application_name = 'x'";
            case "SHOW": return "SHOW server_version";
            case "LISTEN": return "LISTEN jg_ch";
            case "EXPLAIN": return "EXPLAIN SELECT a FROM jg_pt";
            default: return t;
        }
    }
    static void reset(Connection c, String t) throws Exception {
        try (Statement s = c.createStatement()) {
            try { s.execute("DROP ROLE IF EXISTS jg_r"); } catch (Exception e) {}
            if (t.equals("CREATE ROLE")) { }
            if (t.equals("ALTER ROLE") || t.equals("DROP ROLE") || t.equals("GRANT") || t.equals("ALTER DEFAULT")) {
                try { s.execute("CREATE ROLE jg_r LOGIN PASSWORD 'pw'"); } catch (Exception e) {}
                if (t.equals("DROP ROLE")) {}
            }
            if (t.equals("CREATE SEQ")) { try { s.execute("DROP SEQUENCE IF EXISTS jg_seq"); } catch (Exception e) {} }
            if (t.equals("CREATE TABLE")) { try { s.execute("DROP TABLE IF EXISTS jg_t"); } catch (Exception e) {} }
        }
    }
    public static void main(String[] a) throws Exception {
        String base = "jdbc:postgresql://127.0.0.1:19911/esuyo";
        String[] modes = {"extended", "simple"};
        for (String mode : modes) {
            System.out.println("=== mode " + mode + " ===");
            try (Connection c = DriverManager.getConnection(base + "?user=esuyo&preferQueryMode=" + mode)) {
                try (Statement st = c.createStatement()) {
                    st.execute("DROP TABLE IF EXISTS jg_pt");
                    st.execute("CREATE TABLE jg_pt (a bigint)");
                }
                for (String t : TESTS) {
                    String q = sql(t);
                    reset(c, t);
                    String res;
                    try (Statement st = c.createStatement()) {
                        boolean has = st.execute(q);
                        res = "ok";
                        if (has) { try (ResultSet rs = st.getResultSet()) { while (rs.next()) {} } }
                    } catch (SQLException e) {
                        res = "err " + e.getSQLState() + " " + e.getMessage().split("\n")[0];
                    }
                    String pres;
                    reset(c, t);
                    try (PreparedStatement ps = c.prepareStatement(q)) {
                        boolean has = ps.execute();
                        pres = "ok";
                        if (has) { try (ResultSet rs = ps.getResultSet()) { while (rs.next()) {} } }
                    } catch (SQLException e) {
                        pres = "err " + e.getSQLState() + " " + e.getMessage().split("\n")[0];
                    }
                    System.out.println(String.format("%-15s stmt=%-60s prep=%s", t, res, pres));
                }
            }
        }
    }
}
