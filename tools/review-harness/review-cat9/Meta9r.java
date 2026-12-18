import java.sql.*;
import java.util.*;
import java.util.concurrent.Callable;

// reviewer cat9: JDBC DatabaseMetaData matrix. usage: Meta9r <port> <user>
public class Meta9r {
    static int failures = 0;
    static void section(String name) { System.out.println("=== " + name + " ==="); }
    static void rows(ResultSet rs, int max) throws Exception {
        ResultSetMetaData md = rs.getMetaData();
        int n = md.getColumnCount();
        StringBuilder h = new StringBuilder();
        for (int i = 1; i <= n; i++) { if (i > 1) h.append("|"); h.append(md.getColumnLabel(i)); }
        System.out.println("COLS " + h);
        int c = 0;
        while (rs.next() && c < max) {
            StringBuilder b = new StringBuilder();
            for (int i = 1; i <= n; i++) { if (i > 1) b.append("|"); b.append(rs.getString(i)); }
            System.out.println("ROW " + b);
            c++;
        }
        System.out.println("ROWS " + c);
    }
    static void attempt(String name, Callable<ResultSet> fn) {
        section(name);
        try (ResultSet rs = fn.call()) { rows(rs, 200); }
        catch (Exception e) { failures++; System.out.println("ERROR " + e.getClass().getSimpleName() + ": " + e.getMessage()); }
    }
    public static void main(String[] a) throws Exception {
        String url = "jdbc:postgresql://127.0.0.1:" + a[0] + "/esuyo";
        try (Connection c = DriverManager.getConnection(url, a[1], "")) {
            DatabaseMetaData m = c.getMetaData();
            System.out.println("DRIVER " + m.getDriverName() + " " + m.getDriverVersion());
            try (Statement s = c.createStatement()) {
                s.execute("CREATE TABLE m9_t (id INT PRIMARY KEY, code TEXT, amt NUMERIC(12,2), parent INT)");
                s.execute("CREATE INDEX m9_code_idx ON m9_t (code)");
                s.execute("CREATE TABLE IF NOT EXISTS m9_p (id INT PRIMARY KEY)");
            } catch (Exception e) { System.out.println("SETUP_NOTE " + e.getMessage()); }
            String pub = null;
            try (ResultSet rs = m.getSchemas()) { while (rs.next()) if ("public".equals(rs.getString("TABLE_SCHEM"))) pub = rs.getString("TABLE_SCHEM"); }
            final String pubf = pub;
            attempt("getTables", () -> m.getTables(null, pubf, "%", null));
            attempt("getColumns", () -> m.getColumns(null, pubf, "m9_t", "%"));
            attempt("getPrimaryKeys", () -> m.getPrimaryKeys(null, pubf, "m9_t"));
            attempt("getIndexInfo", () -> m.getIndexInfo(null, pubf, "m9_t", false, false));
            attempt("getImportedKeys", () -> m.getImportedKeys(null, pubf, "m9_t"));
            attempt("getTypeInfo", () -> m.getTypeInfo());
            attempt("getSchemas", () -> m.getSchemas());
            attempt("getFunctions", () -> m.getFunctions(null, pubf, "%"));
        }
        System.out.println("META9R DONE failures=" + failures);
    }
}
