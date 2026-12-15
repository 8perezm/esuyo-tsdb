import java.sql.*;

/** Real pgjdbc 42.7.4 DatabaseMetaData + PreparedStatement round trip.
 *  javac -cp postgresql.jar JdbcCheck.java
 *  java -cp .:postgresql.jar JdbcCheck PORT
 */
public class JdbcCheck {
    static void dump(String name, ResultSet rs) throws Exception {
        ResultSetMetaData md = rs.getMetaData();
        int n = md.getColumnCount();
        int count = 0;
        StringBuilder sample = new StringBuilder();
        while (rs.next()) {
            count++;
            if (count <= 2) {
                for (int i = 1; i <= Math.min(n, 8); i++) {
                    if (sample.length() > 0) sample.append(" | ");
                    sample.append(md.getColumnLabel(i)).append("=").append(rs.getString(i));
                }
            }
        }
        System.out.println("OK   " + name + " rows=" + count + " sample=" + sample);
    }

    public static void main(String[] args) throws Exception {
        String url = "jdbc:postgresql://127.0.0.1:" + args[0] + "/esuyo";
        Connection c = DriverManager.getConnection(url, "esuyo", "");
        System.out.println("CONNECTED " + c.getMetaData().getDatabaseProductVersion());
        DatabaseMetaData m = c.getMetaData();
        dump("getTables", m.getTables(null, "public", "%", new String[]{"TABLE", "VIEW"}));
        dump("getColumns", m.getColumns(null, "public", "trades", "%"));
        dump("getPrimaryKeys", m.getPrimaryKeys(null, "public", "trades"));
        dump("getIndexInfo", m.getIndexInfo(null, "public", "trades", false, false));
        dump("getImportedKeys", m.getImportedKeys(null, "public", "child"));
        dump("getTypeInfo", m.getTypeInfo());

        Statement s = c.createStatement();
        // Re-runnable against a reused data dir: clear any rows left by a
        // prior run before the fixed-key round-trip inserts.
        s.execute("DROP TABLE IF EXISTS jdbc_items");
        s.execute("CREATE TABLE jdbc_items (id LONG PRIMARY KEY, v SYMBOL)");
        PreparedStatement ps = c.prepareStatement("INSERT INTO jdbc_items VALUES (?,?)");
        ps.setLong(1, 1); ps.setString(2, "A"); ps.executeUpdate();
        ps.setLong(1, 2); ps.setString(2, "B"); ps.executeUpdate();
        ResultSet rs = c.createStatement().executeQuery("SELECT id,v FROM jdbc_items ORDER BY id");
        while (rs.next()) System.out.println("ROUNDTRIP " + rs.getLong(1) + " " + rs.getString(2));
        c.close();
        System.out.println("JDBC DONE");
    }
}
