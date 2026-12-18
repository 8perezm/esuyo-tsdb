import java.sql.*;
import java.util.*;

/** pgjdbc DatabaseMetaData probe for constraints2 review. */
public class CatalogProbe2 {
    static String esc(String s) { return s == null ? "NULL" : s.replace("\n", " "); }

    public static void main(String[] args) throws Exception {
        String url = args[0], user = args[1], pass = args[2], table = args[3];
        Class.forName("org.postgresql.Driver");
        Connection c = DriverManager.getConnection(url, user, pass);
        DatabaseMetaData md = c.getMetaData();
        System.out.println("URL=" + url);
        System.out.println("PRODUCT=" + md.getDatabaseProductName() + " " + md.getDatabaseProductVersion());

        System.out.println("-- getColumns --");
        ResultSet rs = md.getColumns(null, "public", table, null);
        while (rs.next()) {
            System.out.println("COL|" + esc(rs.getString("COLUMN_NAME"))
                + "|" + rs.getInt("DATA_TYPE")
                + "|" + esc(rs.getString("TYPE_NAME"))
                + "|null=" + esc(rs.getString("IS_NULLABLE"))
                + "|def=" + esc(rs.getString("COLUMN_DEF"))
                + "|gen=" + esc(rs.getString("IS_GENERATEDCOLUMN"))
                + "|auto=" + esc(rs.getString("IS_AUTOINCREMENT")));
        }
        rs.close();

        System.out.println("-- getPrimaryKeys --");
        rs = md.getPrimaryKeys(null, "public", table);
        while (rs.next()) {
            System.out.println("PK|" + esc(rs.getString("COLUMN_NAME"))
                + "|" + esc(rs.getString("PK_NAME")));
        }
        rs.close();

        System.out.println("-- getIndexInfo --");
        rs = md.getIndexInfo(null, "public", table, false, false);
        while (rs.next()) {
            System.out.println("IDX|" + esc(rs.getString("INDEX_NAME"))
                + "|" + esc(rs.getString("COLUMN_NAME"))
                + "|unique=" + rs.getBoolean("NON_UNIQUE"));
        }
        rs.close();
        c.close();
    }
}
