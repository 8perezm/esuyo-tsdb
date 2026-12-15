import java.sql.*;
public class JdbcSqlLog {
  public static void main(String[] a) throws Exception {
    int port = Integer.parseInt(a[0]);
    String url = "jdbc:postgresql://127.0.0.1:" + port + "/esuyo?user=esuyo&loggerLevel=TRACE&loggerFile=" + a[1];
    try (Connection c = DriverManager.getConnection(url)) {
      DatabaseMetaData md = c.getMetaData();
      try (ResultSet rs = md.getPrimaryKeys(null, null, "rv_pk2")) { while (rs.next()) System.out.println("PK " + rs.getString(4) + " " + rs.getInt(5)); }
      try (ResultSet rs = md.getIndexInfo(null, null, "rv_pk2", false, false)) { while (rs.next()) System.out.println("IDX " + rs.getString("INDEX_NAME") + " " + rs.getString("COLUMN_NAME") + " " + rs.getString("ASC_OR_DESC")); }
    }
  }
}
