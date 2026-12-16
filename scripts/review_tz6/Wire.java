import java.sql.*;
public class Wire {
  public static void main(String[] a) throws Exception {
    Class.forName("org.postgresql.Driver");
    Connection c = DriverManager.getConnection(
      "jdbc:postgresql://127.0.0.1:19357/esuyo?user=esuyo&password=change-me&options=-c%20timezone=America%2FNew_York");
    String[] qs = {
      "SELECT pg_typeof(TIMESTAMPTZ '2024-06-15 12:00:00+00')::text, TIMESTAMPTZ '2024-06-15 12:00:00+00'",
      "SELECT pg_typeof(to_timestamp(0))::text, to_timestamp(0)",
      "SELECT pg_typeof(DATE '2024-06-15')::text, DATE '2024-06-15'",
      "SELECT pg_typeof(interval '1 day 02:03:04')::text, interval '1 day 02:03:04'",
      "SELECT pg_typeof(TIME '12:34:56')::text, TIME '12:34:56'"
    };
    for (String q : qs) {
      try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery(q)) {
        rs.next();
        Object v = rs.getObject(2);
        System.out.printf("JDBC %s | typeof=%s | getObject=%s (%s) | getString=%s%n",
          q.substring(0, Math.min(28,q.length())), rs.getString(1), v,
          v==null?"null":v.getClass().getSimpleName(), rs.getString(2));
      } catch (Exception e) { System.out.println("JDBC ERR " + q.substring(0,25) + " : " + e.getMessage()); }
    }
    // prepared statement with typed parameters (binary format)
    try (PreparedStatement ps = c.prepareStatement("SELECT pg_typeof(?)::text, (? + interval '1 day')::text")) {
      ps.setDate(1, java.sql.Date.valueOf("2024-06-15"));
      ps.setDate(2, java.sql.Date.valueOf("2024-06-15"));
      ResultSet rs = ps.executeQuery(); rs.next();
      System.out.println("JDBC PARAM date typeof=" + rs.getString(1) + " result=" + rs.getString(2));
    } catch (Exception e) { System.out.println("JDBC PARAM ERR " + e.getMessage()); }
    c.close();
  }
}
