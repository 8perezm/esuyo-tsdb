import java.sql.*;
import java.util.*;

/**
 * tz9 F3 minimal reproducer (from review-tz8 F3 / scripts/review_tz4/JdbcTz.java:69,88-90).
 * Usage: java -cp .:postgresql-42.7.4.jar TZ9JdbcNpe <port> [user] [password]
 * Both forms bind a java.sql.Timestamp to a bare `SELECT ?` and read getObject(1).
 */
public class TZ9JdbcNpe {
    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(args[0]);
        String user = args.length > 1 ? args[1] : "esuyo";
        String passw = args.length > 2 ? args[2] : "change-me";
        String url = "jdbc:postgresql://127.0.0.1:" + port + "/esuyo?user=" + user + "&password=" + passw;
        try (Connection c = DriverManager.getConnection(url)) {
            try (PreparedStatement ps = c.prepareStatement("SELECT ?")) {
                ps.setObject(1, new Timestamp(1705320000000L));
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    System.out.println("meta-before-getObject type=" + rs.getMetaData().getColumnType(1)
                            + " typeName=" + rs.getMetaData().getColumnTypeName(1));
                    System.out.println("setObject-Timestamp getObject=" + rs.getObject(1));
                    System.out.println("columnType=" + rs.getMetaData().getColumnType(1)
                            + " typeName=" + rs.getMetaData().getColumnTypeName(1));
                }
            } catch (Throwable t) {
                System.out.println("setObject-Timestamp FAIL:");
                t.printStackTrace(System.out);
            }
            try (PreparedStatement ps = c.prepareStatement("SELECT ?")) {
                ps.setTimestamp(1, Timestamp.from(java.time.Instant.parse("2024-01-15T06:30:00Z")),
                        Calendar.getInstance(TimeZone.getTimeZone("Asia/Kolkata")));
                try (ResultSet rs = ps.executeQuery()) {
                    rs.next();
                    System.out.println("setTimestamp+Cal getObject=" + rs.getObject(1));
                }
            } catch (Throwable t) {
                System.out.println("setTimestamp+Cal FAIL:");
                t.printStackTrace(System.out);
            }
        }
    }
}
