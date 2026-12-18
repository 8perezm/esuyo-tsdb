import java.sql.*;
import java.time.*;

/**
 * tz9 F3 probe: pgjdbc binding of temporal values against esuyo.
 * Usage: java -cp .:postgresql-42.7.4.jar TZ9JdbcProbe <port> [user] [password]
 * Prints one line per case; failures include the exception + first stack frames.
 */
public class TZ9JdbcProbe {
    static int pass = 0, fail = 0;

    static void report(String name, Runnable r) {
        try {
            r.run();
            System.out.println("CASE " + name + " OK");
            pass++;
        } catch (Throwable t) {
            fail++;
            System.out.println("CASE " + name + " FAIL " + t.getClass().getName() + ": " + t.getMessage());
            StackTraceElement[] st = t.getStackTrace();
            for (int i = 0; i < Math.min(6, st.length); i++) {
                System.out.println("    at " + st[i]);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(args[0]);
        String user = args.length > 1 ? args[1] : "esuyo";
        String passw = args.length > 2 ? args[2] : "change-me";
        String url = "jdbc:postgresql://127.0.0.1:" + port + "/esuyo?user=" + user + "&password=" + passw;
        try (Connection c = DriverManager.getConnection(url)) {
            try (Statement s = c.createStatement()) {
                s.execute("DROP TABLE IF EXISTS t3");
                s.execute("CREATE TABLE t3(id int primary key, ts timestamp, tz timestamptz, d date, tm time)");
            }
            report("string-control", () -> {
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO t3 VALUES (1, ?, NULL, NULL, NULL)")) {
                    ps.setString(1, "2024-06-15 12:00:00");
                    ps.executeUpdate();
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("setTimestamp", () -> {
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO t3 VALUES (2, ?, NULL, NULL, NULL)")) {
                    ps.setTimestamp(1, Timestamp.valueOf("2024-06-15 12:00:00"));
                    ps.executeUpdate();
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("setObject-LocalDateTime", () -> {
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO t3 VALUES (3, ?, NULL, NULL, NULL)")) {
                    ps.setObject(1, LocalDateTime.of(2024, 6, 15, 12, 0));
                    ps.executeUpdate();
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            // NB: ts is the designated timestamp column; ES rejects NULL
            // there (pre-existing limit), so every row carries a ts value.
            report("setObject-OffsetDateTime-timestamptz", () -> {
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO t3 VALUES (4, TIMESTAMP '2024-06-15 12:00:00', ?, NULL, NULL)")) {
                    ps.setObject(1, OffsetDateTime.of(2024, 6, 15, 12, 0, 0, 0, ZoneOffset.UTC));
                    ps.executeUpdate();
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("setObject-LocalDate", () -> {
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO t3 VALUES (5, TIMESTAMP '2024-06-15 12:00:00', NULL, ?, NULL)")) {
                    ps.setObject(1, LocalDate.of(2024, 6, 15));
                    ps.executeUpdate();
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("setTimestamp-timestamptz-col", () -> {
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO t3 VALUES (6, TIMESTAMP '2024-06-15 12:00:00', ?, NULL, NULL)")) {
                    ps.setTimestamp(1, Timestamp.valueOf("2024-06-15 12:00:00"));
                    ps.executeUpdate();
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("setObject-Timestamp-typed", () -> {
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO t3 VALUES (7, ?, NULL, NULL, NULL)")) {
                    ps.setObject(1, Timestamp.valueOf("2024-06-15 12:00:00"), Types.TIMESTAMP);
                    ps.executeUpdate();
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("where-setTimestamp", () -> {
                try (PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM t3 WHERE ts = ?")) {
                    ps.setTimestamp(1, Timestamp.valueOf("2024-06-15 12:00:00"));
                    try (ResultSet rs = ps.executeQuery()) { rs.next(); System.out.println("    where-count=" + rs.getLong(1)); }
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("select-bare-setTimestamp", () -> {
                try (PreparedStatement ps = c.prepareStatement("SELECT ?")) {
                    ps.setTimestamp(1, Timestamp.valueOf("2024-06-15 12:00:00"));
                    try (ResultSet rs = ps.executeQuery()) { rs.next(); System.out.println("    bare=" + rs.getString(1)); }
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("select-cast-tstz-setTimestamp", () -> {
                try (PreparedStatement ps = c.prepareStatement("SELECT ?::timestamptz")) {
                    ps.setTimestamp(1, Timestamp.valueOf("2024-06-15 12:00:00"));
                    try (ResultSet rs = ps.executeQuery()) { rs.next(); System.out.println("    cast=" + rs.getString(1)); }
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("where-tz-LocalDateTime", () -> {
                try (PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM t3 WHERE tz = ?")) {
                    ps.setObject(1, LocalDateTime.of(2024, 6, 15, 12, 0));
                    try (ResultSet rs = ps.executeQuery()) { rs.next(); System.out.println("    where-tz-count=" + rs.getLong(1)); }
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("insert-time-setTime", () -> {
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO t3 VALUES (8, TIMESTAMP '2024-06-15 12:00:00', NULL, NULL, ?)")) {
                    ps.setTime(1, Time.valueOf("12:30:00"));
                    ps.executeUpdate();
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("setObject-Timestamp-untyped", () -> {
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO t3 VALUES (10, ?, NULL, NULL, NULL)")) {
                    ps.setObject(1, Timestamp.valueOf("2024-06-15 12:00:00"));
                    ps.executeUpdate();
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("batch-setTimestamp", () -> {
                try (PreparedStatement ps = c.prepareStatement("INSERT INTO t3 VALUES (?, ?, NULL, NULL, NULL)")) {
                    for (int i = 0; i < 3; i++) {
                        ps.setInt(1, 20 + i);
                        ps.setTimestamp(2, Timestamp.valueOf("2024-06-15 12:00:00"));
                        ps.addBatch();
                    }
                    ps.executeBatch();
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            report("insert-date-setDate", () -> {
                try (PreparedStatement ps = c.prepareStatement(
                        "INSERT INTO t3 VALUES (9, TIMESTAMP '2024-06-15 12:00:00', NULL, ?, NULL)")) {
                    ps.setDate(1, Date.valueOf("2024-06-15"));
                    ps.executeUpdate();
                } catch (SQLException e) { throw new RuntimeException(e); }
            });
            try (Statement s = c.createStatement();
                 ResultSet rs = s.executeQuery("SELECT id, ts::text, tz::text, d::text FROM t3 ORDER BY id")) {
                while (rs.next()) {
                    System.out.println("ROW " + rs.getInt(1) + " ts=" + rs.getString(2)
                            + " tz=" + rs.getString(3) + " d=" + rs.getString(4));
                }
            }
        }
        System.out.println("SUMMARY pass=" + pass + " fail=" + fail);
    }
}
