import java.sql.*;
import java.time.*;
import java.util.*;

public class JdbcTz {
    static String meta(PreparedStatement ps) {
        try { ResultSetMetaData md = ps.getMetaData(); StringBuilder cols = new StringBuilder();
            if (md != null) for (int i=1;i<=md.getColumnCount();i++) cols.append(md.getColumnLabel(i)).append(":").append(md.getColumnType(i)).append("/").append(md.getColumnTypeName(i)).append(" ");
            return cols.toString();
        } catch (Exception e) { return "metaERR "+e; }
    }
    public static void main(String[] args) throws Exception {
        String url = "jdbc:postgresql://127.0.0.1:" + args[0] + "/esuyo";
        Class.forName("org.postgresql.Driver");
        Connection c = DriverManager.getConnection(url, "esuyo", "change-me");
        System.out.println("pgjdbc connected " + c.getMetaData().getDriverName() + " " + c.getMetaData().getDriverVersion());
        String[] queries = {
            "SELECT TIMESTAMPTZ '2024-01-15 17:00:00+00'",
            "SELECT TIME '06:30:15'",
            "SELECT TIMETZ '06:30:15+05:30'",
            "SELECT DATE '2024-01-15'",
            "SELECT interval '1 day 12:00:00'",
            "SELECT interval '1 mon 2 days 03:04:05'",
            "SELECT TIMESTAMP '2024-01-15 12:00:00'",
            "SELECT tz, tm, d FROM ac",
            "SELECT array_agg(tz) FROM ac",
            "SELECT array_agg(tm) FROM ac",
            "SELECT array_agg(d) FROM ac",
            "SELECT json_agg(tz) FROM ac",
            "SELECT to_json(TIMESTAMPTZ '2024-01-15 17:00:00+00')",
            "SELECT generate_series(TIMESTAMPTZ '2024-03-10 05:00:00+00', TIMESTAMPTZ '2024-03-10 08:00:00+00', interval '1 hour')"
        };
        for (String q : queries) {
            try (PreparedStatement ps = c.prepareStatement(q)) {
                String cols = meta(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        StringBuilder sb = new StringBuilder(q).append(" => ");
                        for (int i=1;i<=rs.getMetaData().getColumnCount();i++) {
                            Object o = rs.getObject(i);
                            sb.append("[").append(o==null?"null":o.getClass().getSimpleName()+":"+o).append("] ");
                            try { sb.append("(str=").append(rs.getString(i)).append(") "); } catch (Exception e2) { sb.append("(strERR ").append(e2).append(") "); }
                        }
                        System.out.println(sb + " meta=" + cols);
                    }
                }
            } catch (Exception e) {
                System.out.println(q + " ERR " + e);
            }
        }
        // typed getters on tstz/interval/time columns
        try (Statement st = c.createStatement(); ResultSet rs = st.executeQuery("SELECT TIMESTAMPTZ '2024-06-15 12:00:00+00' AS tz, interval '1 day' AS iv, TIME '06:30:15' AS tm, DATE '2024-01-15' AS d")) {
            while (rs.next()) {
                try { System.out.println("GET getTimestamp tz=" + rs.getTimestamp(1)); } catch (Exception e) { System.out.println("GET getTimestamp ERR "+e); }
                try { System.out.println("GET getTimestamp+Cal(Kolkata) tz=" + rs.getTimestamp(1, Calendar.getInstance(TimeZone.getTimeZone("Asia/Kolkata")))); } catch (Exception e) { System.out.println("GET getTimestampCal ERR "+e); }
                try { System.out.println("GET getObject OffsetDateTime tz=" + rs.getObject(1, OffsetDateTime.class)); } catch (Exception e) { System.out.println("GET ODT ERR "+e); }
                try { System.out.println("GET getTime tm=" + rs.getTime(3)); } catch (Exception e) { System.out.println("GET getTime ERR "+e); }
                try { System.out.println("GET getDate d=" + rs.getDate(4)); } catch (Exception e) { System.out.println("GET getDate ERR "+e); }
                try { System.out.println("GET interval as PGobject=" + rs.getObject(2)); } catch (Exception e) { System.out.println("GET interval ERR "+e); }
                try { System.out.println("GET interval getString=" + rs.getString(2)); } catch (Exception e) { System.out.println("GET interval str ERR "+e); }
            }
        } catch (Exception e) { System.out.println("GET block ERR "+e); }
        Object[][] params = {
            {"SELECT ?", OffsetDateTime.of(2024,1,15,12,0,0,0, ZoneOffset.ofHoursMinutes(5,30))},
            {"SELECT ?", LocalDateTime.of(2024,1,15,12,0)},
            {"SELECT ?", LocalTime.of(6,30,15)},
            {"SELECT ?", LocalDate.of(2024,1,15)},
            {"SELECT ?", Duration.ofDays(1)},
            {"SELECT ?", new java.sql.Timestamp(1705320000000L)},
            {"SELECT ?::timestamptz", OffsetDateTime.of(2024,1,15,12,0,0,0, ZoneOffset.ofHoursMinutes(5,30))},
            {"SELECT ?::interval", Duration.ofHours(26)},
        };
        for (Object[] p : params) {
            String q = (String)p[0];
            try (PreparedStatement ps = c.prepareStatement(q)) {
                ps.setObject(1, p[1]);
                String cols = meta(ps);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        Object o = rs.getObject(1);
                        System.out.println("PARAM " + p[1].getClass().getSimpleName() + " " + q + " => [" + (o==null?"null":o.getClass().getSimpleName()+":"+o) + "] getString=" + rs.getString(1) + " meta=" + cols);
                    }
                }
            } catch (Exception e) {
                System.out.println("PARAM " + p[1] + " ERR " + e);
            }
        }
        try (PreparedStatement ps = c.prepareStatement("SELECT ?")) {
            ps.setTimestamp(1, java.sql.Timestamp.from(Instant.parse("2024-01-15T06:30:00Z")), Calendar.getInstance(TimeZone.getTimeZone("Asia/Kolkata")));
            try (ResultSet rs = ps.executeQuery()) { while(rs.next()) System.out.println("PARAM setTimestamp+cal => " + rs.getObject(1) + " / " + rs.getString(1)); }
        } catch (Exception e) { System.out.println("PARAM setTimestamp ERR " + e); }
        try (PreparedStatement ps = c.prepareStatement("SELECT ?::timestamptz")) {
            ps.setTimestamp(1, java.sql.Timestamp.from(Instant.parse("2024-01-15T06:30:00Z")), Calendar.getInstance(TimeZone.getTimeZone("America/New_York")));
            try (ResultSet rs = ps.executeQuery()) { while(rs.next()) System.out.println("PARAM setTimestamp+calNY ::tstz => " + rs.getObject(1) + " / " + rs.getString(1)); }
        } catch (Exception e) { System.out.println("PARAM setTimestampNY ERR " + e); }
        // connection timezone property via URL? test in second connection
        c.close();
        try {
            Connection c2 = DriverManager.getConnection(url + "?currentSchema=public&options=-c%20timezone%3DAmerica%2FNew_York", "esuyo", "change-me");
            try (Statement st = c2.createStatement(); ResultSet rs = st.executeQuery("SHOW TIME ZONE")) { while(rs.next()) System.out.println("JDBC options timezone SHOW => " + rs.getString(1)); }
            c2.close();
        } catch (Exception e) { System.out.println("JDBC options conn ERR "+e); }
    }
}
