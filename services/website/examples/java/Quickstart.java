import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.LocalDateTime;
import java.util.Properties;

public class Quickstart {
    public static void main(String[] args) throws SQLException {
        String url = "jdbc:postgresql://"
                + System.getenv().getOrDefault("ESUYO_HOST", "127.0.0.1") + ":"
                + System.getenv().getOrDefault("ESUYO_PORT", "5432") + "/esuyo";
        Properties login = new Properties();
        login.setProperty("user", "esuyo");
        login.setProperty("password", System.getenv("ESUYO_PASSWORD"));

        try (Connection db = DriverManager.getConnection(url, login);
                Statement statement = db.createStatement()) {
            // Start from an empty table so that you can run the program again.
            statement.execute("DROP TABLE IF EXISTS readings");
            statement.execute("CREATE TABLE readings (ts TIMESTAMP, sensor SYMBOL, temperature DOUBLE)");

            try (PreparedStatement insert = db.prepareStatement("INSERT INTO readings VALUES (?, ?, ?)")) {
                add(insert, "2026-12-11T10:00", "boiler", 71.5);
                add(insert, "2026-12-11T10:20", "boiler", 73.5);
                add(insert, "2026-12-11T10:40", "freezer", -18.0);
                add(insert, "2026-12-11T11:10", "boiler", 74.0);
                add(insert, "2026-12-11T11:30", "freezer", -19.0);
                System.out.println("inserted " + insert.executeBatch().length + " rows");
            }

            System.out.println("hourly average:");
            try (ResultSet rows = statement.executeQuery(
                    "SELECT ts, sensor, avg(temperature) FROM readings SAMPLE BY 1h ORDER BY ts, sensor")) {
                while (rows.next()) {
                    System.out.println("  " + rows.getObject(1, LocalDateTime.class)
                            + " " + rows.getString(2) + " " + rows.getDouble(3));
                }
            }

            System.out.println("boiler since 10:15:");
            try (PreparedStatement query = db.prepareStatement(
                    "SELECT ts, temperature FROM readings WHERE sensor = ? AND ts >= ? ORDER BY ts")) {
                query.setString(1, "boiler");
                query.setObject(2, LocalDateTime.parse("2026-12-11T10:15"));
                try (ResultSet rows = query.executeQuery()) {
                    while (rows.next()) {
                        System.out.println("  " + rows.getObject(1, LocalDateTime.class)
                                + " " + rows.getDouble(2));
                    }
                }
            }

            try {
                statement.executeQuery("SELECT * FROM missing_table");
            } catch (SQLException error) {
                if (!"42P01".equals(error.getSQLState())) { // undefined table
                    throw error;
                }
                System.out.println("expected error " + error.getSQLState() + " " + error.getMessage());
            }
        }
    }

    private static void add(PreparedStatement insert, String ts, String sensor, double temperature)
            throws SQLException {
        insert.setObject(1, LocalDateTime.parse(ts));
        insert.setString(2, sensor);
        insert.setDouble(3, temperature);
        insert.addBatch();
    }
}
