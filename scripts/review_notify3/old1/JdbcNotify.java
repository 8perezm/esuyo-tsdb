import java.sql.*;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;

public class JdbcNotify {
    public static void main(String[] args) throws Exception {
        int port = Integer.parseInt(args.length > 0 ? args[0] : "19811");
        String url = "jdbc:postgresql://127.0.0.1:" + port + "/esuyo?user=esuyo";
        try (Connection c = DriverManager.getConnection(url)) {
            try (Statement s = c.createStatement()) {
                s.execute("LISTEN jdbcch");
            }
            // Trigger a notify from another connection.
            try (Connection n = DriverManager.getConnection(url);
                 Statement s2 = n.createStatement()) {
                s2.execute("NOTIFY jdbcch, 'jdbc-msg'");
            }
            Thread.sleep(400);
            PGConnection pg = c.unwrap(PGConnection.class);
            PGNotification[] notes = pg.getNotifications();
            boolean ok = false;
            if (notes != null) {
                for (PGNotification note : notes) {
                    System.out.println("NOTIFY ch=" + note.getName() + " payload=" + note.getParameter());
                    if ("jdbc-msg".equals(note.getParameter())) ok = true;
                }
            }
            System.out.println(ok ? "PASS jdbc getNotifications" : "FAIL jdbc getNotifications");
        }
    }
}
