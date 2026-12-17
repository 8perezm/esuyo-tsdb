// Real-client check for the BACKUP 6th result column (review round 5).
// Compiled with: javac -cp <jdbc.jar> JdbcBackup5.java
// Run: java -cp .:<jdbc.jar> JdbcBackup5 <port> <sql>
import java.sql.*;

public class JdbcBackup5 {
    public static void main(String[] args) throws Exception {
        String url = "jdbc:postgresql://127.0.0.1:" + args[0] + "/esuyo";
        try (Connection c = DriverManager.getConnection(url, "esuyo", "");
             Statement st = c.createStatement()) {
            st.setQueryTimeout(120);
            boolean rows = st.execute(args[1]);
            if (!rows) { System.out.println("JDBC_NOROWS"); return; }
            try (ResultSet rs = st.getResultSet()) {
                ResultSetMetaData md = rs.getMetaData();
                StringBuilder sb = new StringBuilder("JDBC_COLS=" + md.getColumnCount());
                for (int i = 1; i <= md.getColumnCount(); i++) {
                    sb.append(" name").append(i).append('=').append(md.getColumnName(i));
                }
                System.out.println(sb);
                if (rs.next()) {
                    StringBuilder v = new StringBuilder("JDBC_ROW");
                    for (int i = 1; i <= md.getColumnCount(); i++) {
                        v.append(" c").append(i).append('=').append(rs.getString(i));
                    }
                    System.out.println(v);
                }
            }
        }
    }
}
