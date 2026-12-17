//! tokio-postgres F2 probe: role DDL in an explicit block, staged-row order.
//! tokio-postgres 0.7.x has no notice-handler API (NoticeResponse is ignored),
//! so this checks state; WARNING/recap text is checked with psql + psycopg.
use tokio_postgres::{Client, Error, NoTls};

fn ck(name: &str, ok: bool, detail: &str) {
    println!("TOKIO|{}|{}|{}", name, if ok { "ok" } else { "fail" }, detail);
}

async fn one(client: &Client, sql: &str) -> Result<(), Error> {
    client.batch_execute(sql).await
}

async fn count(client: &Client, sql: &str) -> i64 {
    client.query_one(sql, &[]).await.map(|r| r.get::<_, i64>(0)).unwrap_or(-1)
}

#[tokio::main]
async fn main() {
    let port: u16 = std::env::args().nth(1).and_then(|s| s.parse().ok()).unwrap_or(22352);
    let conn = format!("host=127.0.0.1 port={} user=esuyo password=bootpw dbname=esuyo", port);
    match tokio_postgres::connect(&conn, NoTls).await {
        Ok((client, connection)) => {
            tokio::spawn(async move {
                if let Err(e) = connection.await { eprintln!("conn: {}", e); }
            });
            let role = format!("tokf2{}", std::process::id());
            let _ = one(&client, "DROP TABLE IF EXISTS tf2").await;
            let _ = one(&client, "CREATE TABLE tf2(id BIGINT PRIMARY KEY, s TEXT)").await;
            let _ = one(&client, "INSERT INTO tf2 VALUES (1,'seed')").await;
            let _ = one(&client, &format!("DROP ROLE IF EXISTS {}", role)).await;

            // Block 1: staged row before DDL, ROLLBACK -> row published, role survives.
            let _ = one(&client, "BEGIN").await;
            let _ = one(&client, "INSERT INTO tf2 VALUES (2,'before')").await;
            let ddl = one(&client, &format!("CREATE ROLE {} LOGIN PASSWORD 'F2!Passw0rd1'", role)).await;
            ck("create_role_in_block", ddl.is_ok(), &format!("{:?}", ddl.err().map(|e| e.to_string())));
            let _ = one(&client, "ROLLBACK").await;
            let n = count(&client, "SELECT COUNT(*) FROM tf2 WHERE id=2").await;
            let rex = count(&client, &format!("SELECT COUNT(*) FROM pg_roles WHERE rolname='{}'", role)).await;
            ck("staged_before_published", n == 1, &format!("rows={}", n));
            ck("role_survives_rollback", rex == 1, &format!("roles={}", rex));

            // Block 2: DDL then staged row after -> later row rolled back.
            let _ = one(&client, "BEGIN").await;
            let _ = one(&client, &format!("ALTER ROLE {} CONNECTION LIMIT 7", role)).await;
            let _ = one(&client, "INSERT INTO tf2 VALUES (3,'after')").await;
            let _ = one(&client, "ROLLBACK").await;
            let n2 = count(&client, "SELECT COUNT(*) FROM tf2 WHERE id=3").await;
            let lim = count(&client, &format!("SELECT rolconnlimit::bigint FROM pg_roles WHERE rolname='{}'", role)).await;
            ck("staged_after_rolled_back", n2 == 0, &format!("rows={}", n2));
            ck("alter_survives_rollback", lim == 7, &format!("connlimit={}", lim));
        }
        Err(e) => println!("TOKIO|connect|fail|{}", e),
    }
}
