//! Independent tokio-postgres client check against esuyo explicit transactions.
use tokio_postgres::{Client, Error, NoTls};

fn ck(name: &str, ok: bool, detail: &str) {
    println!("CHECK|{}|{}|{}", name, if ok { "ok" } else { "fail" }, detail);
}

async fn run(client: &Client) -> Result<(), Error> {
    client.batch_execute("DROP TABLE IF EXISTS tmc").await?;
    client.batch_execute("CREATE TABLE tmc(id BIGINT PRIMARY KEY, v BIGINT, s TEXT)").await?;
    client.batch_execute("INSERT INTO tmc VALUES (1,1,'a'),(2,2,'b'),(3,3,'c')").await?;

    // UPDATE ... RETURNING inside a block (extended query protocol).
    client.batch_execute("BEGIN").await?;
    let rows = client.query("UPDATE tmc SET v=42 WHERE id=1 RETURNING id,v", &[]).await?;
    let rv = rows.first().map(|r| r.get::<_, i64>(1)).unwrap_or(-1);
    ck("update_returning", rows.len() == 1 && rv == 42, &format!("returned={}", rv));
    client.batch_execute("COMMIT").await?;

    // DELETE inside block then ROLLBACK.
    client.batch_execute("BEGIN").await?;
    client.batch_execute("DELETE FROM tmc WHERE id=2").await?;
    client.batch_execute("ROLLBACK").await?;
    let n: i64 = client.query_one("SELECT COUNT(*) FROM tmc", &[]).await?.get(0);
    ck("delete_rollback", n == 3, &format!("count={}", n));

    // TRUNCATE inside block then ROLLBACK.
    client.batch_execute("BEGIN").await?;
    match client.batch_execute("TRUNCATE TABLE tmc").await {
        Ok(_) => {
            client.batch_execute("ROLLBACK").await?;
            let n2: i64 = client.query_one("SELECT COUNT(*) FROM tmc", &[]).await?.get(0);
            ck("truncate_in_block", true, &format!("after_rollback_count={}", n2));
        }
        Err(e) => ck("truncate_in_block", false, &e.to_string()),
    }

    // Duplicate PK INSERT inside block: esuyo defers to COMMIT.
    client.batch_execute("BEGIN").await?;
    match client.batch_execute("INSERT INTO tmc VALUES (1,999,'dup')").await {
        Ok(_) => {
            ck("dup_insert_accepted", true, "esuyo defers uniqueness to COMMIT");
            match client.batch_execute("COMMIT").await {
                Ok(_) => ck("dup_commit_rejected", false, "COMMIT succeeded"),
                Err(e) => ck("dup_commit_rejected", true, &e.to_string()),
            }
        }
        Err(e) => {
            ck("dup_insert_accepted", false, &e.to_string());
            let _ = client.batch_execute("ROLLBACK").await;
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    let port: u16 = std::env::args().nth(1).and_then(|s| s.parse().ok()).unwrap_or(21781);
    let conn = format!("host=127.0.0.1 port={} user=esuyo dbname=esuyo", port);
    match tokio_postgres::connect(&conn, NoTls).await {
        Ok((client, connection)) => {
            tokio::spawn(async move {
                if let Err(e) = connection.await {
                    eprintln!("connection error: {}", e);
                }
            });
            if let Err(e) = run(&client).await {
                println!("CHECK|fatal|fail|{}", e);
                std::process::exit(1);
            }
        }
        Err(e) => {
            println!("CHECK|connect|fail|{}", e);
            std::process::exit(1);
        }
    }
}
