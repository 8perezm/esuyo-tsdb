//! `SET` parameter-name validation (review-wirefuzz2 L2-3,
//! limits-batch item 3): PostgreSQL rejects an unrecognised
//! configuration parameter with `42704`, except custom variable
//! classes (any name containing a dot), which are stored. This
//! server previously accepted and stored every name silently, so
//! `SET nosuchparam = 'x'` took effect (and `SHOW` echoed it) and
//! an operator could believe a no-op setting (`SET
//! esuyo_repl_insecure_loopback = on`) had applied. Real clients
//! (psycopg, pgjdbc) send known PostgreSQL names plus `esuyo_*`
//! and dotted custom names — all of those must keep working.

#[cfg(feature = "server")]
mod wire {
    use std::sync::Arc;

    use esuyo_tsdb::pg::{start, AuthMode, PgConfig};
    use esuyo_tsdb::Engine;
    use tokio_postgres::{Client, Config, NoTls};

    async fn setup() -> (Client, esuyo_tsdb::pg::ServerHandle) {
        let engine = Arc::new(Engine::in_memory());
        let cfg = PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            auth: AuthMode::Trust,
            ..PgConfig::default()
        };
        let server = start(engine, cfg).await.expect("start pg");
        let addr = server.local_addr();
        let mut cfg = Config::new();
        cfg.host("127.0.0.1")
            .port(addr.port())
            .user("esuyo")
            .dbname("esuyo");
        let (client, connection) = cfg.connect(NoTls).await.expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        (client, server)
    }

    async fn code_of(client: &Client, sql: &str) -> Option<String> {
        match client.simple_query(sql).await {
            Ok(_) => None,
            Err(e) => e.code().map(|c| c.code().to_string()),
        }
    }

    #[tokio::test]
    async fn set_unknown_parameter_is_42704_but_known_and_custom_pass() {
        let (client, _server) = setup().await;

        // Unknown names: rejected like PostgreSQL, and not stored
        // (a following SHOW must not echo a stored value).
        assert_eq!(
            code_of(&client, "SET nosuchparam_xyz = 'x'")
                .await
                .as_deref(),
            Some("42704"),
            "SET of an unknown parameter must be 42704"
        );
        assert_eq!(
            code_of(&client, "SHOW nosuchparam_xyz").await.as_deref(),
            Some("42704"),
            "SHOW of an unknown parameter must be 42704"
        );

        // The L2-3 example: a startup-only replication knob must
        // not silently "take effect" via SET.
        assert_eq!(
            code_of(&client, "SET esuyo_repl_insecure_loopback = on")
                .await
                .as_deref(),
            Some("42704"),
            "SET esuyo_repl_insecure_loopback must be 42704"
        );

        // SET LOCAL of an unknown name is rejected too (even
        // outside a transaction block, where the SET LOCAL itself
        // would otherwise be a warned no-op).
        assert_eq!(
            code_of(&client, "SET LOCAL nosuchparam_xyz = 'x'")
                .await
                .as_deref(),
            Some("42704"),
            "SET LOCAL of an unknown parameter must be 42704"
        );

        // Accepted: custom dotted classes, every esuyo_* knob, and
        // the PostgreSQL user-context names real clients send.
        for sql in [
            "SET myapp.x = 'y'",
            "SET esuyo.consistency = 'eventual'",
            "SET esuyo_query_memory_limit = '0'",
            "SET esuyo_result_memory_limit = '0'",
            "SET esuyo_timestamp_precision = 9",
            "SET client_encoding = 'UTF8'",
            "SET application_name = 'set-validation-test'",
            "SET extra_float_digits = 2",
            "SET statement_timeout = 0",
            "SET lock_timeout = 0",
            "SET idle_in_transaction_session_timeout = 0",
            "SET search_path = 'public'",
            "SET standard_conforming_strings = on",
            "SET bytea_output = 'hex'",
            "SET datestyle = 'ISO, MDY'",
            "SET timezone = 'UTC'",
            "SET intervalstyle = 'postgres'",
            "SET transaction_isolation = 'read committed'",
            "SET default_transaction_read_only = off",
        ] {
            assert_eq!(code_of(&client, sql).await, None, "{sql} must be accepted");
        }
    }
}
