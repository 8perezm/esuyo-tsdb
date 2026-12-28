use super::*;

/// SCRAM iteration count advertised and used.
pub(super) const SCRAM_ITERATIONS: usize = 4096;

/// Authentication modes selectable via `--auth`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthMode {
    /// SCRAM-SHA-256 (default).
    Scram,
    /// MD5 hashed password.
    Md5,
    /// Cleartext password.
    Cleartext,
    /// No authentication (loopback listeners only).
    Trust,
}

impl AuthMode {
    /// Parse `--auth` values: `scram`, `md5`, `cleartext`, `trust`.
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "scram" => Some(AuthMode::Scram),
            "md5" => Some(AuthMode::Md5),
            "cleartext" => Some(AuthMode::Cleartext),
            "trust" => Some(AuthMode::Trust),
            _ => None,
        }
    }

    /// Short name for diagnostics.
    pub fn as_str(self) -> &'static str {
        match self {
            AuthMode::Scram => "scram",
            AuthMode::Md5 => "md5",
            AuthMode::Cleartext => "cleartext",
            AuthMode::Trust => "trust",
        }
    }
}

/// Server configuration.
#[derive(Clone)]
pub struct PgConfig {
    /// Address to listen on.
    pub listen: SocketAddr,
    /// The single accepted user name.
    pub user: String,
    /// Password for the user (required unless `auth` is `Trust`).
    pub password: Option<String>,
    /// Authentication mode.
    pub auth: AuthMode,
    /// Maximum concurrent connections.
    pub max_connections: usize,
    /// Close connections idle for this many seconds (0 = disabled).
    /// This is a whole-connection idle timeout and stays OFF by
    /// default: application connection pools legitimately sit idle.
    pub idle_timeout_secs: u64,
    /// Per-frame read deadline in seconds (B1): once a frame header
    /// declares a body, the body must complete within this many
    /// seconds or the connection is closed and its declared-frame
    /// budget charge released. Unlike `idle_timeout_secs` this only
    /// applies *mid-frame*, so idle pooled connections (no frame in
    /// flight) are unaffected. Default 30 (`ESUYO_FRAME_READ_TIMEOUT_SECS`
    /// overrides, 0 = off).
    pub frame_read_timeout_secs: u64,
    /// Default per-statement timeout in milliseconds (0 = disabled),
    /// overridable per session with `SET statement_timeout`. The
    /// engine checks the deadline cooperatively at chunk granularity,
    /// so an expired statement stops within one chunk and the client
    /// gets SQLSTATE `57014`.
    pub statement_timeout_ms: u64,
    /// Default `idle_in_transaction_session_timeout` in milliseconds
    /// (0 = disabled, the default), used when the session has not set
    /// one (`SET` / `RESET` / startup option override it, including
    /// `0` to disable). While a session is idle inside a transaction
    /// block (waiting for the next message, including the
    /// failed-transaction state) longer than this, the connection is
    /// terminated FATAL `25P03` and the transaction rolled back.
    pub idle_in_transaction_timeout_ms: u64,
    /// Default `idle_session_timeout` in milliseconds (0 = disabled),
    /// used when the session has not set one. While a session is idle
    /// outside a transaction block longer than this, the connection
    /// is terminated FATAL `57P05`.
    pub idle_session_timeout_ms: u64,
    /// Maximum accepted query/parse message size in bytes (handler level).
    pub max_message_bytes: usize,
    /// Log every query to stderr.
    pub log_queries: bool,
    /// Replication state advertised via `ParameterStatus`/`SHOW`
    /// (`esuyo_*`); falls back to the engine's state when `None`.
    pub replication: Option<Arc<crate::repl::ReplState>>,
    /// COPY FROM lands invisibly in chunks of this many rows and
    /// publishes atomically at CopyDone; any failure discards all.
    pub copy_chunk_rows: usize,
    /// Operator-controlled directory for `COPY FROM/TO '<path>'`. `None`
    /// (the default) leaves both statements refused. When set, the
    /// directory is resolved and validated against the data dir at
    /// startup (must neither contain nor be inside it).
    pub copy_dir: Option<PathBuf>,
    /// Hard ceiling, in bytes, for one server-side COPY file. Enforced
    /// on the opened descriptor before reading and while writing.
    pub copy_file_max_bytes: u64,
    /// Per-query result-memory guard, in bytes. SELECT shapes that can
    /// be streamed stay bounded regardless of this value. For shapes
    /// that must materialise this only *rejects* an oversized result
    /// with SQLSTATE `53200` after it has been built — it does not
    /// bound the memory used to build it. `0` (the default) disables
    /// the guard entirely. Overridable per session with
    /// `SET esuyo_result_memory_limit`; a positive operator value is
    /// a ceiling non-superusers may only lower (else `42501`).
    pub result_memory_limit_bytes: u64,
    /// Per-statement materialisation budget in bytes (default 1 GiB).
    /// Unlike `result_memory_limit_bytes`, this guard runs *while* a
    /// query is built, so the offending statement is rejected before
    /// it can exhaust memory; SQLSTATE `53200`. Overridable per session
    /// with `SET esuyo_query_memory_limit` (`0` disables for superuser
    /// sessions); a positive operator value is a ceiling
    /// non-superusers may only lower (else `42501`).
    pub query_memory_limit_bytes: u64,
    /// Process-wide budget in bytes across all active statements
    /// (default 4 GiB; `0` disables).
    pub total_memory_limit_bytes: u64,
    /// Live subscription cut-off: lag behind `publish_seq` beyond this
    /// many commits ends the COPY cleanly so the client can reconnect from
    /// its cursor (PUBSUB design §7, D3). Default 100_000.
    pub subscription_lag_seq: u64,
    /// Live subscription cut-off: a subscriber lagging for this many
    /// seconds is ended cleanly (default 30). Set low in tests.
    pub subscription_lag_secs: u64,
    /// Maximum concurrent subscription producers (default 16). A stream
    /// beyond this is rejected `0A000` rather than starving the pool.
    pub subscription_max_producers: usize,
}

impl Debug for PgConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgConfig")
            .field("listen", &self.listen)
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .field("auth", &self.auth)
            .field("max_connections", &self.max_connections)
            .field("idle_timeout_secs", &self.idle_timeout_secs)
            .field("frame_read_timeout_secs", &self.frame_read_timeout_secs)
            .field("statement_timeout_ms", &self.statement_timeout_ms)
            .field(
                "idle_in_transaction_timeout_ms",
                &self.idle_in_transaction_timeout_ms,
            )
            .field("idle_session_timeout_ms", &self.idle_session_timeout_ms)
            .field("max_message_bytes", &self.max_message_bytes)
            .field("log_queries", &self.log_queries)
            .field("replication", &self.replication)
            .field("copy_chunk_rows", &self.copy_chunk_rows)
            .field("copy_dir", &self.copy_dir)
            .field("copy_file_max_bytes", &self.copy_file_max_bytes)
            .field("result_memory_limit_bytes", &self.result_memory_limit_bytes)
            .field("query_memory_limit_bytes", &self.query_memory_limit_bytes)
            .field("total_memory_limit_bytes", &self.total_memory_limit_bytes)
            .field("subscription_lag_seq", &self.subscription_lag_seq)
            .field("subscription_lag_secs", &self.subscription_lag_secs)
            .field(
                "subscription_max_producers",
                &self.subscription_max_producers,
            )
            .finish()
    }
}

impl Default for PgConfig {
    fn default() -> Self {
        PgConfig {
            listen: "127.0.0.1:5432"
                .parse()
                .unwrap_or_else(|_| SocketAddr::from(([127, 0, 0, 1], 5432))),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Scram,
            max_connections: 100,
            idle_timeout_secs: 0,
            frame_read_timeout_secs: frame_read_timeout_secs_from_env(),
            statement_timeout_ms: 0,
            idle_in_transaction_timeout_ms: 0,
            idle_session_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: None,
            copy_chunk_rows: 100_000,
            copy_dir: None,
            copy_file_max_bytes: 1024 * 1024 * 1024,
            result_memory_limit_bytes: 0,
            query_memory_limit_bytes: crate::sql::mem_budget::env_limit(
                crate::sql::mem_budget::QUERY_LIMIT_ENV,
            )
            .unwrap_or_else(crate::sql::mem_budget::default_query_limit),
            total_memory_limit_bytes: crate::sql::mem_budget::env_limit(
                crate::sql::mem_budget::TOTAL_LIMIT_ENV,
            )
            .unwrap_or_else(crate::sql::mem_budget::default_total_limit),
            subscription_lag_seq: 100_000,
            subscription_lag_secs: 30,
            subscription_max_producers: 16,
        }
    }
}

pub(super) struct EsuyoAuthSource {
    pub(super) user: String,
    pub(super) password: Option<String>,
    pub(super) mode: AuthMode,
    pub(super) engine: Option<Arc<Engine>>,
    /// Per-server secret (generated once at startup) keying the
    /// stable per-user SCRAM salts (M2-1): known and unknown users
    /// alike get the same salt on every connection for the life of
    /// this server process, so salt equality across connections
    /// cannot distinguish them. It is not derived from the password,
    /// so a disclosed salt enables no faster offline password check
    /// than an ordinary SCRAM transcript already does.
    pub(super) scram_salt_secret: Vec<u8>,
}

impl EsuyoAuthSource {
    /// Catalog role row for `user` (not the virtual bootstrap row).
    fn catalog_role(&self, user: &str) -> Option<crate::sql::roles::RoleDef> {
        let engine = self.engine.as_ref()?;
        engine.roles_snapshot().roles.get(user).cloned()
    }

    /// Mock SCRAM credentials (stable salt + fake password) for a
    /// user with no usable verifier: unknown, NOLOGIN, expired or
    /// passwordless roles all take this path so the exchange is
    /// indistinguishable from a wrong password (M-3/M2-1 + roles).
    fn mock_scram_secret(&self, presented_user: &str) -> ScramSecret {
        let password = self.password.clone().unwrap_or_default();
        let secret = if password.is_empty() {
            "esuyo-scram-mock-server-secret".to_string()
        } else {
            password.clone()
        };
        let (_, fake) = mock_scram_credentials(&secret, presented_user);
        let salt = stable_scram_salt(
            &self.scram_salt_secret,
            b"esuyo-scram-mock-salt:v1:",
            presented_user,
        );
        ScramSecret::SaltedPassword {
            salted_password: gen_salted_password(
                std::str::from_utf8(&fake).unwrap_or_default(),
                &salt,
                SCRAM_ITERATIONS,
            ),
            salt,
        }
    }
}

impl Debug for EsuyoAuthSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EsuyoAuthSource")
            .field("user", &self.user)
            .field("mode", &self.mode)
            .field("password", &"<redacted>")
            .finish()
    }
}

pub(super) fn random_bytes(n: usize) -> PgWireResult<Vec<u8>> {
    // OS RNG; fail closed (auth salts must never be predictable).
    crate::rng::fill_vec(n).map_err(|e| PgWireError::ApiError(Box::new(e)))
}

/// Deterministic mock credentials for an unknown user (M-3):
/// PostgreSQL answers SCRAM for a nonexistent role exactly as for a
/// real one - a salt derived deterministically from the username
/// (keyed by a server-side secret) and a stored key derived from a
/// fake password - so the message sequence *and* the PBKDF2 work are
/// indistinguishable from a wrong password for a real user. Only the
/// final proof check differs, which is the same `28P01` either way.
fn mock_scram_credentials(server_secret: &str, user: &str) -> (Vec<u8>, Vec<u8>) {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let mut mac =
        HmacSha256::new_from_slice(server_secret.as_bytes()).expect("hmac accepts any key length");
    mac.update(b"esuyo-scram-mock-salt:v1:");
    mac.update(user.as_bytes());
    let mut salt = mac.finalize().into_bytes().to_vec();
    salt.truncate(16);
    let mut mac =
        HmacSha256::new_from_slice(server_secret.as_bytes()).expect("hmac accepts any key length");
    mac.update(b"esuyo-scram-mock-password:v1:");
    mac.update(user.as_bytes());
    let fake_password = hex_lower(&mac.finalize().into_bytes());
    (salt, fake_password.into_bytes())
}

/// Stable per-user SCRAM salt (M2-1): HMAC of the username under
/// the per-server `secret`, domain-separated by `domain`, truncated
/// to 16 bytes. The same user gets the same salt on every
/// connection for the life of the server — for the configured user
/// (previously re-randomised per connection, which made it
/// distinguishable from the deterministic mock salt of an unknown
/// user) and for unknown users (PostgreSQL's mock-salt approach).
/// The secret is generated at startup and independent of any
/// password, so the salt itself is no password oracle.
pub(super) fn stable_scram_salt(secret: &[u8], domain: &[u8], user: &str) -> Vec<u8> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let mut mac = HmacSha256::new_from_slice(secret).expect("hmac accepts any key length");
    mac.update(domain);
    mac.update(user.as_bytes());
    let mut salt = mac.finalize().into_bytes().to_vec();
    salt.truncate(16);
    salt
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

#[async_trait]
impl AuthSource for EsuyoAuthSource {
    async fn get_password(&self, login: &LoginInfo) -> PgWireResult<Password> {
        let presented_user = login.user().unwrap_or_default().to_string();
        // Multi-user catalog roles authenticate against their stored
        // verifiers (never plaintext). Unknown/NOLOGIN/expired/
        // passwordless roles fall through to the mock-credentials
        // path below, indistinguishable from a wrong password.
        if let Some(def) = self.catalog_role(&presented_user) {
            let engine = self.engine.as_ref().expect("catalog role implies engine");
            if engine.role_can_login(&presented_user) {
                match self.mode {
                    AuthMode::Md5 => {
                        if let Some(hex) = &def.md5_hex {
                            let salt = random_bytes(4)?;
                            return Ok(Password::new(
                                Some(salt.clone()),
                                crate::sql::roles::md5_wire_response(hex, &salt).into_bytes(),
                            ));
                        }
                        // Passwordless: fall through to mock below.
                    }
                    AuthMode::Scram => {
                        // Unused (get_scram_secret is overridden); kept
                        // valid-shape for any fallback caller.
                        let salt = random_bytes(16)?;
                        return Ok(Password::new(Some(salt.clone()), vec![0u8; 32]));
                    }
                    AuthMode::Cleartext | AuthMode::Trust => {
                        return Ok(Password::new(None, Vec::new()));
                    }
                }
            }
        }
        let password = self.password.clone().unwrap_or_default();
        if presented_user != self.user {
            // Unknown user: never refuse early (that leaked existence
            // via the missing SCRAM challenge and ~8x faster replies,
            // M-3). Hand pgwire mock credentials of the same shape so
            // the exchange runs the full course and fails identically.
            return Ok(match self.mode {
                AuthMode::Scram => {
                    let secret = if password.is_empty() {
                        "esuyo-scram-mock-server-secret".to_string()
                    } else {
                        password.clone()
                    };
                    let (_, fake) = mock_scram_credentials(&secret, &presented_user);
                    // M2-1: mock salt stable per presented user under
                    // the same per-server secret as the known user's
                    // salt, so neither equality nor inequality across
                    // connections distinguishes known from unknown.
                    let salt = stable_scram_salt(
                        &self.scram_salt_secret,
                        b"esuyo-scram-mock-salt:v1:",
                        &presented_user,
                    );
                    Password::new(
                        Some(salt.clone()),
                        gen_salted_password(
                            std::str::from_utf8(&fake).unwrap_or_default(),
                            &salt,
                            SCRAM_ITERATIONS,
                        ),
                    )
                }
                AuthMode::Md5 => {
                    let salt = random_bytes(4)?;
                    let (_, fake) = mock_scram_credentials(&password, &presented_user);
                    let fake_str = std::str::from_utf8(&fake).unwrap_or_default();
                    Password::new(
                        Some(salt.clone()),
                        hash_md5_password(&presented_user, fake_str, &salt).into_bytes(),
                    )
                }
                AuthMode::Cleartext => {
                    let (_, fake) = mock_scram_credentials(&password, &presented_user);
                    Password::new(None, fake)
                }
                AuthMode::Trust => {
                    return Err(PgWireError::InvalidPassword(presented_user));
                }
            });
        }
        Ok(match self.mode {
            AuthMode::Scram => {
                // M2-1: stable per-user salt (see
                // `stable_scram_salt`), not re-randomised per
                // connection; roles: SASLprep the configured
                // password before deriving the salted password.
                let salt = stable_scram_salt(
                    &self.scram_salt_secret,
                    b"esuyo-scram-known-salt:v1:",
                    &self.user,
                );
                let password = crate::sql::roles::saslprep_password(&password);
                Password::new(
                    Some(salt.clone()),
                    gen_salted_password(&password, &salt, SCRAM_ITERATIONS),
                )
            }
            AuthMode::Md5 => {
                let salt = random_bytes(4)?;
                Password::new(
                    Some(salt.clone()),
                    hash_md5_password(&self.user, &password, &salt).into_bytes(),
                )
            }
            AuthMode::Cleartext => Password::new(None, password.into_bytes()),
            AuthMode::Trust => Password::new(None, Vec::new()),
        })
    }

    async fn verify_password(
        &self,
        login: &LoginInfo,
        presented_password: &[u8],
    ) -> PgWireResult<Option<()>> {
        let presented_user = login.user().unwrap_or_default().to_string();
        if self.catalog_role(&presented_user).is_some() {
            let engine = self.engine.as_ref().expect("catalog role implies engine");
            if engine.role_can_login(&presented_user)
                && engine.verify_role_cleartext(&presented_user, presented_password)
            {
                return Ok(None);
            }
            return Err(PgWireError::InvalidPassword(presented_user));
        }
        if presented_user == self.user
            && crate::sql::roles::cleartext_password_matches(
                self.password.as_deref().unwrap_or_default(),
                presented_password,
            )
        {
            return Ok(None);
        }
        Err(PgWireError::InvalidPassword(presented_user))
    }

    async fn get_scram_secret(&self, login: &LoginInfo) -> PgWireResult<(ScramSecret, Option<()>)> {
        let presented_user = login.user().unwrap_or_default().to_string();
        if let Some(_def) = self.catalog_role(&presented_user) {
            let engine = self.engine.as_ref().expect("catalog role implies engine");
            if engine.role_can_login(&presented_user) {
                if let Some(parts) = engine.role_scram_parts(&presented_user) {
                    return Ok((
                        ScramSecret::Verifier {
                            salt: parts.salt,
                            iterations: parts.iterations,
                            stored_key: parts.stored_key,
                            server_key: parts.server_key,
                        },
                        None,
                    ));
                }
            }
            // Same failure path for expired/passwordless catalog
            // roles: stable mock salt + fake password (M2-1).
            return Ok((self.mock_scram_secret(&presented_user), None));
        }
        if presented_user == self.user {
            let password = self.password.clone().unwrap_or_default();
            let password = crate::sql::roles::saslprep_password(&password);
            // M2-1: stable per-user salt, not re-randomised.
            let salt = stable_scram_salt(
                &self.scram_salt_secret,
                b"esuyo-scram-known-salt:v1:",
                &self.user,
            );
            return Ok((
                ScramSecret::SaltedPassword {
                    salted_password: gen_salted_password(&password, &salt, SCRAM_ITERATIONS),
                    salt,
                },
                None,
            ));
        }
        // Unknown user: mock credentials (M-3/M2-1), never an early
        // refusal or the recognisable constant dummy verifier.
        Ok((self.mock_scram_secret(&presented_user), None))
    }
}

pub(super) struct TrustStartupHandler {
    pub(super) provider: EsuyoParamProvider,
    pub(super) manager: Arc<ConnectionManager>,
    pub(super) generator: RandomPidSecretKeyGenerator,
}

#[async_trait]
impl StartupHandler for TrustStartupHandler {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if let PgWireFrontendMessage::Startup(ref startup) = message {
            protocol_negotiation(client, startup).await?;
            save_startup_parameters_to_metadata(client, startup);
            let (pid, secret_key) = self.generator.generate(client);
            client.set_pid_and_secret_key(pid, secret_key);
            let (pid, secret_key) = client.pid_and_secret_key();
            let (handle, guard) = self.manager.register(pid, secret_key);
            client
                .session_extensions()
                .insert::<Arc<ConnectionHandle>>(handle);
            client.session_extensions().insert::<ConnectionGuard>(guard);
            finish_authentication(client, &self.provider).await?;
        }
        Ok(())
    }
}

/// Presented username stashed for the auth-throttle bookkeeping
/// across pgwire's per-message startup rounds (M-4). Round 4: the
/// username is only *remembered* at Startup - no slot is reserved
/// and nothing sleeps before the credential check, so a correct
/// password always takes the fast path. The delay is claimed only
/// once the attempt has actually failed (see
/// `AuthThrottle::claim_failure`).
struct AuthAttemptUser(pub(super) String);

/// Marker set when a budget-full verified failure has finished its
/// horizon hold: handle_connection closes the socket without writing
/// any PostgreSQL error frame.
pub(super) struct SilentAuthDrop;

/// Dispatches startup handling to the concrete handler for the
/// configured auth mode.
pub(super) struct EnumStartupHandler {
    pub(super) inner: Arc<ServerInner>,
}

#[async_trait]
impl StartupHandler for EnumStartupHandler {
    async fn on_startup<C>(
        &self,
        client: &mut C,
        message: PgWireFrontendMessage,
    ) -> PgWireResult<()>
    where
        C: ClientInfo + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        // #165: PostgreSQL refuses connections whose startup packet
        // tries to set the read-only `is_superuser` GUC — via
        // `options=-c is_superuser=...` (any value, any case) or as
        // a direct startup parameter — with FATAL 55P02
        // `parameter "is_superuser" cannot be changed`, and the
        // spaced `-c is_superuser = on` form with 42601
        // `-c is_superuser requires a value` (measured on PG 16.16
        // and 18.7). Checked before any slot reservation/auth.
        if let PgWireFrontendMessage::Startup(startup) = &message {
            let refused = |code: &str, text: &str| {
                Err(PgWireError::UserError(Box::new(err_info(
                    code,
                    text.to_string(),
                ))))
            };
            if startup
                .parameters
                .keys()
                .any(|k| k.eq_ignore_ascii_case("is_superuser"))
            {
                return refused("55P02", "parameter \"is_superuser\" cannot be changed");
            }
            if let Some(options) = startup.parameters.get("options") {
                if options_have_bare_is_superuser(options) {
                    return refused("42601", "-c is_superuser requires a value");
                }
                if parse_options_param(options)
                    .iter()
                    .any(|(name, _)| name == "is_superuser")
                {
                    return refused("55P02", "parameter \"is_superuser\" cannot be changed");
                }
            }
            // Round 2 (F1): PostgreSQL refuses the connection when a
            // startup packet carries a bad integer-ms timeout value
            // (`options=-c statement_timeout=5sec`, a direct
            // `statement_timeout` parameter, ...) with FATAL 22023
            // and the SET error shape — measured on PG 16.16/18.7 —
            // and the spaced bare form (`-c statement_timeout = 5s`)
            // with 42601. The esuyo limit GUCs get the same refusal
            // instead of being seeded and then ignored by resolvers.
            fn esuyo_limit_bad(name: &str, value: &str) -> bool {
                match name {
                    "esuyo_query_memory_limit" | "esuyo_result_memory_limit" => {
                        crate::sql::mem_budget::parse_limit(value).is_none()
                    }
                    "esuyo_timestamp_precision" => {
                        !matches!(value.trim().trim_matches('\''), "6" | "9")
                    }
                    _ => false,
                }
            }
            for (key, value) in &startup.parameters {
                let name = key.to_ascii_lowercase();
                if crate::sql::session_guc::is_timeout_guc(&name) {
                    if let Err(e) =
                        crate::sql::session_guc::canonical_timeout_guc_value(&name, value)
                    {
                        return refused("22023", &e.message(&name, value));
                    }
                } else if esuyo_limit_bad(&name, value) {
                    return refused(
                        "22023",
                        &format!("invalid value for parameter \"{name}\": \"{value}\""),
                    );
                }
            }
            if let Some(options) = startup.parameters.get("options") {
                if let Some(bare) = options_bare_timeout_guc(options) {
                    return refused("42601", &format!("-c {bare} requires a value"));
                }
                for (name, value) in parse_options_param(options) {
                    if crate::sql::session_guc::is_timeout_guc(&name) {
                        if let Err(e) =
                            crate::sql::session_guc::canonical_timeout_guc_value(&name, &value)
                        {
                            return refused("22023", &e.message(&name, &value));
                        }
                    } else if esuyo_limit_bad(&name, &value) {
                        return refused(
                            "22023",
                            &format!("invalid value for parameter \"{name}\": \"{value}\""),
                        );
                    }
                }
            }
        }
        // Role login gate + per-role CONNECTION LIMIT, checked from
        // the startup packet BEFORE the inner handler runs: after
        // `finish_authentication` has sent AuthenticationOk +
        // ReadyForQuery an error frame arrives too late (the client
        // has already connected). Password modes enforce the login
        // gate in the AuthSource; trust mode has no AuthSource check,
        // so it is enforced here once roles exist.
        let startup_user = match &message {
            PgWireFrontendMessage::Startup(startup) => startup.parameters.get("user").cloned(),
            _ => None,
        };
        if let Some(user) = &startup_user {
            if matches!(self.inner.startup, StartupKind::Trust(_))
                && self.inner.engine.has_roles()
                && !self.inner.engine.role_can_login(user)
            {
                return Err(PgWireError::UserError(Box::new(err_info(
                    "28000",
                    format!("role \"{user}\" does not exist"),
                ))));
            }
            // Atomically reserve a CONNECTION LIMIT slot (R5-4): the
            // session is only counted once `session_state` registers
            // it, which happens after ReadyForQuery is sent — two
            // racing logins could otherwise both pass the check and
            // exceed the limit. The reservation guard transfers the
            // slot to the registered session (see `session_state`)
            // or releases it on auth failure/disconnect.
            if !self.inner.engine.reserve_role_connection(user) {
                return Err(PgWireError::UserError(Box::new(err_info(
                    "53300",
                    "sorry, too many clients already".to_string(),
                ))));
            }
            client
                .session_extensions()
                .insert::<RoleConnReservation>(RoleConnReservation {
                    engine: Arc::clone(&self.inner.engine),
                    user: user.clone(),
                    released: AtomicBool::new(false),
                });
        }
        // M-4: throttle repeated authentication failures. The delay
        // is keyed to the source IP (hard) and the presented username
        // (soft, capped low so an attacker cannot lock the legitimate
        // user out from another address). Trust mode has no password
        // to guess and is exempt.
        //
        // pgwire drives multi-round auth (SCRAM/MD5/cleartext) by
        // calling `on_startup` once per message: the Startup round
        // returns Ok with a challenge sent (state =
        // AuthenticationInProgress), the password round returns the
        // verdict. So: delay only on the Startup round, remember the
        // presented username in session extensions for later rounds,
        // count failures on Err, and count success only once the
        // handler leaves the authentication states.
        let throttle = &self.inner.auth_throttle;
        let throttled = self.inner.config.auth != AuthMode::Trust && throttle.enabled();
        let ip = client.socket_addr().ip();
        let is_startup = matches!(message, PgWireFrontendMessage::Startup(_));
        let presented_user = if is_startup {
            match &message {
                PgWireFrontendMessage::Startup(s) => {
                    s.parameters.get("user").cloned().unwrap_or_default()
                }
                _ => String::new(),
            }
        } else {
            client
                .session_extensions()
                .get::<AuthAttemptUser>()
                .map(|u| u.0.clone())
                .unwrap_or_default()
        };
        // Round 4: remember the presented username for the later
        // (password) rounds, but do NOT reserve/sleep here - that
        // pre-auth queue is what locked legitimate same-IP logins
        // behind an attacker's burst (B3 regression). The
        // credential check runs immediately; only a verified
        // failure below claims a (capped, staggered) delay before
        // its error is sent, and a correct password never waits.
        if throttled && is_startup {
            client
                .session_extensions()
                .insert::<AuthAttemptUser>(AuthAttemptUser(presented_user.clone()));
        }
        let result = match &self.inner.startup {
            StartupKind::Scram(h) => h.on_startup(client, message).await,
            StartupKind::Md5(h) => h.on_startup(client, message).await,
            StartupKind::Cleartext(h) => h.on_startup(client, message).await,
            StartupKind::Trust(h) => h.on_startup(client, message).await,
        };
        if throttled {
            match &result {
                Ok(()) => {
                    if !matches!(
                        client.state(),
                        pgwire::api::PgWireConnectionState::AwaitingStartup
                            | pgwire::api::PgWireConnectionState::AuthenticationInProgress
                    ) {
                        throttle.record_success(ip, &presented_user);
                    }
                }
                Err(_) => {
                    // The attempt actually failed: park its answer
                    // until the GCRA/backoff slot. The max_connections
                    // permit is released first so parked failures can
                    // never exhaust the connection pool, and the parked
                    // budget is tracked separately by the throttle.
                    match throttle.claim_failure(ip, &presented_user) {
                        crate::auth_throttle::FailureDecision::Delayed(wait, permit) => {
                            if !wait.is_zero() {
                                if let Some(slot) = client.session_extensions().get::<PermitSlot>()
                                {
                                    slot.release();
                                }
                                if let Some(res) =
                                    client.session_extensions().get::<RoleConnReservation>()
                                {
                                    res.release();
                                }
                                tokio::time::sleep(wait).await;
                            }
                            drop(permit);
                        }
                        crate::auth_throttle::FailureDecision::DropAfter(wait) => {
                            if let Some(slot) = client.session_extensions().get::<PermitSlot>() {
                                slot.release();
                            }
                            if let Some(res) =
                                client.session_extensions().get::<RoleConnReservation>()
                            {
                                res.release();
                            }
                            tokio::time::sleep(wait).await;
                            client
                                .session_extensions()
                                .insert::<SilentAuthDrop>(SilentAuthDrop);
                            return Err(PgWireError::ApiError(Box::new(std::io::Error::other(
                                "parked authentication drop",
                            ))));
                        }
                    }
                }
            }
        }
        result?;
        if matches!(
            client.state(),
            pgwire::api::PgWireConnectionState::ReadyForQuery
        ) {
            // Create the session state now so the role identity is
            // registered (and counted) for the connection's lifetime.
            let _ = session_state(&*client, &self.inner.engine);
            // Register only once ReadyForQuery: with SCRAM the wire
            // pid is assigned only after the SASL exchange, so
            // registering in an earlier auth round would give
            // pg_stat_activity a pid-0 row. `handle_sql`
            // also registers lazily on the first statement.
            register_pg_session(client);
        }
        Ok(())
    }
}
