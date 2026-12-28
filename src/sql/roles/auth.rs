use super::*;

// ---------------------------------------------------------------------------
// Password verifiers (SCRAM-SHA-256 + MD5 inner hash)
// ---------------------------------------------------------------------------

pub(crate) fn hex_encode(data: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(data.len() * 2);
    for b in data {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0xf) as usize] as char);
    }
    out
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub(crate) fn b64_encode(data: &[u8]) -> String {
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(B64[(n >> 18) as usize & 63] as char);
        out.push(B64[(n >> 12) as usize & 63] as char);
        if chunk.len() > 1 {
            out.push(B64[(n >> 6) as usize & 63] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(B64[n as usize & 63] as char);
        } else {
            out.push('=');
        }
    }
    out
}

pub(crate) fn b64_decode(s: &str) -> Option<Vec<u8>> {
    let mut vals = Vec::new();
    for c in s.bytes() {
        if c == b'=' {
            break;
        }
        let v = B64.iter().position(|&b| b == c)?;
        vals.push(v as u32);
    }
    let mut out = Vec::new();
    for chunk in vals.chunks(4) {
        let mut n: u32 = 0;
        for (i, v) in chunk.iter().enumerate() {
            n |= v << (18 - 6 * i);
        }
        out.push((n >> 16) as u8);
        if chunk.len() > 2 {
            out.push((n >> 8) as u8);
        }
        if chunk.len() > 3 {
            out.push(n as u8);
        }
    }
    Some(out)
}

/// Constant-time byte equality.
#[cfg(feature = "server")]
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    crate::rng::constant_time_eq(a, b)
}

/// Parsed SCRAM verifier components.
#[derive(Debug, Clone)]
pub struct ScramParts {
    pub salt: Vec<u8>,
    pub iterations: usize,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
}

pub fn parse_verifier(verifier: &str) -> Option<ScramParts> {
    // SCRAM-SHA-256$<iter>:<salt-b64>$<stored-b64>:<server-b64>
    let rest = verifier.strip_prefix("SCRAM-SHA-256$")?;
    let (iter_salt, keys) = rest.split_once('$')?;
    let (iter_s, salt_b64) = iter_salt.split_once(':')?;
    let (stored_b64, server_b64) = keys.split_once(':')?;
    Some(ScramParts {
        salt: b64_decode(salt_b64)?,
        iterations: iter_s.parse().ok()?,
        stored_key: b64_decode(stored_b64)?,
        server_key: b64_decode(server_b64)?,
    })
}

pub fn format_verifier(parts: &ScramParts) -> String {
    format!(
        "SCRAM-SHA-256${}:{}${}:{}",
        parts.iterations,
        b64_encode(&parts.salt),
        b64_encode(&parts.stored_key),
        b64_encode(&parts.server_key)
    )
}

/// RFC 4013 SASLprep for passwords, matching PostgreSQL's
/// `pg_saslprep`: normalize for SCRAM/cleartext comparison and fall back
/// to the original string when the input is prohibited/unassigned (as
/// PostgreSQL does so clients that skip SASLprep still interoperate).
#[cfg(feature = "server")]
pub fn saslprep_password(password: &str) -> String {
    match stringprep::saslprep(password) {
        Ok(prep) => prep.into_owned(),
        Err(_) => password.to_string(),
    }
}

#[cfg(feature = "server")]
fn saslprep_candidate_bytes(candidate: &[u8]) -> Vec<u8> {
    match std::str::from_utf8(candidate) {
        Ok(s) => saslprep_password(s).into_bytes(),
        Err(_) => candidate.to_vec(),
    }
}

/// Compare a presented cleartext password against a configured
/// plaintext password with SASLprep applied to both sides (constant
/// time).
#[cfg(feature = "server")]
pub fn cleartext_password_matches(expected_plain: &str, candidate: &[u8]) -> bool {
    let expected = saslprep_password(expected_plain);
    let got = saslprep_candidate_bytes(candidate);
    ct_eq(expected.as_bytes(), &got)
}

/// Role password policy (owner decision 2026-12-16): at least 12
/// characters (Unicode scalar count), with at least one letter
/// (Unicode alphabetic), at least one ASCII digit and at least one
/// symbol (a character that is neither alphanumeric, whitespace nor
/// control). Returns `Some(problem)` naming what is missing, or
/// `None` when the password satisfies the policy. The password text
/// itself is never included in the problem string.
pub fn password_policy_problem(password: &str) -> Option<String> {
    let mut missing: Vec<&str> = Vec::new();
    if password.chars().count() < 12 {
        missing.push("at least 12 characters");
    }
    if !password.chars().any(|c| c.is_alphabetic()) {
        missing.push("at least one letter");
    }
    if !password.chars().any(|c| c.is_ascii_digit()) {
        missing.push("at least one digit");
    }
    if !password
        .chars()
        .any(|c| !c.is_alphanumeric() && !c.is_whitespace() && !c.is_control())
    {
        missing.push("at least one symbol");
    }
    if missing.is_empty() {
        None
    } else {
        Some(format!(
            "passwords must be at least 12 characters long and contain at least one letter, one digit and one symbol (missing: {})",
            missing.join(", ")
        ))
    }
}

/// Enforce [`password_policy_problem`] for `CREATE/ALTER ROLE ...
/// PASSWORD`, as SQLSTATE 22023 (`InvalidParameterValue`).
pub fn validate_role_password(password: &str) -> Result<()> {
    match password_policy_problem(password) {
        Some(problem) => Err(Error::InvalidParameterValue(problem)),
        None => Ok(()),
    }
}

/// Startup warning for a *configured* (gateway/server/backend)
/// password that fails the role policy: log only, never refuse —
/// pre-existing deployments keep working while operators are told
/// to rotate. The password text is never logged.
pub fn warn_if_weak_configured_password(password: Option<&str>, what: &str) {
    if let Some(pw) = password {
        if let Some(problem) = password_policy_problem(pw) {
            crate::log_line!(
                "[esuyo] WARNING: the configured {what} password is weak ({problem}); \
                 startup continues, but rotate to a password that satisfies the policy"
            );
        }
    }
}

/// Verifiers for a `PASSWORD '<pw>'` literal in CREATE/ALTER ROLE.
/// A pre-supplied SCRAM verifier (`SCRAM-SHA-256$...`, PostgreSQL's
/// `password_encryption` output) is accepted unchanged and exempt
/// from the plaintext policy; it carries no MD5 inner hash, so MD5
/// login is unavailable for such a role (SCRAM/cleartext verify
/// against the verifier as usual). Any other literal is checked
/// against the policy (22023) and then hashed.
pub(super) fn verifiers_for_role_password(
    password: &str,
    username: &str,
) -> Result<(String, String)> {
    if let Some(rest) = password.strip_prefix("SCRAM-SHA-256$") {
        let _ = rest;
        if parse_verifier(password).is_some() {
            return Ok((password.to_string(), String::new()));
        }
        return Err(Error::InvalidParameterValue(
            "malformed SCRAM verifier in PASSWORD literal".to_string(),
        ));
    }
    validate_role_password(password)?;
    make_verifiers(password, username)
}

/// Build (scram verifier string, md5 inner hex) from a plaintext
/// password. Server-feature only (pbkdf2/sha2/hmac/md-5 crates); the
/// plaintext exists only for this call and is never stored.
#[cfg(feature = "server")]
pub fn make_verifiers(password: &str, username: &str) -> Result<(String, String)> {
    use digest::Digest as _;
    use digest::KeyInit as _;
    use hmac::{Hmac, Mac as _};
    let salt = crate::rng::fill_vec(16)
        .map_err(|e| Error::Repl(format!("cannot generate password salt: {e}")))?;
    let mut salted = vec![0u8; 32];
    let scram_password = saslprep_password(password);
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(
        scram_password.as_bytes(),
        &salt,
        ROLE_SCRAM_ITERATIONS as u32,
        &mut salted,
    );
    type H = Hmac<sha2::Sha256>;
    let mut client_key = H::new_from_slice(&salted).expect("hmac key any length");
    client_key.update(b"Client Key");
    let client_key = client_key.finalize().into_bytes();
    let stored = sha2::Sha256::digest(client_key).to_vec();
    let mut server_key = H::new_from_slice(&salted).expect("hmac key any length");
    server_key.update(b"Server Key");
    let server_key = server_key.finalize().into_bytes().to_vec();
    let verifier = format_verifier(&ScramParts {
        salt,
        iterations: ROLE_SCRAM_ITERATIONS,
        stored_key: stored,
        server_key,
    });
    let inner = <md5::Md5 as digest::Digest>::digest(format!("{password}{username}").as_bytes());
    Ok((verifier, hex_encode(&inner)))
}

#[cfg(not(feature = "server"))]
pub fn make_verifiers(_password: &str, _username: &str) -> Result<(String, String)> {
    Err(Error::Unsupported(
        "password verifiers require the `server` feature".into(),
    ))
}

/// Verify a presented cleartext password against a stored verifier
/// (recompute + constant-time compare of the stored key).
#[cfg(feature = "server")]
pub fn verify_cleartext(verifier: &str, candidate: &[u8]) -> bool {
    use digest::Digest as _;
    use digest::KeyInit as _;
    use hmac::{Hmac, Mac as _};
    let Some(parts) = parse_verifier(verifier) else {
        return false;
    };
    if parts.iterations == 0 || parts.iterations > 10_000_000 {
        return false;
    }
    let normalized = saslprep_candidate_bytes(candidate);
    let mut salted = vec![0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(
        &normalized,
        &parts.salt,
        parts.iterations as u32,
        &mut salted,
    );
    type H = Hmac<sha2::Sha256>;
    let mut client_key = H::new_from_slice(&salted).expect("hmac key any length");
    client_key.update(b"Client Key");
    let client_key = client_key.finalize().into_bytes();
    let stored = sha2::Sha256::digest(client_key);
    ct_eq(&stored, &parts.stored_key)
}

#[cfg(not(feature = "server"))]
pub fn verify_cleartext(_verifier: &str, _candidate: &[u8]) -> bool {
    false
}

/// Expected MD5 wire response (`md5` + md5(md5_hex + salt)) from the
/// stored inner hash — lets MD5 login authenticate against the
/// verifier without plaintext.
#[cfg(feature = "server")]
pub fn md5_wire_response(md5_hex: &str, salt: &[u8]) -> String {
    let mut input = md5_hex.as_bytes().to_vec();
    input.extend_from_slice(salt);
    format!(
        "md5{}",
        hex_encode(&<md5::Md5 as digest::Digest>::digest(&input))
    )
}

#[cfg(not(feature = "server"))]
pub fn md5_wire_response(_md5_hex: &str, _salt: &[u8]) -> String {
    String::new()
}
