//! Regression: PostgreSQL binary NUMERIC results must use base-10000
//! groups (`NBASE = 10000`), not base-1000.  A client (psycopg/JDBC/libpq)
//! decodes four decimal digits per 16-bit group, so the old layout returned
//! corrupted values (e.g. 1.5 -> 1.05 and a 19-digit integer -> 25 digits).
//!
//! This test drives the real server over the extended protocol with binary
//! result format and decodes the bytes with an *independent* PG-spec decoder
//! written here, so it fails on the old encoding without relying on any
//! client library's numeric decoder.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use esuyo_tsdb::pg::{start, AuthMode, PgConfig};
use esuyo_tsdb::Engine;

fn cfg(listen: SocketAddr) -> PgConfig {
    PgConfig {
        listen,
        user: "esuyo".to_string(),
        auth: AuthMode::Trust,
        max_connections: 10,
        ..Default::default()
    }
}

fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = vec![kind];
    out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn cstr(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

fn rd16(p: &[u8], i: usize) -> u16 {
    u16::from_be_bytes([p[i], p[i + 1]])
}

/// Independent decoder of a PG binary numeric following `numeric_recv`:
/// value = sum(digit[i] * 10000^(weight - i)), sign in bit 14, dscale is
/// the number of displayed fractional decimal digits.
fn decode_pg_numeric(bytes: &[u8]) -> String {
    assert!(bytes.len() >= 8, "short numeric header");
    let ndigits = rd16(bytes, 0) as usize;
    let weight = i16::from_be_bytes([bytes[2], bytes[3]]) as i32;
    let sign = rd16(bytes, 4);
    let dscale = rd16(bytes, 6) as usize;
    assert_eq!(bytes.len(), 8 + ndigits * 2, "numeric length mismatch");
    assert!(sign == 0 || sign == 0x4000, "unexpected sign {sign:#x}");
    let digits: Vec<u32> = (0..ndigits)
        .map(|i| rd16(bytes, 8 + i * 2) as u32)
        .collect();
    let group = |exp: i32| -> u32 {
        let i = weight - exp;
        if i >= 0 && (i as usize) < ndigits {
            digits[i as usize]
        } else {
            0
        }
    };

    // Render integer groups (exponents weight..0) and fractional groups
    // (exponents -1..weight-ndigits+1), four decimal digits each.
    let mut int_part = String::new();
    if weight >= 0 {
        for exp in (0..=weight).rev() {
            let g = group(exp);
            if exp == weight {
                int_part.push_str(&g.to_string());
            } else {
                int_part.push_str(&format!("{g:04}"));
            }
        }
    } else {
        int_part.push('0');
    }
    let last_exp = weight - ndigits as i32 + 1;
    let mut frac_part = String::new();
    if ndigits as i32 > weight + 1 {
        for exp in (last_exp..=-1).rev() {
            frac_part.push_str(&format!("{:04}", group(exp)));
        }
    }
    let mut s = if frac_part.is_empty() {
        int_part
    } else {
        format!("{int_part}.{frac_part}")
    };
    // PG displays exactly `dscale` fractional digits (our vectors are
    // exact, so only trailing zeros need to be added).
    if let Some(dot) = s.find('.') {
        let have = s.len() - dot - 1;
        if dscale > have {
            s.push_str(&"0".repeat(dscale - have));
        }
    } else if dscale > 0 {
        s.push('.');
        s.push_str(&"0".repeat(dscale));
    }
    if sign == 0x4000 {
        s.insert(0, '-');
    }
    s
}

async fn read_msg(stream: &mut TcpStream) -> (u8, Vec<u8>) {
    let mut header = [0u8; 5];
    tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut header))
        .await
        .expect("header read")
        .expect("header");
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    assert!((4..=1 << 20).contains(&len), "bad message len {len}");
    let mut payload = vec![0u8; (len - 4) as usize];
    stream.read_exact(&mut payload).await.expect("payload");
    (header[0], payload)
}

async fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut msgs = Vec::new();
    loop {
        let m = read_msg(stream).await;
        let done = m.0 == b'Z';
        msgs.push(m);
        if done {
            return msgs;
        }
    }
}

/// Query one numeric column through Parse/Bind(binary)/Execute and return the
/// single DataRow's field bytes.
async fn binary_numeric(addr: SocketAddr, sql: &str) -> Vec<u8> {
    let mut stream = TcpStream::connect(addr).await.expect("connect");
    let mut body = 196_608i32.to_be_bytes().to_vec();
    body.extend_from_slice(&cstr("user"));
    body.extend_from_slice(&cstr("esuyo"));
    body.extend_from_slice(&cstr("database"));
    body.extend_from_slice(&cstr("esuyo"));
    body.push(0);
    let mut startup = ((body.len() + 4) as i32).to_be_bytes().to_vec();
    startup.extend_from_slice(&body);
    stream.write_all(&startup).await.expect("startup");
    assert!(read_until_ready(&mut stream)
        .await
        .iter()
        .any(|m| m.0 == b'Z'));

    let mut wire = frame(
        b'P',
        &[
            cstr("s").as_slice(),
            cstr(sql).as_slice(),
            &0i16.to_be_bytes(),
        ]
        .concat(),
    );
    wire.extend(frame(
        b'B',
        &[
            cstr("p").as_slice(),
            cstr("s").as_slice(),
            &0i16.to_be_bytes(),
            &0i16.to_be_bytes(),
            &1i16.to_be_bytes(), // one result column, BINARY format
            &1i16.to_be_bytes(),
        ]
        .concat(),
    ));
    wire.extend(frame(
        b'E',
        &[cstr("p").as_slice(), &0i32.to_be_bytes()].concat(),
    ));
    wire.extend(frame(b'S', &[]));
    stream.write_all(&wire).await.expect("wire");
    let msgs = read_until_ready(&mut stream).await;
    assert!(!msgs.iter().any(|m| m.0 == b'E'), "query failed: {msgs:?}");
    let row = msgs
        .iter()
        .find(|m| m.0 == b'D')
        .expect("DataRow")
        .1
        .clone();
    let ncols = rd16(&row, 0) as usize;
    assert_eq!(ncols, 1);
    let len = i32::from_be_bytes([row[2], row[3], row[4], row[5]]);
    assert!(len >= 0, "NULL numeric");
    row[6..6 + len as usize].to_vec()
}

#[tokio::test(flavor = "multi_thread")]
async fn numeric_binary_uses_base_10000_groups() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE nums (k INT, x NUMERIC)")
        .expect("create");
    for (k, lit) in [
        (1, "1.5"),
        (2, "-4611686018427388528"),
        (3, "123456789.123456789"),
        (4, "1.005"),
        (5, "0.00123"),
    ] {
        engine
            .execute(&format!("INSERT INTO nums VALUES ({k}, {lit})"))
            .unwrap_or_else(|e| panic!("insert {lit}: {e}"));
    }
    let handle = start(Arc::new(engine), cfg("127.0.0.1:0".parse().unwrap()))
        .await
        .expect("server");
    let addr = handle.local_addr();

    // These values have base-10000 digits >= 1000 (0x1388, 0x1203, ...),
    // which the old base-1000 encoder could never emit.
    let cases = [
        (1, 1.5f64),
        (2, -4611686018427388528.0),
        (3, 123_456_789.123_456_79),
        (5, 0.00123),
    ];
    for (k, expected) in cases {
        let sql = format!("SELECT x FROM nums WHERE k = {k}");
        let bytes = binary_numeric(addr, &sql).await;
        let decoded = decode_pg_numeric(&bytes);
        let val: f64 = decoded
            .parse()
            .unwrap_or_else(|_| panic!("decode {decoded}"));
        let tol = 1e-12 * expected.abs().max(1.0);
        assert!(
            (val - expected).abs() <= tol,
            "base-10000 decode: {decoded} != {expected}"
        );
    }
    // A genuine base-10000 group >= 1000 (0x1388 = 5000) must appear on
    // the wire; the old base-1000 encoder could never emit it.
    let bytes = binary_numeric(addr, "SELECT x FROM nums WHERE k = 1").await;
    assert!(
        bytes.windows(2).any(|w| w == [0x13, 0x88]),
        "no 5000 group: {bytes:?}"
    );

    // avg of a numeric is an unconstrained numeric; 1.5 used to arrive
    // as 1.05 over the binary protocol.
    let bytes = binary_numeric(addr, "SELECT avg(x) FROM nums WHERE k IN (1, 2)").await;
    let decoded = decode_pg_numeric(&bytes);
    let val: f64 = decoded
        .parse()
        .unwrap_or_else(|_| panic!("decode {decoded}"));
    assert!(
        (val - (-2305843009213693958.25)).abs() <= 1e-12 * 2.3e18,
        "avg decode: {decoded}"
    );

    handle.shutdown().await;
}
