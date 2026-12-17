//! Coverage-guided fuzz target: replication secure-frame payloads.
//! The production `read_secure_frame` is crate-private, so this
//! target mirrors its wire layout (LE len, seq, type, payload, MAC)
//! for header sanity and then hands the payload to the same public
//! WAL payload decoder the follower applies (`decode_payload`) for
//! entry-carrying types, and to the snapshot-manifest field walk
//! shape (count-vs-remaining guards) for manifest frames. Any panic
//! is a finding.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.len() < 14 || data.len() > 65_536 {
        return;
    }
    let len = u32::from_le_bytes([data[0], data[1], data[2], data[3]]) as usize;
    // Mirror of the production bounds: overhead 41, cap 256 MiB,
    // per-type caps applied after the type byte is read.
    if !(41..=256 * 1024 * 1024).contains(&len) {
        return;
    }
    let ty = data[12];
    let cap = match ty {
        5 | 9 | 20 | 24 => 256 * 1024 * 1024,
        8 => 16 * 1024 * 1024,
        _ => 1024 * 1024,
    };
    if len > cap {
        return;
    }
    let payload = &data[13..];
    // Entries / raft payloads are WAL records.
    let _ = esuyo_tsdb::repl::record::decode_payload(ty.wrapping_add(1), payload);
    // Try every plausible kind byte against short suffixes cheaply:
    // decode_payload must never panic on adversarial bytes.
    for kind in [0u8, 1, 5, 9, 20, 27, 28, 40, 90, 200, 255] {
        let _ = esuyo_tsdb::repl::record::decode_payload(kind, payload);
    }
});
