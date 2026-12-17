//! Coverage-guided fuzz target: WAL record payload decoder.
//! Byte 0 selects the record kind; the rest is the payload. Decoded
//! records are re-encoded and re-decoded (round-trip): an encoder
//! panic on a decoder-produced value is as much a finding as a
//! decoder panic.
#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if data.is_empty() || data.len() > 65_536 {
        return;
    }
    let (kind, payload) = (data[0], &data[1..]);
    if let Ok(rec) = esuyo_tsdb::repl::record::decode_payload(kind, payload) {
        if let Ok(bytes) = esuyo_tsdb::repl::record::encode_payload(&rec) {
            let _ = esuyo_tsdb::repl::record::decode_payload(kind, &bytes);
        }
        let _ = esuyo_tsdb::repl::record::kind_byte_of(&rec);
    }
});
