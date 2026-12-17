//! Coverage-guided fuzz target: PG-wire framing + gateway payload
//! parsers. Bytes are decoded as a stream of PG frontend frames via
//! the gateway's `read_frame` (chunked, budget-charged), then each
//! payload goes through the same `parse_*` dispatch the gateway
//! session uses, plus the SCRAM client-first parser. Any panic is a
//! finding.
#![no_main]

use esuyo_tsdb::gateway::proto;
use libfuzzer_sys::fuzz_target;
use std::sync::OnceLock;
use tokio::io::BufReader;

fn runtime() -> &'static tokio::runtime::Runtime {
    static RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime")
    })
}

fuzz_target!(|data: &[u8]| {
    if data.is_empty() || data.len() > 65_536 {
        return;
    }
    let rt = runtime();
    rt.block_on(async {
        let mut reader = BufReader::new(std::io::Cursor::new(data.to_vec()));
        for _ in 0..16 {
            match proto::read_frame(&mut reader, proto::MAX_FRAME_BYTES).await {
                Ok(Some((tag, payload))) => {
                    match tag {
                        b'Q' => {
                            let _ = proto::parse_query(&payload);
                        }
                        b'P' => {
                            let _ = proto::parse_parse(&payload);
                        }
                        b'B' => {
                            let _ = proto::parse_bind(&payload);
                        }
                        b'D' => {
                            let _ = proto::parse_describe(&payload);
                        }
                        b'E' => {
                            let _ = proto::parse_execute(&payload);
                        }
                        b'C' => {
                            let _ = proto::parse_close(&payload);
                        }
                        _ => {}
                    }
                    let _ = proto::parse_parameter_status(&payload);
                    let _ = proto::parse_error_sqlstate(&payload);
                    let mut pos = 0usize;
                    let _ = proto::read_cstr(&payload, &mut pos);
                    let _ = proto::read_i16(&payload, &mut pos);
                    let _ = proto::read_i32(&payload, &mut pos);
                    let _ = proto::parse_client_first(&payload);
                    let _2 = proto::base64_decode(&String::from_utf8_lossy(&payload));
                }
                Ok(None) => break,
                Err(_) => break,
            }
        }
    });
});
