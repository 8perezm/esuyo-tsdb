//! Durable tests for the self-contained compression foundation (§15 task 1).
//!
//! Every codec is round-tripped on every column type with NULL sentinels and
//! extremes, on empty/tiny/large sizes, and on adversarial input (truncation,
//! single-bit flips, huge declared row counts). A damaged image must return a
//! `CorruptColumnFile` error — never panic, allocate wildly or return bad
//! bytes.

use std::time::Instant;

use crate::types::{REAL_NULL_BITS, SYMBOL_NULL, TIMESTAMP_NULL};

use super::container::Container;
use super::manifest::Manifest;
use super::*;

fn next(seed: &mut u64) -> u64 {
    *seed = seed
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
    *seed >> 1
}

fn words_to_raw(words: &[u128], width: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(words.len() * width);
    for &w in words {
        bits::put_word(&mut out, w, width);
    }
    out
}

/// Type, width, representative values including each NULL sentinel and the
/// signed extremes (bit patterns, so no float equality is involved).
fn fixtures() -> Vec<(ColumnType, usize, Vec<u128>)> {
    let mut seed = 0x1234_5678_9abc_def0u64;
    let rand = |seed: &mut u64| -> u128 { next(seed) as u128 };
    vec![
        (ColumnType::Bool, 1, vec![0, 1, 0, 0, 1, 1, 0, 1]),
        (
            ColumnType::Short,
            2,
            vec![
                i16::MIN as u16 as u128,
                i16::MAX as u16 as u128,
                0,
                1,
                0x8001,
                7,
                (next(&mut seed) & 0xffff) as u128,
            ],
        ),
        (
            ColumnType::Int,
            4,
            vec![
                i32::MIN as u32 as u128,
                i32::MAX as u32 as u128,
                0,
                1,
                0xffff_ffff,
                9,
                next(&mut seed) as u128,
            ],
        ),
        (
            ColumnType::Long,
            8,
            vec![
                i64::MIN as u64 as u128,
                i64::MAX as u64 as u128,
                0,
                1,
                u64::MAX as u128,
                42,
                next(&mut seed) as u128,
            ],
        ),
        (
            ColumnType::Real,
            4,
            vec![
                REAL_NULL_BITS as u128,
                0,
                (-0.0f32).to_bits() as u128,
                0x7f80_0001, // a non-canonical NaN payload
                f32::MAX.to_bits() as u128,
                rand(&mut seed) & 0xffff_ffff,
            ],
        ),
        (
            ColumnType::Float,
            8,
            vec![
                f64::NAN.to_bits() as u128,
                0,
                (-0.0f64).to_bits() as u128,
                0x7ff0_0000_0000_0001, // another NaN payload
                f64::MAX.to_bits() as u128,
                rand(&mut seed),
            ],
        ),
        (
            ColumnType::Symbol,
            4,
            vec![SYMBOL_NULL as u128, 0, 1, 2, 1, 0, 0xffff_fffe, 3],
        ),
        (
            ColumnType::Timestamp,
            8,
            vec![
                TIMESTAMP_NULL as u64 as u128,
                0,
                1_700_000_000_000_000_000,
                1_700_000_000_000_000_001,
                i64::MAX as u64 as u128,
                123_456_789,
            ],
        ),
        (
            ColumnType::Numeric,
            8,
            vec![
                i64::MIN as u64 as u128,
                i64::MAX as u64 as u128,
                -1i64 as u64 as u128,
                0,
                1,
                123_456,
            ],
        ),
        (
            ColumnType::Numeric,
            16,
            vec![
                i128::MIN as u128,
                i128::MAX as u128,
                u128::MAX - 1,
                0,
                1,
                (u128::from(next(&mut seed)) << 64) | u128::from(next(&mut seed)),
            ],
        ),
        (
            ColumnType::Uuid,
            16,
            vec![
                0,
                u128::MAX,
                (u128::from(next(&mut seed)) << 64) | u128::from(next(&mut seed)),
                1,
            ],
        ),
    ]
}

#[test]
fn every_codec_round_trips_every_type_with_sentinels_and_extremes() {
    let mut checked = 0;
    for (ty, width, base) in fixtures() {
        // Repeat the fixture enough times to span several blocks; interleave
        // random values so DELTA/DICT see out-of-order input too.
        let mut seed = 0xfeed_faceu64;
        let mut words = Vec::new();
        for _ in 0..40 {
            words.extend_from_slice(&base);
            words.push(next(&mut seed) as u128);
        }
        let raw = words_to_raw(&words, width);
        let sentinel = null_sentinel(ty, width);
        for codec in [
            CodecId::BitPackFor,
            CodecId::DeltaBitPack,
            CodecId::DictBitPack,
            CodecId::Lz4Block,
        ] {
            let container = encode_with_codec(codec, 64, width, &raw, sentinel)
                .unwrap_or_else(|e| panic!("{ty:?}/{codec:?} encode failed: {e}"));
            let decoded = decode_column(codec, width, words.len() as u64, &container)
                .unwrap_or_else(|e| panic!("{ty:?}/{codec:?} decode failed: {e}"));
            assert_eq!(decoded, raw, "{ty:?}/{codec:?} changed bytes");
            assert_eq!(
                decoded,
                decode_column_parallel(codec, width, words.len() as u64, &container).unwrap(),
                "parallel/sequential decode disagree for {ty:?}/{codec:?}"
            );
            checked += 1;
        }
        // CONST on equal data and on an all-sentinel block (where present).
        let equal = vec![base[0]; 70];
        let equal_raw = words_to_raw(&equal, width);
        let container = encode_with_codec(CodecId::Const, 64, width, &equal_raw, sentinel).unwrap();
        assert_eq!(
            decode_column(CodecId::Const, width, 70, &container).unwrap(),
            equal_raw
        );
        if let Some(s) = sentinel {
            let nulls = vec![s; 70];
            let null_raw = words_to_raw(&nulls, width);
            let container =
                encode_with_codec(CodecId::Const, 64, width, &null_raw, sentinel).unwrap();
            assert_eq!(
                decode_column(CodecId::Const, width, 70, &container).unwrap(),
                null_raw
            );
            checked += 1;
        }
        checked += 1;
    }
    assert!(checked >= 50, "coverage check: {checked} codec/type cases");
}

#[test]
fn sizes_zero_one_seven_eight_and_multi_block() {
    let mut seed = 7u64;
    for rows in [0usize, 1, 7, 8, 262_145] {
        let words: Vec<u128> = (0..rows).map(|_| next(&mut seed) as u128).collect();
        let raw = words_to_raw(&words, 8);
        for codec in [
            CodecId::BitPackFor,
            CodecId::DeltaBitPack,
            CodecId::DictBitPack,
            CodecId::Lz4Block,
        ] {
            let container = encode_with_codec(codec, 8, 8, &raw, None).unwrap();
            let decoded = decode_column(codec, 8, rows as u64, &container).unwrap();
            assert_eq!(decoded, raw, "rows={rows}, {codec:?}");
            let decoded_par = decode_column_parallel(codec, 8, rows as u64, &container).unwrap();
            assert_eq!(decoded_par, raw, "parallel rows={rows}, {codec:?}");
        }
    }
}

#[test]
fn encoding_is_deterministic() {
    let raw = words_to_raw(&(0..300).map(|i| i as u128).collect::<Vec<_>>(), 8);
    for codec in [
        CodecId::BitPackFor,
        CodecId::DeltaBitPack,
        CodecId::Lz4Block,
    ] {
        let a = encode_with_codec(codec, 64, 8, &raw, Some(i64::MIN as u64 as u128)).unwrap();
        let b = encode_with_codec(codec, 64, 8, &raw, Some(i64::MIN as u64 as u128)).unwrap();
        assert_eq!(a, b, "non-deterministic output for {codec:?}");
    }
    let cfg = SuiteConfig {
        min_bytes: 0,
        ..DEFAULT_SUITE
    };
    let a = encode_column(ColumnType::Long, 8, &raw, &cfg).unwrap();
    let b = encode_column(ColumnType::Long, 8, &raw, &cfg).unwrap();
    assert_eq!(a, b);
}

#[test]
fn raw_fallback_and_min_bytes() {
    let tiny = words_to_raw(&[1, 2, 3], 8);
    assert_eq!(
        encode_column(ColumnType::Long, 8, &tiny, &DEFAULT_SUITE).unwrap(),
        EncodedColumn::Raw,
        "small columns must stay RAW (D10)"
    );
    let mut seed = 99u64;
    let noise: Vec<u128> = (0..20_000).map(|_| next(&mut seed) as u128).collect();
    let raw = words_to_raw(&noise, 8);
    let cfg = SuiteConfig {
        min_bytes: 0,
        ..DEFAULT_SUITE
    };
    assert_eq!(
        encode_column(ColumnType::Float, 8, &raw, &cfg).unwrap(),
        EncodedColumn::Raw,
        "incompressible floats must not expand"
    );
    let constant = words_to_raw(&vec![7u128; 20_000], 8);
    match encode_column(ColumnType::Long, 8, &constant, &cfg).unwrap() {
        EncodedColumn::Encoded { codec, flags, .. } => {
            assert_eq!(codec, CodecId::Const);
            assert!(flags.all_equal);
        }
        EncodedColumn::Raw => panic!("constant column must encode"),
    }
    // A file whose length is not a multiple of width is a hard error.
    assert!(encode_column(ColumnType::Long, 8, &[0u8; 7], &cfg).is_err());
}

#[test]
fn manifest_round_trip_and_strict_parsing() {
    let words: Vec<u128> = (0..200).map(|i| i as u128).collect();
    let raw = words_to_raw(&words, 8);
    let cfg = SuiteConfig {
        min_bytes: 0,
        ..DEFAULT_SUITE
    };
    let encoded = encode_column(ColumnType::Long, 8, &raw, &cfg).unwrap();
    let columns = vec![(1u32, encoded)];
    let manifest = Manifest::from_columns(200, cfg, &columns, &[8]).unwrap();
    let text = manifest.to_text();
    assert_eq!(Manifest::parse(&text).unwrap(), manifest);
    assert!(text.starts_with("C1 1 65536 200 1 "));
    assert_eq!(
        crc32c(manifest.canonical_body().as_bytes()),
        manifest.header_crc32c
    );

    // Every single-byte bit flip in a manifest is rejected.
    for i in 0..text.len() {
        let mut bad = text.as_bytes().to_vec();
        bad[i] ^= 1;
        let bad = String::from_utf8(bad).unwrap();
        assert!(
            Manifest::parse(&bad).is_err(),
            "manifest flip at byte {i} accepted"
        );
    }
    let mut extra = text.clone();
    extra.push_str("C 2 0 0 0 0 00000000\n");
    assert!(Manifest::parse(&extra).is_err());
    assert!(Manifest::parse("C1 99 65536 1 1 abcdef01\nC 1 5 0 8 8 00000000\n").is_err());
    assert!(Manifest::parse(&text.replace(" 200 1 ", " 201 1 ")).is_err());
    assert!(Manifest::parse(&text.replace("C 1", "C 9")).is_err()); // unknown codec
}

#[test]
fn manifest_file_io_and_corruption() {
    let dir = std::env::temp_dir().join(format!("esuyo-compress-test-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let cfg = DEFAULT_SUITE;
    let manifest = Manifest::from_columns(0, cfg, &[(1, EncodedColumn::Raw)], &[8]).unwrap();
    manifest.write_atomic(&dir).unwrap();
    let read = Manifest::read_from(&dir).unwrap().unwrap();
    assert_eq!(read, manifest);
    let path = dir.join(MANIFEST_FILE_NAME);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[0] ^= 1;
    std::fs::write(&path, bytes).unwrap();
    assert!(Manifest::read_from(&dir).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn truncated_and_bit_flipped_containers_are_errors() {
    let words: Vec<u128> = (0..40).map(|i| i as u128 * 7).collect();
    let raw = words_to_raw(&words, 8);
    let container =
        encode_with_codec(CodecId::BitPackFor, 8, 8, &raw, Some(u64::MAX as u128)).unwrap();
    for len in 0..container.len() {
        assert!(
            decode_column(CodecId::BitPackFor, 8, 40, &container[..len]).is_err(),
            "truncation to {len} bytes accepted"
        );
    }
    for i in 0..container.len() {
        let mut bad = container.clone();
        bad[i] ^= 1;
        assert!(
            decode_column(CodecId::BitPackFor, 8, 40, &bad).is_err(),
            "bit flip at byte {i} accepted"
        );
    }
    // A flipped container must not decode to different data through the
    // manifest cross-check either.
    let mut wrong_codec = container.clone();
    wrong_codec[12] = CodecId::DeltaBitPack.as_u32() as u8;
    assert!(decode_column(CodecId::BitPackFor, 8, 40, &wrong_codec).is_err());
}

#[test]
fn container_file_io_and_on_disk_corruption() {
    let dir = std::env::temp_dir().join(format!("esuyo-compress-cz-{}", std::process::id()));
    let _ = std::fs::create_dir_all(&dir);
    let words: Vec<u128> = (0..100).map(|i| i as u128).collect();
    let raw = words_to_raw(&words, 8);
    let bytes = container::build(CodecId::DeltaBitPack, 64, 100, 8, &raw, None).unwrap();
    let path = dir.join(cz_file_name(&crate::types::column_file_name("px")));
    container::write_file(&path, &bytes).unwrap();
    let read = container::read_file(&path).unwrap();
    assert_eq!(read, bytes);
    assert_eq!(
        decode_column(CodecId::DeltaBitPack, 8, 100, &read).unwrap(),
        raw
    );
    // Truncate into real block data (past the up-to-3 zero alignment bytes):
    // a file missing encoded bytes must be rejected, not silently decoded.
    let mut damaged = bytes.clone();
    damaged.truncate(damaged.len() / 2);
    std::fs::write(&path, damaged).unwrap();
    let read = container::read_file(&path).unwrap();
    assert!(decode_column(CodecId::DeltaBitPack, 8, 100, &read).is_err());
    let mut flipped = bytes.clone();
    flipped[70] ^= 0x40;
    std::fs::write(&path, flipped).unwrap();
    let read = container::read_file(&path).unwrap();
    assert!(decode_column(CodecId::DeltaBitPack, 8, 100, &read).is_err());
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn declared_lengths_cannot_drive_huge_allocations() {
    // A 64-byte header that claims u64::MAX rows: directory validation must
    // reject it before any decode buffer is allocated.
    let mut header = vec![0u8; 64];
    header[..8].copy_from_slice(CONTAINER_MAGIC);
    header[8..12].copy_from_slice(&1u32.to_le_bytes());
    header[12..16].copy_from_slice(&CodecId::BitPackFor.as_u32().to_le_bytes());
    header[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
    header[24..28].copy_from_slice(&64u32.to_le_bytes());
    header[28..32].copy_from_slice(&1u32.to_le_bytes());
    assert!(Container::parse(&header).is_err());

    // The same attack through the manifest: rows × width overflows u64.
    let text = format!(
        "C1 1 65536 {} 1 00000000\nC 1 2 0 {} 8 00000000\n",
        u64::MAX,
        u64::MAX
    );
    assert!(Manifest::parse(&text).is_err());
    assert!(Manifest::parse(&text.replace("00000000\n", "e3069283\n")).is_err());
}

#[test]
fn bench_tick_data_decode_vs_copy() {
    // Realistic-ish tick rows: 8-byte monotone ns timestamps, 4-byte symbol
    // ids from a small set, 8-byte prices, 4-byte sizes, 1-byte side flags.
    const ROWS: usize = 4 * 65_536;
    let mut seed = 2026u64;
    let mut ts = 1_700_000_000_000_000_000i64;
    let mut timestamps = Vec::with_capacity(ROWS);
    let mut symbols = Vec::with_capacity(ROWS);
    let mut prices = Vec::with_capacity(ROWS);
    let mut sizes = Vec::with_capacity(ROWS);
    let mut sides = Vec::with_capacity(ROWS);
    for _ in 0..ROWS {
        ts += 100 + (next(&mut seed) % 400) as i64;
        timestamps.push(ts as u128);
        symbols.push((next(&mut seed) % 8) as u128);
        // Prices cluster in a narrow dollar band (real f64 bit patterns, so
        // the LZ4 result reflects a realistic low-entropy mantissa/exponent).
        let price = 190.0 + (next(&mut seed) % 500) as f64 / 100.0;
        prices.push(price.to_bits() as u128);
        sizes.push((1 + next(&mut seed) % 100) as u128);
        sides.push((next(&mut seed) & 1) as u128);
    }

    let cases: Vec<(ColumnType, usize, Vec<u128>, Vec<CodecId>)> = vec![
        (
            ColumnType::Timestamp,
            8,
            timestamps,
            vec![
                CodecId::DeltaBitPack,
                CodecId::Lz4Block,
                CodecId::BitPackFor,
            ],
        ),
        (
            ColumnType::Symbol,
            4,
            symbols,
            vec![CodecId::DictBitPack, CodecId::Lz4Block, CodecId::BitPackFor],
        ),
        (
            ColumnType::Float,
            8,
            prices,
            vec![CodecId::Lz4Block, CodecId::Const],
        ),
        (
            ColumnType::Int,
            4,
            sizes,
            vec![CodecId::BitPackFor, CodecId::Lz4Block],
        ),
        (
            ColumnType::Bool,
            1,
            sides,
            vec![CodecId::BitPackFor, CodecId::Const],
        ),
    ];

    println!(
        "{:<10} {:<14} {:>10} {:>9} {:>12} {:>12} {:>8}",
        "type", "codec", "raw KiB", "ratio", "decode ms", "copy ms", "x copy"
    );
    for (ty, width, words, codecs) in cases {
        let raw = words_to_raw(&words, width);
        let sentinel = null_sentinel(ty, width);
        let mut copy_sink = vec![0u8; raw.len()];
        let iters = 8;
        let t0 = Instant::now();
        for _ in 0..iters {
            copy_sink.copy_from_slice(&raw);
        }
        let copy_ms = t0.elapsed().as_secs_f64() * 1000.0 / iters as f64;
        std::hint::black_box(&copy_sink);

        for codec in codecs {
            let Ok(container) = encode_with_codec(codec, DEFAULT_BLOCK_ROWS, width, &raw, sentinel)
            else {
                // CONST is inapplicable when values vary; that failure is the
                // expected outcome, not a benchmark result.
                continue;
            };
            let decoded = decode_column_parallel(codec, width, ROWS as u64, &container).unwrap();
            if decoded != raw {
                let at = decoded
                    .iter()
                    .zip(raw.iter())
                    .position(|(a, b)| a != b)
                    .unwrap_or(decoded.len().min(raw.len()));
                panic!(
                    "{codec:?} changed tick data at byte {at} (row {}): {:02x} vs {:02x}",
                    at / width,
                    decoded.get(at).copied().unwrap_or_default(),
                    raw.get(at).copied().unwrap_or_default()
                );
            }
            let t0 = Instant::now();
            for _ in 0..iters {
                std::hint::black_box(
                    decode_column_parallel(codec, width, ROWS as u64, &container).unwrap(),
                );
            }
            let decode_ms = t0.elapsed().as_secs_f64() * 1000.0 / iters as f64;
            println!(
                "{:<10} {:<14} {:>10} {:>9.3} {:>12.3} {:>12.3} {:>8.2}",
                format!("{ty:?}"),
                codec.name(),
                raw.len() / 1024,
                container.len() as f64 / raw.len() as f64,
                decode_ms,
                copy_ms,
                decode_ms / copy_ms.max(1e-9),
            );
        }
    }
    // The report is about honest numbers; no performance gate is asserted in
    // this unit test (§12 gates belong to task 10 and the 1B-row harness).
}

#[test]
fn codec_ids_and_flags_are_stable() {
    assert_eq!(CodecId::Raw.as_u32(), 0);
    assert_eq!(CodecId::Const.as_u32(), 1);
    assert_eq!(CodecId::BitPackFor.as_u32(), 2);
    assert_eq!(CodecId::DeltaBitPack.as_u32(), 3);
    assert_eq!(CodecId::DictBitPack.as_u32(), 4);
    assert_eq!(CodecId::Lz4Block.as_u32(), 5);
    assert!(CodecId::from_u32(6).is_err()); // reserved zstd id
    assert_eq!(ColumnFlags::from_bits(3).unwrap().to_bits(), 3);
    assert!(ColumnFlags::from_bits(4).is_err());
    assert_eq!(codec_crc("abc", &[b"x", b"y"]), crc32c(b"abcxy"));
}

/// Allocation-order hardening: a huge manifest row count beside a small
/// valid container must fail by cross-check, not by attempting a huge
/// allocation first (both decode paths).
#[test]
fn decode_rejects_huge_manifest_rows_against_small_container() {
    let raw = words_to_raw(&[7u128; 8], 8);
    let container = encode_with_codec(CodecId::Const, 65_536, 8, &raw, None).expect("encode const");
    for huge in [u64::MAX / 8, 1u64 << 40, 9] {
        assert!(
            matches!(
                decode_column(CodecId::Const, 8, huge, &container),
                Err(crate::Error::CorruptColumnFile(_))
            ),
            "sequential decode must reject manifest rows {huge}"
        );
        assert!(
            matches!(
                decode_column_parallel(CodecId::Const, 8, huge, &container),
                Err(crate::Error::CorruptColumnFile(_))
            ),
            "parallel decode must reject manifest rows {huge}"
        );
    }
    // Equal-but-absurd counts still cross-check (container disagrees).
    assert!(decode_column(CodecId::Const, 8, 0, &container).is_err());
}

/// A container forged with a huge declared row count but a directory too
/// small to justify it is rejected at parse, before any allocation.
#[test]
fn container_rejects_huge_declared_rows_with_tiny_directory() {
    let raw = words_to_raw(&[7u128; 8], 8);
    let mut container =
        encode_with_codec(CodecId::Const, 65_536, 8, &raw, None).expect("encode const");
    // Header row_count at offset 16 (u64), block_rows at 24.
    container[16..24].copy_from_slice(&((1u64 << 48).to_le_bytes()));
    assert!(Container::parse(&container).is_err());
    assert!(decode_column(CodecId::Const, 8, 1u64 << 48, &container).is_err());
    assert!(decode_column_parallel(CodecId::Const, 8, 1u64 << 48, &container).is_err());
}

/// Forged-CRC bit-width: take a valid BITPACK_FOR block, widen its declared
/// bit width beyond `8×width` (recomputing block + directory CRCs so the
/// forgery passes framing), and require a loud decode error, not a panic
/// or silently masked garbage presented as valid.
#[test]
fn decode_rejects_forged_bit_width_beyond_type_width() {
    let words: Vec<u128> = (0..64).map(|i| i as u128).collect();
    let raw = words_to_raw(&words, 2);
    let mut container =
        encode_with_codec(CodecId::BitPackFor, 65_536, 2, &raw, None).expect("encode bitpack");
    // Locate the single block via the directory and widen the declared
    // bit width (u16 after the `width`-byte bias; see bitpack.rs) to 200,
    // beyond the decoder's 128 maximum, then re-forge the block CRC in
    // the first directory entry so framing passes and only the codec's
    // own validation can reject it.
    let parsed = Container::parse(&container).expect("parse valid container");
    let entry = parsed.blocks()[0];
    container[entry.offset + 2] = 200;
    container[entry.offset + 3] = 0;
    let crc = crc32c(&container[entry.offset..entry.offset + entry.len]);
    container[64 + 16..64 + 20].copy_from_slice(&crc.to_le_bytes());
    let result = decode_column(CodecId::BitPackFor, 2, 64, &container);
    let result_par = decode_column_parallel(CodecId::BitPackFor, 2, 64, &container);
    assert!(
        result.is_err(),
        "forged bit width must error, got {result:?}"
    );
    assert!(result_par.is_err(), "parallel forged bit width must error");
}

/// Trailing garbage after the last block (with the container otherwise
/// valid) is damage and must be rejected at parse.
#[test]
fn container_rejects_trailing_bytes() {
    let raw = words_to_raw(&[3u128; 16], 4);
    let mut container =
        encode_with_codec(CodecId::Const, 65_536, 4, &raw, None).expect("encode const");
    container.extend_from_slice(&[1, 2, 3, 4, 5]);
    assert!(Container::parse(&container).is_err());
    assert!(decode_column(CodecId::Const, 4, 16, &container).is_err());
    // A flipped payload byte breaks the block CRC.
    let mut flipped =
        encode_with_codec(CodecId::Const, 65_536, 4, &raw, None).expect("encode const");
    let last = flipped.len() - 1;
    flipped[last] ^= 0xff;
    // Padding bytes at the tail are zero by construction; flipping a
    // non-padding byte must fail, flipping padding must also fail.
    assert!(decode_column(CodecId::Const, 4, 16, &flipped).is_err());
}
