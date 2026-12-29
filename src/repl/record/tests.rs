use super::*;

#[test]
fn set_table_constraints_roundtrips() {
    let kind = RecordKind::SetTableConstraints {
        table: "events".to_string(),
        payload: "ESUYO_CONSTRAINTS_V1\nN:2\n".to_string(),
    };
    assert_eq!(kind_byte_of(&kind), KIND_SET_TABLE_CONSTRAINTS);
    let payload = encode_payload(&kind).expect("encode");
    let back = decode_payload(KIND_SET_TABLE_CONSTRAINTS, &payload).expect("decode");
    assert_eq!(format!("{back:?}"), format!("{kind:?}"));
    // Oversized payloads are refused at encode (forged frames at
    // decode are refused too).
    let huge = RecordKind::SetTableConstraints {
        table: "events".to_string(),
        payload: "x".repeat(1024 * 1024 + 1),
    };
    assert!(encode_payload(&huge).is_err());
}

#[test]
fn append_decode_rejects_rows_beyond_payload() {
    // Regression (Finding 7): rows=u32::MAX in a tiny payload
    // used to attempt a 34 GiB Vec allocation and abort.
    let mut p = Vec::new();
    w_str(&mut p, "t");
    w_str(&mut p, "2026.12.11");
    w_u64(&mut p, 0);
    w_u32(&mut p, u32::MAX);
    w_u32(&mut p, 1);
    p.push(TAG_LONG);
    assert!(decode_payload(KIND_APPEND, &p).is_err());
}

#[test]
fn drop_function_long_signature_roundtrips() {
    // Review N2: signatures over the pre-fix 1024-byte cap
    // (e.g. a legacy ~200-parameter function) must encode and
    // decode so the function stays droppable.
    let sig = vec!["bigint"; 200].join(",");
    assert!(sig.len() > 1024);
    let rec = RecordKind::DropFunction {
        name: "many200".to_string(),
        signature: sig.clone(),
    };
    let bytes = encode_payload(&rec).expect("encode oversized signature");
    let back = decode_payload(KIND_DROP_FUNCTION, &bytes).expect("decode");
    match back {
        RecordKind::DropFunction { name, signature } => {
            assert_eq!(name, "many200");
            assert_eq!(signature, sig);
        }
        other => panic!("expected DropFunction, got {other:?}"),
    }
}

#[test]
fn append_decode_rejects_rows_beyond_per_tag_payload() {
    // 100 rows fit the 1 B/row global check for one column but
    // not the 8 B/row a LONG column needs.
    let mut p = Vec::new();
    w_str(&mut p, "t");
    w_str(&mut p, "2026.12.11");
    w_u64(&mut p, 0);
    w_u32(&mut p, 100);
    w_u32(&mut p, 1);
    p.push(TAG_LONG);
    p.extend_from_slice(&[0u8; 50]);
    assert!(decode_payload(KIND_APPEND, &p).is_err());
}

#[test]
fn tx_records_roundtrip() {
    let date = Date::parse("2026.12.11").expect("date");
    let cases: Vec<(u8, RecordKind)> = vec![
        (
            KIND_TX_BEGIN,
            RecordKind::TxBegin {
                txid: 42,
                table: "trades".to_string(),
                schema_version: 1,
                purpose: TxPurpose::Copy,
            },
        ),
        (
            KIND_TX_CHUNK,
            RecordKind::TxChunk {
                txid: 42,
                chunk_seq: 3,
                partitions: vec![TxPartitionChunk {
                    date,
                    placement: TxPlacement::Segment,
                    start_row: 7,
                    columns: vec![
                        ColumnData::Timestamp(vec![10, 20]),
                        ColumnData::SymbolStr(vec![Some("AAPL".into()), None]),
                        ColumnData::Float(vec![1.5, 2.5]),
                    ],
                }],
            },
        ),
        (
            KIND_TX_COMMIT,
            RecordKind::TxCommit {
                txid: 42,
                table: "trades".to_string(),
                schema_version: 1,
                partitions: vec![
                    TxPartitionCommit {
                        date,
                        placement: TxPlacement::InPlace,
                        start_row: 5,
                        row_count: 9,
                    },
                    TxPartitionCommit {
                        date: Date::parse("2026.12.12").expect("date"),
                        placement: TxPlacement::NewPartition,
                        start_row: 0,
                        row_count: 2,
                    },
                ],
            },
        ),
        (KIND_TX_ABORT, RecordKind::TxAbort { txid: 42 }),
    ];
    for (byte, kind) in cases {
        assert_eq!(kind_byte_of(&kind), byte);
        let payload = encode_payload(&kind).expect("encode");
        let back = decode_payload(byte, &payload).expect("decode");
        assert_eq!(format!("{back:?}"), format!("{kind:?}"), "kind {byte}");
    }
}

#[test]
fn seal_partition_fence_roundtrip_and_legacy_decode() {
    let date = Date::parse("2026.12.10").expect("date");
    // Fenced record round-trips the pair.
    let fenced = RecordKind::SealPartition {
        table: "trades".to_string(),
        date,
        target_rows: Some(42),
        expected_epoch: Some(3),
    };
    let payload = encode_payload(&fenced).expect("encode fenced");
    let back = decode_payload(KIND_SEAL_PARTITION, &payload).expect("decode fenced");
    assert_eq!(format!("{back:?}"), format!("{fenced:?}"));
    // Legacy payload (table + date only, no trailing flag)
    // decodes as an unfenced record.
    let mut legacy = Vec::new();
    w_str(&mut legacy, "trades");
    w_str(&mut legacy, "2026.12.10");
    match decode_payload(KIND_SEAL_PARTITION, &legacy).expect("legacy decode") {
        RecordKind::SealPartition {
            target_rows,
            expected_epoch,
            ..
        } => {
            assert_eq!(target_rows, None);
            assert_eq!(expected_epoch, None);
        }
        other => panic!("expected SealPartition, got {other:?}"),
    }
    // Half-specified fences are rejected at encode; unknown
    // flags and truncated fences at decode.
    let half = RecordKind::SealPartition {
        table: "trades".to_string(),
        date,
        target_rows: Some(42),
        expected_epoch: None,
    };
    assert!(encode_payload(&half).is_err());
    let mut bad_flag = legacy.clone();
    bad_flag.push(7u8);
    assert!(decode_payload(KIND_SEAL_PARTITION, &bad_flag).is_err());
    assert!(decode_payload(KIND_SEAL_PARTITION, &payload[..payload.len() - 3]).is_err());
}

#[test]
fn seq_records_roundtrip_n4b() {
    let cases = vec![
        (
            KIND_SEQ_ALLOC,
            RecordKind::SeqAlloc {
                seq_id: 7,
                high_water: 1025,
            },
        ),
        (
            KIND_SEQ_SETVAL,
            RecordKind::SeqSetVal {
                seq_id: 9,
                value: 50,
                is_called: true,
            },
        ),
        (
            KIND_SEQ_SETVAL,
            RecordKind::SeqSetVal {
                seq_id: 9,
                value: 200,
                is_called: false,
            },
        ),
    ];
    for (byte, kind) in cases {
        assert_eq!(kind_byte_of(&kind), byte);
        let payload = encode_payload(&kind).expect("encode");
        let back = decode_payload(byte, &payload).expect("decode");
        assert_eq!(format!("{back:?}"), format!("{kind:?}"), "kind {byte}");
    }
    // A forged is_called byte > 1 is log corruption, never truthy.
    let mut bad = encode_payload(&RecordKind::SeqSetVal {
        seq_id: 1,
        value: 2,
        is_called: true,
    })
    .expect("encode");
    *bad.last_mut().expect("payload") = 2;
    assert!(decode_payload(KIND_SEQ_SETVAL, &bad).is_err());
}

#[test]
fn tx_chunk_payload_cap_enforced_both_ways() {
    // Encode: a chunk whose payload would exceed the cap is
    // refused (the COPY frontend must split smaller — A3).
    let big = RecordKind::TxChunk {
        txid: 1,
        chunk_seq: 0,
        partitions: vec![TxPartitionChunk {
            date: Date::parse("2026.12.11").expect("date"),
            placement: TxPlacement::InPlace,
            start_row: 0,
            columns: vec![ColumnData::Long(vec![0; TX_CHUNK_MAX_PAYLOAD / 8 + 1])],
        }],
    };
    assert!(
        encode_payload(&big).is_err(),
        "oversized TxChunk must fail encode"
    );
    // Decode: a forged oversized payload is corruption even if
    // it is internally well-formed. Build one just over the cap
    // via a small chunk padded with a huge timestamp column is
    // impossible post-cap at encode, so hand-roll: take a valid
    // small chunk payload and append trailing bytes inside a
    // fresh frame — decode must reject on length before parsing
    // contents (finish() would catch trailing bytes anyway, but
    // length-first keeps the bound independent of contents).
    let small = RecordKind::TxChunk {
        txid: 1,
        chunk_seq: 0,
        partitions: vec![TxPartitionChunk {
            date: Date::parse("2026.12.11").expect("date"),
            placement: TxPlacement::InPlace,
            start_row: 0,
            columns: vec![ColumnData::Long(vec![1])],
        }],
    };
    let mut p = encode_payload(&small).expect("encode small");
    p.resize(TX_CHUNK_MAX_PAYLOAD + 1, 0);
    assert!(
        decode_payload(KIND_TX_CHUNK, &p).is_err(),
        "oversized TxChunk payload must fail decode"
    );
}

#[test]
fn tx_decode_rejects_unknown_placement_and_purpose() {
    // placement byte 9 in a minimal TxCommit payload.
    let mut p = Vec::new();
    w_u64(&mut p, 1);
    w_str(&mut p, "t");
    w_u64(&mut p, 1);
    w_u32(&mut p, 1);
    w_str(&mut p, "2026.12.11");
    p.push(9);
    w_u64(&mut p, 0);
    w_u64(&mut p, 1);
    assert!(decode_payload(KIND_TX_COMMIT, &p).is_err());
    // purpose byte 7 in TxBegin.
    let mut p = Vec::new();
    w_u64(&mut p, 1);
    w_str(&mut p, "t");
    w_u64(&mut p, 1);
    p.push(7);
    assert!(decode_payload(KIND_TX_BEGIN, &p).is_err());
}

/// F-13: row-count conversion must error at the 2^32 boundary
/// instead of truncating the wire field.
#[test]
fn f13_rows_u32_checked_boundary() {
    assert_eq!(checked_rows_u32(0).expect("zero"), 0);
    assert_eq!(checked_rows_u32(u32::MAX as usize).expect("max"), u32::MAX);
    assert!(
        checked_rows_u32(u32::MAX as usize + 1).is_err(),
        "one past the u32 row count must error"
    );
}

fn v2col(name: &str, ty: ColumnType, id: u32, default: Option<ColumnDefault>) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        ty,
        id,
        default,
        typmod: -1,
    }
}

#[test]
fn create_table_v2_roundtrip_all_default_kinds() {
    let schema = vec![
        v2col("b", ColumnType::Bool, 10, Some(ColumnDefault::Bool(true))),
        v2col("n", ColumnType::Long, 11, Some(ColumnDefault::Long(-42))),
        v2col("x", ColumnType::Float, 12, Some(ColumnDefault::Float(1.5))),
        v2col(
            "inf",
            ColumnType::Float,
            13,
            Some(ColumnDefault::Float(f64::INFINITY)),
        ),
        v2col(
            "sym",
            ColumnType::Symbol,
            14,
            Some(ColumnDefault::Symbol("AAPL".to_string())),
        ),
        v2col(
            "ts",
            ColumnType::Timestamp,
            15,
            Some(ColumnDefault::Timestamp(1_700_000_000_000_000_000)),
        ),
        v2col("plain", ColumnType::Long, 16, None),
    ];
    let kind = RecordKind::CreateTable {
        name: "trades".to_string(),
        schema,
        cluster_by: Some("sym".to_string()),
        primary_key: Vec::new(),
    };
    assert_eq!(kind_byte_of(&kind), KIND_CREATE_TABLE);
    let payload = encode_payload(&kind).expect("encode v2 create");
    let back = decode_payload(KIND_CREATE_TABLE, &payload).expect("decode v2 create");
    assert_eq!(format!("{back:?}"), format!("{kind:?}"));
}

#[test]
fn create_table_v1_payload_still_decodes_positionally() {
    // Hand-roll the exact pre-v2 layout: [name][count][name,type…]
    // plus the Phase 7a trailing cluster flag.
    let mut p = Vec::new();
    w_str(&mut p, "trades");
    w_u32(&mut p, 3);
    w_str(&mut p, "ts");
    p.push(type_tag(ColumnType::Timestamp));
    w_str(&mut p, "sym");
    p.push(type_tag(ColumnType::Symbol));
    w_str(&mut p, "px");
    p.push(type_tag(ColumnType::Float));
    p.push(1);
    w_str(&mut p, "sym");
    match decode_payload(KIND_CREATE_TABLE, &p).expect("v1 decode") {
        RecordKind::CreateTable {
            name,
            schema,
            cluster_by,
            primary_key,
        } => {
            assert_eq!(name, "trades");
            assert_eq!(cluster_by.as_deref(), Some("sym"));
            assert!(primary_key.is_empty(), "v1 payloads carry no key");
            let ids: Vec<u32> = schema.iter().map(|c| c.id).collect();
            assert_eq!(ids, [1, 2, 3], "v1 ids are positional");
            assert!(schema.iter().all(|c| c.default.is_none()));
        }
        other => panic!("unexpected {other:?}"),
    }

    // Pre-7a variant: no trailing cluster flag at all.
    let mut p = Vec::new();
    w_str(&mut p, "t");
    w_u32(&mut p, 1);
    w_str(&mut p, "n");
    p.push(type_tag(ColumnType::Long));
    match decode_payload(KIND_CREATE_TABLE, &p).expect("v1 no-flag decode") {
        RecordKind::CreateTable {
            schema, cluster_by, ..
        } => {
            assert_eq!(cluster_by, None);
            assert_eq!(schema[0].id, 1);
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn create_table_v2_decode_rejects_bad_defaults() {
    // Symbol default tag on a LONG column.
    let mut p = Vec::new();
    w_str(&mut p, "t");
    w_u32(&mut p, 1);
    w_str(&mut p, "n");
    p.push(type_tag(ColumnType::Long));
    w_u32(&mut p, 1);
    p.push(DEFAULT_TAG_SYMBOL);
    w_str(&mut p, "X");
    p.push(0); // cluster flag
    assert!(decode_payload(KIND_CREATE_TABLE, &p).is_err());

    // Unknown default tag.
    let mut p = Vec::new();
    w_str(&mut p, "t");
    w_u32(&mut p, 1);
    w_str(&mut p, "n");
    p.push(type_tag(ColumnType::Long));
    w_u32(&mut p, 1);
    p.push(99);
    p.push(0);
    assert!(decode_payload(KIND_CREATE_TABLE, &p).is_err());

    // Bool default byte > 1.
    let mut p = Vec::new();
    w_str(&mut p, "t");
    w_u32(&mut p, 1);
    w_str(&mut p, "b");
    p.push(type_tag(ColumnType::Bool));
    w_u32(&mut p, 1);
    p.push(DEFAULT_TAG_BOOL);
    p.push(7);
    p.push(0);
    assert!(decode_payload(KIND_CREATE_TABLE, &p).is_err());
}

#[test]
fn alter_rename_repair_roundtrip() {
    let final_schema = vec![
        v2col("ts", ColumnType::Timestamp, 1, None),
        v2col(
            "sym",
            ColumnType::Symbol,
            3,
            Some(ColumnDefault::Symbol("DFLT".to_string())),
        ),
        v2col(
            "px2",
            ColumnType::Float,
            7,
            Some(ColumnDefault::Float(-0.25)),
        ),
    ];
    let cases: Vec<(u8, RecordKind)> = vec![
        (
            KIND_ALTER_TABLE,
            RecordKind::AlterTable {
                txid: 99,
                table: "trades".to_string(),
                expected_version: 2,
                final_schema,
                final_cluster_by: Some("sym".to_string()),
                ops: vec![
                    AlterOp::AddColumn { id: 7 },
                    AlterOp::DropColumn { id: 2 },
                    AlterOp::CopyColumn {
                        dst_id: 7,
                        src_id: 3,
                    },
                    AlterOp::RetypeColumn {
                        id: 3,
                        using_sql: Some("upper(sym)".to_string()),
                    },
                    AlterOp::RetypeColumn {
                        id: 7,
                        using_sql: None,
                    },
                    AlterOp::SetClustered { col_id: Some(3) },
                    AlterOp::SetClustered { col_id: None },
                    AlterOp::SetSortedCol { id: 1 },
                    AlterOp::ClearSortedCol { id: 1 },
                    AlterOp::SetGrouped { id: 3 },
                    AlterOp::ClearGrouped { id: 3 },
                ],
            },
        ),
        (
            KIND_RENAME_TABLE,
            RecordKind::RenameTable {
                txid: 100,
                table_id: 6289731393552879725,
                old_name: "trades".to_string(),
                new_name: "trades2".to_string(),
            },
        ),
        (
            KIND_REPAIR_PARTITIONS,
            RecordKind::RepairPartitions {
                txid: 101,
                table: "trades".to_string(),
                schema_version: 3,
            },
        ),
    ];
    for (byte, kind) in cases {
        assert_eq!(kind_byte_of(&kind), byte);
        let payload = encode_payload(&kind).expect("encode");
        let back = decode_payload(byte, &payload).expect("decode");
        assert_eq!(format!("{back:?}"), format!("{kind:?}"), "kind {byte}");
    }
}

#[test]
fn alter_encode_and_decode_reject_bad_payloads() {
    // Encode: mismatched default type in final_schema.
    let bad = RecordKind::AlterTable {
        txid: 1,
        table: "t".to_string(),
        expected_version: 1,
        final_schema: vec![v2col(
            "n",
            ColumnType::Long,
            1,
            Some(ColumnDefault::Symbol("x".to_string())),
        )],
        final_cluster_by: None,
        ops: vec![],
    };
    assert!(encode_payload(&bad).is_err(), "mismatched default");

    // Encode: CLUSTER BY naming a non-symbol column.
    let bad = RecordKind::AlterTable {
        txid: 1,
        table: "t".to_string(),
        expected_version: 1,
        final_schema: vec![v2col("n", ColumnType::Long, 1, None)],
        final_cluster_by: Some("n".to_string()),
        ops: vec![],
    };
    assert!(encode_payload(&bad).is_err(), "non-symbol cluster column");

    // Decode: unknown AlterOp tag.
    let ok_kind = RecordKind::AlterTable {
        txid: 1,
        table: "t".to_string(),
        expected_version: 1,
        final_schema: vec![v2col("n", ColumnType::Long, 1, None)],
        final_cluster_by: None,
        ops: vec![AlterOp::AddColumn { id: 1 }],
    };
    let mut p = encode_payload(&ok_kind).expect("encode ok");
    // Last op is [tag 0][id u32]; flip the tag to an unknown op.
    let tag_at = p.len() - 5;
    p[tag_at] = 99;
    assert!(decode_payload(KIND_ALTER_TABLE, &p).is_err());

    // Decode: truncated payload.
    let good = encode_payload(&ok_kind).expect("encode ok");
    assert!(decode_payload(KIND_ALTER_TABLE, &good[..good.len() / 2]).is_err());
}

#[test]
fn append_new_type_tags_round_trip() {
    // WAL tags 5/6/7 (design §13.1): smallint/integer/real
    // column blocks, sentinels included (a sentinel on the wire
    // is materialised NULL, exactly like Long).
    let kind = RecordKind::Append {
        table: "t".to_string(),
        date: Date::parse("2026.12.11").expect("date"),
        start_row: 0,
        columns: vec![
            ColumnData::Short(vec![7, crate::types::SHORT_NULL, -32767]),
            ColumnData::Int(vec![42, crate::types::INT_NULL, -2147483647]),
            ColumnData::Real(vec![1.5, crate::types::REAL_NULL, -0.25]),
        ],
    };
    let payload = encode_payload(&kind).expect("encode");
    match decode_payload(KIND_APPEND, &payload).expect("decode") {
        RecordKind::Append { columns, .. } => {
            assert!(
                matches!(columns[0], ColumnData::Short(ref v) if v == &[7, crate::types::SHORT_NULL, -32767]),
                "{columns:?}"
            );
            assert!(
                matches!(columns[1], ColumnData::Int(ref v) if v == &[42, crate::types::INT_NULL, -2147483647]),
                "{columns:?}"
            );
            match &columns[2] {
                ColumnData::Real(v) => {
                    assert_eq!(v[0], 1.5);
                    assert!(v[1].is_nan());
                    assert_eq!(v[2], -0.25);
                }
                other => panic!("unexpected {other:?}"),
            }
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn create_table_legacy_v2_payload_still_decodes() {
    // Hand-roll the pre-typmod v2 layout: [marker][name][count]
    // per column [name][type tag][id][default tag + value], then
    // the cluster flag. The v2 -> v2.1 decode ladder must accept
    // it (typmod decodes as unconstrained, -1).
    let mut p = Vec::new();
    w_u32(&mut p, CREATE_V2_MARKER);
    w_str(&mut p, "trades");
    w_u32(&mut p, 2);
    w_str(&mut p, "n");
    p.push(type_tag(ColumnType::Long));
    w_u32(&mut p, 11);
    p.push(DEFAULT_TAG_LONG);
    w_i64(&mut p, -42);
    w_str(&mut p, "x");
    p.push(type_tag(ColumnType::Float));
    w_u32(&mut p, 12);
    p.push(DEFAULT_TAG_NONE);
    p.push(0); // cluster flag
    match decode_payload(KIND_CREATE_TABLE, &p).expect("legacy v2 decode") {
        RecordKind::CreateTable {
            name,
            schema,
            cluster_by,
            primary_key,
        } => {
            assert_eq!(name, "trades");
            assert_eq!(cluster_by, None);
            assert!(primary_key.is_empty(), "legacy v2 payloads carry no key");
            assert_eq!(schema.len(), 2);
            assert_eq!(schema[0].ty, ColumnType::Long);
            assert_eq!(schema[0].id, 11);
            assert_eq!(schema[0].typmod, -1);
            assert_eq!(schema[0].default, Some(ColumnDefault::Long(-42)));
            assert_eq!(schema[1].default, None);
        }
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn create_table_primary_key_roundtrip_and_legacy_rejects_trailing() {
    let schema = vec![
        v2col("id", ColumnType::Long, 16, None),
        v2col("payload", ColumnType::Symbol, 17, None),
    ];
    let keyed = RecordKind::CreateTable {
        name: "keyed".to_string(),
        schema: schema.clone(),
        cluster_by: None,
        primary_key: vec![16],
    };
    let payload = encode_payload(&keyed).expect("encode keyed create");
    let back = decode_payload(KIND_CREATE_TABLE, &payload).expect("decode keyed create");
    match back {
        RecordKind::CreateTable { primary_key, .. } => {
            assert_eq!(primary_key, vec![16]);
        }
        other => panic!("unexpected {other:?}"),
    }
    // Unkeyed payloads gain no trailing bytes (byte-identical to
    // pre-keyed logs), so old binaries replay them unchanged.
    let unkeyed = RecordKind::CreateTable {
        name: "plain".to_string(),
        schema,
        cluster_by: None,
        primary_key: Vec::new(),
    };
    let plain_payload = encode_payload(&unkeyed).expect("encode unkeyed create");
    // Simulate an old decoder: v2.1 body must consume the payload
    // exactly; a keyed payload's trailing PK block therefore
    // fails its `finish()` check instead of being silently ignored.
    // (Asserted indirectly: the v21 non-PK rung rejects `payload`.)
    let mut trial = Reader::new(&payload);
    assert!(decode_create_table_v2_body(&mut trial, true, false).is_err());
    let _ = plain_payload;
    // Bad ids are refused at encode time.
    let bad = RecordKind::CreateTable {
        name: "bad".to_string(),
        schema: unkeyed_schema_for_pk_test(),
        cluster_by: None,
        primary_key: vec![999],
    };
    assert!(encode_payload(&bad).is_err(), "unknown pk id must fail");
}

fn unkeyed_schema_for_pk_test() -> Vec<ColumnDef> {
    vec![
        v2col("id", ColumnType::Long, 16, None),
        v2col("payload", ColumnType::Symbol, 17, None),
    ]
}

#[test]
fn append_roundtrip_still_decodes() {
    let kind = RecordKind::Append {
        table: "t".to_string(),
        date: Date::parse("2026.12.11").expect("date"),
        start_row: 0,
        columns: vec![ColumnData::Long(vec![1, 2, 3])],
    };
    let payload = encode_payload(&kind).expect("encode");
    match decode_payload(KIND_APPEND, &payload).expect("decode") {
        RecordKind::Append { columns, .. } => assert_eq!(columns.len(), 1),
        other => panic!("unexpected {other:?}"),
    }
}

#[test]
fn compress_partition_record_roundtrips() {
    let date = Date::parse("2026.12.11").expect("date");
    let source = LayoutDesc {
        epoch: 3,
        body_rows: 100,
        parted_crc: 0x1111_2222,
        body_crc: 0x3333_4444,
        codec_crc: 0,
    };
    let mut expected = source;
    expected.epoch = 4;
    expected.codec_crc = 0xdead_beef;
    let kind = RecordKind::CompressPartition {
        table: "trades".to_string(),
        date,
        source_desc: source,
        expected_desc: expected,
        suite: 1,
        plan_id: 0xdead_beef,
    };
    assert_eq!(kind_byte_of(&kind), KIND_COMPRESS_PARTITION);
    assert_eq!(KIND_COMPRESS_PARTITION, 20);
    let payload = encode_payload(&kind).expect("encode");
    let decoded = decode_payload(KIND_COMPRESS_PARTITION, &payload).expect("decode");
    assert_eq!(format!("{decoded:?}"), format!("{kind:?}"));
    // Truncated/forged payloads are errors, never panics.
    assert!(decode_payload(KIND_COMPRESS_PARTITION, &payload[..payload.len() - 3]).is_err());
    let mut forged = payload.clone();
    forged[0] = 0xff; // corrupts the length-prefixed table name
    assert!(decode_payload(KIND_COMPRESS_PARTITION, &forged)
        .map(|k| format!("{k:?}") != format!("{kind:?}"))
        .unwrap_or(true));
}

#[test]
fn vacuum_partition_record_roundtrips_overlay_identities() {
    // #404 F1: kind 21 carries source_desc + overlay identities,
    // in every flag combination, and truncated payloads error.
    let date = Date::parse("2026.12.11").expect("date");
    let source = LayoutDesc {
        epoch: 3,
        body_rows: 100,
        parted_crc: 0x1111_2222,
        body_crc: 0x3333_4444,
        codec_crc: 0x5555_6666,
    };
    for (deleted_txid, deleted_count, updated_txid) in [
        (Some(21u64), 40u64, None),
        (None, 0u64, Some(77u64)),
        (Some(21u64), 40u64, Some(77u64)),
        (None, 0u64, None),
    ] {
        let kind = RecordKind::VacuumPartition {
            table: "trades".to_string(),
            date,
            source_desc: source,
            deleted_txid,
            deleted_count,
            updated_txid,
            deleted_crc32c: 0x1234_5678_9abc_def0,
            updated_crc32c: 0x0fed_cba9_8765_4321,
            post_body_rows: 60,
            post_parted_crc: 0xcafe_f00d,
            deleted_min_pos: Some(2),
        };
        assert_eq!(kind_byte_of(&kind), KIND_VACUUM_PARTITION);
        assert_eq!(KIND_VACUUM_PARTITION, 21);
        let payload = encode_payload(&kind).expect("encode");
        let decoded = decode_payload(KIND_VACUUM_PARTITION, &payload).expect("decode");
        assert_eq!(
            format!("{decoded:?}"),
            format!("{kind:?}"),
            "roundtrip {kind:?}"
        );
        assert!(
            decode_payload(KIND_VACUUM_PARTITION, &payload[..payload.len() - 3]).is_err(),
            "truncated payload must error: {kind:?}"
        );
    }
}

#[test]
fn delete_commit_codec_crc_trailing_section_roundtrips_and_old_logs_decode_zero() {
    let date = Date::parse("2026.12.11").expect("date");
    let layout = LayoutDesc {
        epoch: 2,
        body_rows: 50,
        parted_crc: 0xaaaa,
        body_crc: 0xbbbb,
        codec_crc: 0xcafe_1234,
    };
    let kind = RecordKind::DeleteCommit {
        txid: 9,
        table: "trades".to_string(),
        schema_version: 1,
        now_ns: 123,
        partitions: vec![DeletePartitionCommit {
            date,
            layout,
            snapshot_end: 50,
            deleted_count: 3,
            bitmap: vec![0b1010, 0],
        }],
    };
    let payload = encode_payload(&kind).expect("encode");
    let decoded = decode_payload(KIND_DELETE_COMMIT, &payload).expect("decode");
    assert_eq!(format!("{decoded:?}"), format!("{kind:?}"));

    // Old-style payload (no trailing section) decodes codec_crc 0:
    // strip the final 4 bytes (the single trailing codec_crc).
    let old_payload = &payload[..payload.len() - 4];
    match decode_payload(KIND_DELETE_COMMIT, old_payload).expect("old decode") {
        RecordKind::DeleteCommit { partitions, .. } => {
            assert_eq!(partitions[0].layout.codec_crc, 0);
            assert_eq!(partitions[0].layout.epoch, 2);
        }
        other => panic!("unexpected {other:?}"),
    }

    // A raw (codec_crc == 0) commit encodes no trailing section.
    let mut raw_layout = layout;
    raw_layout.codec_crc = 0;
    let raw_kind = RecordKind::DeleteCommit {
        txid: 9,
        table: "trades".to_string(),
        schema_version: 1,
        now_ns: 123,
        partitions: vec![DeletePartitionCommit {
            date,
            layout: raw_layout,
            snapshot_end: 50,
            deleted_count: 3,
            bitmap: vec![0b1010, 0],
        }],
    };
    let raw_payload = encode_payload(&raw_kind).expect("encode raw");
    let decoded_raw = decode_payload(KIND_DELETE_COMMIT, &raw_payload).expect("decode raw");
    assert_eq!(format!("{decoded_raw:?}"), format!("{raw_kind:?}"));
    // Trailing garbage that is not a whole 4×count section errors.
    let mut garbage = raw_payload.clone();
    garbage.extend_from_slice(&[1, 2]);
    assert!(decode_payload(KIND_DELETE_COMMIT, &garbage).is_err());
}

#[test]
fn chunked_delete_records_roundtrip() {
    let date = Date::parse("2026.12.11").expect("date");
    let layout = LayoutDesc {
        epoch: 2,
        body_rows: 50,
        parted_crc: 0xaaaa,
        body_crc: 0xbbbb,
        codec_crc: 0xcafe_1234,
    };
    let meta = DeletePartitionMeta {
        date,
        layout,
        snapshot_end: 50,
        deleted_count: 3,
        bitmap_len: 7,
    };
    let cases: Vec<(u8, RecordKind)> = vec![
        (
            KIND_DELETE_BEGIN,
            RecordKind::DeleteBegin {
                txid: 9,
                table: "trades".to_string(),
                schema_version: 1,
                now_ns: 123,
                partitions: vec![meta.clone()],
            },
        ),
        (
            KIND_DELETE_CHUNK,
            RecordKind::DeleteChunk {
                txid: 9,
                date,
                offset: 7,
                bytes: vec![0b1010, 0, 0xff],
            },
        ),
        (
            KIND_DELETE_COMMIT_MARKER,
            RecordKind::DeleteCommitMarker {
                txid: 9,
                table: "trades".to_string(),
                schema_version: 1,
                now_ns: 123,
                partitions: vec![meta],
            },
        ),
        (KIND_DELETE_ABORT, RecordKind::DeleteAbort { txid: 9 }),
    ];
    for (byte, kind) in cases {
        assert_eq!(kind_byte_of(&kind), byte);
        let payload = encode_payload(&kind).expect("encode");
        let back = decode_payload(byte, &payload).expect("decode");
        assert_eq!(format!("{back:?}"), format!("{kind:?}"), "kind {byte}");
    }
    // Oversized chunk bytes fail encode; a forged length fails decode.
    let big = RecordKind::DeleteChunk {
        txid: 9,
        date,
        offset: 0,
        bytes: vec![0; DELETE_CHUNK_MAX_BYTES + 1],
    };
    assert!(encode_payload(&big).is_err(), "oversized chunk must fail");
    let mut forged = Vec::new();
    w_u64(&mut forged, 9);
    w_str(&mut forged, "2026.12.11");
    w_u64(&mut forged, 0);
    w_u32(&mut forged, (DELETE_CHUNK_MAX_BYTES + 1) as u32);
    assert!(decode_payload(KIND_DELETE_CHUNK, &forged).is_err());
}

#[test]
fn update_commit_kind22_roundtrips_and_rejects_forged_positions() {
    assert_eq!(KIND_UPDATE_COMMIT, 22);
    let date = Date::parse("2026.12.11").expect("date");
    let layout = LayoutDesc {
        epoch: 3,
        body_rows: 40,
        parted_crc: 0x1111,
        body_crc: 0x2222,
        codec_crc: 0x3333,
    };
    let kind = RecordKind::UpdateCommit {
        txid: 77,
        table: "trades".to_string(),
        schema_version: 2,
        now_ns: 456,
        partitions: vec![UpdatePartitionCommit {
            date,
            layout,
            snapshot_end: 40,
            patches: vec![
                UpdateColumnPatch {
                    column: "px".to_string(),
                    positions: vec![2, 5],
                    values: ColumnData::Long(vec![100, 200]),
                },
                UpdateColumnPatch {
                    column: "sym".to_string(),
                    positions: vec![5],
                    values: ColumnData::SymbolStr(vec![Some("ZZ".to_string())]),
                },
            ],
        }],
    };
    assert_eq!(kind_byte_of(&kind), KIND_UPDATE_COMMIT);
    let payload = encode_payload(&kind).expect("encode");
    let decoded = decode_payload(KIND_UPDATE_COMMIT, &payload).expect("decode");
    assert_eq!(format!("{decoded:?}"), format!("{kind:?}"));
    // Truncated payloads error, never panic.
    assert!(decode_payload(KIND_UPDATE_COMMIT, &payload[..payload.len() - 2]).is_err());
}

#[test]
fn tx_dml_commit_kind38_roundtrips_and_rejects_forged_shapes() {
    assert_eq!(KIND_TX_DML_COMMIT, 38);
    let date = Date::parse("2026.12.11").expect("date");
    let layout = LayoutDesc {
        epoch: 3,
        body_rows: 40,
        parted_crc: 0x1111,
        body_crc: 0x2222,
        codec_crc: 0x3333,
    };
    let kind = RecordKind::TxDmlCommit(TxDmlCommit {
        txid: 91,
        now_ns: 1234,
        tables: vec![TxDmlTableCommit {
            table: "trades".to_string(),
            schema_version: 2,
            deletes: vec![
                TxDmlDeletePartition {
                    date,
                    layout,
                    snapshot_end: 40,
                    deleted_count: 40,
                    bitmap: vec![],
                },
                TxDmlDeletePartition {
                    date,
                    layout,
                    snapshot_end: 9,
                    deleted_count: 2,
                    bitmap: vec![0b1010_0000, 0],
                },
            ],
            updates: vec![UpdatePartitionCommit {
                date,
                layout,
                snapshot_end: 40,
                patches: vec![
                    UpdateColumnPatch {
                        column: "px".to_string(),
                        positions: vec![1, 7],
                        values: ColumnData::Long(vec![10, 20]),
                    },
                    UpdateColumnPatch {
                        column: "sym".to_string(),
                        positions: vec![3],
                        values: ColumnData::SymbolStr(vec![Some("ZZ".to_string())]),
                    },
                ],
            }],
            inserts: vec![TxDmlInsertPartition {
                date,
                start_row: 40,
                columns: vec![
                    ColumnData::Long(vec![1, 2]),
                    ColumnData::SymbolStr(vec![Some("AAA".to_string()), Some("BBB".to_string())]),
                ],
            }],
        }],
    });
    assert_eq!(kind_byte_of(&kind), KIND_TX_DML_COMMIT);
    let payload = encode_payload(&kind).expect("encode");
    let decoded = decode_payload(KIND_TX_DML_COMMIT, &payload).expect("decode");
    assert_eq!(format!("{decoded:?}"), format!("{kind:?}"));
    for cut in [0, 1, payload.len() / 2, payload.len() - 1] {
        assert!(
            decode_payload(KIND_TX_DML_COMMIT, &payload[..cut]).is_err(),
            "truncated payload cut {cut} must fail"
        );
    }

    // Encoder validation rejects malformed commits before they can
    // reach the WAL.
    let mk = |table: TxDmlTableCommit| {
        RecordKind::TxDmlCommit(TxDmlCommit {
            txid: 1,
            now_ns: 0,
            tables: vec![table],
        })
    };
    let base = |deletes: Vec<TxDmlDeletePartition>,
                updates: Vec<UpdatePartitionCommit>,
                inserts: Vec<TxDmlInsertPartition>| TxDmlTableCommit {
        table: "t".to_string(),
        schema_version: 1,
        deletes,
        updates,
        inserts,
    };
    assert!(
        encode_payload(&RecordKind::TxDmlCommit(TxDmlCommit {
            txid: 1,
            now_ns: 0,
            tables: vec![],
        }))
        .is_err(),
        "empty table list must fail"
    );
    assert!(
        encode_payload(&mk(base(vec![], vec![], vec![]))).is_err(),
        "table with no effects must fail"
    );
    assert!(
        encode_payload(&mk(base(
            vec![TxDmlDeletePartition {
                date,
                layout,
                snapshot_end: 4,
                deleted_count: 5,
                bitmap: vec![],
            }],
            vec![],
            vec![],
        )))
        .is_err(),
        "deleted_count > snapshot_end must fail"
    );
    assert!(
        encode_payload(&mk(base(
            vec![TxDmlDeletePartition {
                date,
                layout,
                snapshot_end: 4,
                deleted_count: 1,
                bitmap: vec![],
            }],
            vec![],
            vec![],
        )))
        .is_err(),
        "whole-partition delete with partial count must fail"
    );
    assert!(
        encode_payload(&mk(base(
            vec![TxDmlDeletePartition {
                date,
                layout,
                snapshot_end: 9,
                deleted_count: 1,
                bitmap: vec![0],
            }],
            vec![],
            vec![],
        )))
        .is_err(),
        "bitmap shorter than snapshot_end requires must fail"
    );
    assert!(
        encode_payload(&mk(base(
            vec![],
            vec![UpdatePartitionCommit {
                date,
                layout,
                snapshot_end: 8,
                patches: vec![UpdateColumnPatch {
                    column: "v".to_string(),
                    positions: vec![0, 1],
                    values: ColumnData::Long(vec![1]),
                }],
            }],
            vec![],
        )))
        .is_err(),
        "patch values/positions length mismatch must fail"
    );
    assert!(
        encode_payload(&mk(base(
            vec![],
            vec![],
            vec![TxDmlInsertPartition {
                date,
                start_row: 0,
                columns: vec![],
            }],
        )))
        .is_err(),
        "insert with no columns must fail"
    );
    assert!(
        encode_payload(&mk(base(
            vec![],
            vec![],
            vec![TxDmlInsertPartition {
                date,
                start_row: 0,
                columns: vec![ColumnData::Long(vec![1, 2]), ColumnData::Long(vec![1])],
            }],
        )))
        .is_err(),
        "insert column length mismatch must fail"
    );

    // Decoder validation rejects forged shapes that encode_payload
    // would never emit.
    let mut forged_positions = Vec::new();
    w_u64(&mut forged_positions, 5);
    w_i64(&mut forged_positions, 0);
    w_u32(&mut forged_positions, 1);
    w_str(&mut forged_positions, "t");
    w_u64(&mut forged_positions, 1);
    w_u32(&mut forged_positions, 0); // deletes
    w_u32(&mut forged_positions, 1); // updates
    w_str(&mut forged_positions, "2026.12.11");
    w_layout_desc(&mut forged_positions, &layout);
    w_u64(&mut forged_positions, 8);
    w_u32(&mut forged_positions, 1); // patch count
    w_str(&mut forged_positions, "v");
    w_u32(&mut forged_positions, 2); // positions
    w_u32(&mut forged_positions, 2);
    w_u32(&mut forged_positions, 2); // duplicate, not strictly increasing
    encode_columns(&mut forged_positions, &[ColumnData::Long(vec![1, 2])]).expect("encode columns");
    w_u32(&mut forged_positions, 0); // inserts
    assert!(
        decode_payload(KIND_TX_DML_COMMIT, &forged_positions).is_err(),
        "non-increasing patch positions must fail decode"
    );

    let mut forged_empty_table = Vec::new();
    w_u64(&mut forged_empty_table, 5);
    w_i64(&mut forged_empty_table, 0);
    w_u32(&mut forged_empty_table, 1);
    w_str(&mut forged_empty_table, "t");
    w_u64(&mut forged_empty_table, 1);
    w_u32(&mut forged_empty_table, 0);
    w_u32(&mut forged_empty_table, 0);
    w_u32(&mut forged_empty_table, 0);
    assert!(
        decode_payload(KIND_TX_DML_COMMIT, &forged_empty_table).is_err(),
        "empty-effects table must fail decode"
    );

    let mut forged_whole_delete = Vec::new();
    w_u64(&mut forged_whole_delete, 5);
    w_i64(&mut forged_whole_delete, 0);
    w_u32(&mut forged_whole_delete, 1);
    w_str(&mut forged_whole_delete, "t");
    w_u64(&mut forged_whole_delete, 1);
    w_u32(&mut forged_whole_delete, 1); // one delete
    w_str(&mut forged_whole_delete, "2026.12.11");
    w_layout_desc(&mut forged_whole_delete, &layout);
    w_u64(&mut forged_whole_delete, 8); // snapshot_end
    w_u64(&mut forged_whole_delete, 3); // deleted_count != snapshot_end
    w_u32(&mut forged_whole_delete, 0); // empty bitmap = whole mode
    w_u32(&mut forged_whole_delete, 0);
    w_u32(&mut forged_whole_delete, 0);
    assert!(
        decode_payload(KIND_TX_DML_COMMIT, &forged_whole_delete).is_err(),
        "whole delete count mismatch must fail decode"
    );
}

/// Regression guard for the kind-21/22 collision hit when the
/// chunked-DELETE protocol merged into integration (VACUUM=21,
/// UPDATE=22 were already taken): no two record kinds may ever
/// share a wire number. Fails loudly if a future kind reuses one.
#[test]
fn record_kind_numbers_are_unique() {
    let kinds: [(&str, u8); 27] = [
        ("NOOP", KIND_NOOP),
        ("TERM_START", KIND_TERM_START),
        ("CREATE_TABLE", KIND_CREATE_TABLE),
        ("DROP_TABLE", KIND_DROP_TABLE),
        ("APPEND", KIND_APPEND),
        ("CLOSE_PARTITION", KIND_CLOSE_PARTITION),
        ("BATCH", KIND_BATCH),
        ("RAFT_MEMBERSHIP", KIND_RAFT_MEMBERSHIP),
        ("SEAL_PARTITION", KIND_SEAL_PARTITION),
        ("TX_BEGIN", KIND_TX_BEGIN),
        ("TX_CHUNK", KIND_TX_CHUNK),
        ("TX_COMMIT", KIND_TX_COMMIT),
        ("TX_ABORT", KIND_TX_ABORT),
        ("ALTER_TABLE", KIND_ALTER_TABLE),
        ("RENAME_TABLE", KIND_RENAME_TABLE),
        ("REPAIR_PARTITIONS", KIND_REPAIR_PARTITIONS),
        ("DELETE_COMMIT", KIND_DELETE_COMMIT),
        ("SEQ_ALLOC", KIND_SEQ_ALLOC),
        ("SEQ_SETVAL", KIND_SEQ_SETVAL),
        ("COMPRESS_PARTITION", KIND_COMPRESS_PARTITION),
        ("VACUUM_PARTITION", KIND_VACUUM_PARTITION),
        ("UPDATE_COMMIT", KIND_UPDATE_COMMIT),
        ("DELETE_BEGIN", KIND_DELETE_BEGIN),
        ("DELETE_CHUNK", KIND_DELETE_CHUNK),
        ("DELETE_COMMIT_MARKER", KIND_DELETE_COMMIT_MARKER),
        ("DELETE_ABORT", KIND_DELETE_ABORT),
        ("TX_DML_COMMIT", KIND_TX_DML_COMMIT),
    ];
    let mut sorted: Vec<(&str, u8)> = kinds.to_vec();
    sorted.sort_by_key(|(_, v)| *v);
    for w in sorted.windows(2) {
        assert_ne!(
            w[0].1, w[1].1,
            "record kinds {} and {} share wire number {}",
            w[0].0, w[1].0, w[0].1
        );
    }
    // The allocations this guard exists to pin.
    assert_eq!(KIND_VACUUM_PARTITION, 21);
    assert_eq!(KIND_UPDATE_COMMIT, 22);
    assert_eq!(KIND_DELETE_BEGIN, 23);
    assert_eq!(KIND_DELETE_CHUNK, 24);
    assert_eq!(KIND_DELETE_COMMIT_MARKER, 25);
    assert_eq!(KIND_DELETE_ABORT, 26);
    assert_eq!(KIND_TX_DML_COMMIT, 38);
}
