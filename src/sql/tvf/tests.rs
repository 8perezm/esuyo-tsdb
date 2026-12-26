use super::*;

#[test]
fn interval_months_parse_and_add() {
    let iv = parse_interval_full("1 month").expect("month");
    assert_eq!(
        iv,
        IntervalVal {
            months: 1,
            days: 0,
            ns: 0
        }
    );
    let iv = parse_interval_full("1 year 2 days").expect("year");
    assert_eq!(iv.months, 12);
    let iv = parse_interval_full("-1 month 3 days").expect("neg month");
    assert_eq!(iv.months, -1);
    // Day units are tracked in the separate `days` field (N12:
    // timestamptz series steps need calendar days distinct from
    // the absolute time part).
    assert_eq!(iv.days, 3);
    assert_eq!(iv.ns, 0);
    // 2024-01-31 + 1 month = 2024-02-29 (leap, clamped).
    let start = parse_timestamp_ns("2024-01-31 00:00:00").expect("ts");
    let got = add_interval(
        start,
        &IntervalVal {
            months: 1,
            days: 0,
            ns: 0,
        },
    )
    .expect("add");
    assert_eq!(format_timestamp_ns(got), "2024-02-29 00:00:00");
    let iv = parse_interval_full("1 day 2 hours").expect("fixed");
    assert_eq!(iv.months, 0);
    assert_eq!(iv.days, 1);
    assert_eq!(iv.ns, 7_200_000_000_000);
}

#[test]
fn int_series_count_and_direction() {
    let out = gen_series(
        &[ConstVal::Long(1, true), ConstVal::Long(3, true)],
        u64::MAX / 4,
        false,
    )
    .expect("ok")
    .expect("some");
    match out.0 {
        GenOut::Rows(rows) => assert_eq!(rows.len(), 3),
        GenOut::Empty(_) => panic!("rows expected"),
    }
    // Descending with a step past the stop: 3, 1.
    let out = gen_series(
        &[
            ConstVal::Long(3, true),
            ConstVal::Long(1, true),
            ConstVal::Long(-2, true),
        ],
        u64::MAX / 4,
        false,
    )
    .expect("ok")
    .expect("some");
    match out.0 {
        GenOut::Rows(rows) => assert_eq!(rows.len(), 2),
        GenOut::Empty(_) => panic!("rows expected"),
    }
    // Zero step is refused, oversized spines are refused with the
    // memory error before any row is built.
    assert!(matches!(
        gen_series(
            &[
                ConstVal::Long(1, true),
                ConstVal::Long(3, true),
                ConstVal::Long(0, true),
            ],
            u64::MAX / 4,
            false,
        ),
        Err(Error::TypeError(_))
    ));
    assert!(matches!(
        gen_series(
            &[ConstVal::Long(1, true), ConstVal::Long(1_000_000_000, true)],
            1 << 30,
            false,
        ),
        Err(Error::ResultTooLarge(_))
    ));
}

#[test]
fn float_series_count_direction_and_zero_step() {
    let out = gen_series(
        &[
            ConstVal::Float(1.0),
            ConstVal::Float(2.0),
            ConstVal::Float(0.5),
        ],
        u64::MAX / 4,
        false,
    )
    .expect("ok")
    .expect("some");
    match out.0 {
        GenOut::Rows(rows) => {
            assert_eq!(rows.len(), 3);
            let vals: Vec<String> = rows.iter().map(|r| r[0].to_string()).collect();
            assert!(vals[0].contains("1"), "{vals:?}");
            assert!(vals[1].contains("1.5"), "{vals:?}");
            assert!(vals[2].contains("2"), "{vals:?}");
        }
        GenOut::Empty(_) => panic!("rows expected"),
    }
    // Wrong direction: typed empty result, no rows.
    let out = gen_series(
        &[
            ConstVal::Float(2.0),
            ConstVal::Float(1.0),
            ConstVal::Float(0.5),
        ],
        u64::MAX / 4,
        false,
    )
    .expect("ok")
    .expect("some");
    assert!(matches!(out.0, GenOut::Empty(_)));
    // Zero float step is refused like the integer form.
    assert!(matches!(
        gen_series(
            &[
                ConstVal::Float(1.0),
                ConstVal::Float(2.0),
                ConstVal::Float(0.0),
            ],
            u64::MAX / 4,
            false,
        ),
        Err(Error::TypeError(_))
    ));
    // NULL float bound: typed empty result.
    let out = gen_series(
        &[ConstVal::Null, ConstVal::Float(2.0), ConstVal::Float(0.5)],
        u64::MAX / 4,
        false,
    )
    .expect("ok")
    .expect("some");
    assert!(matches!(out.0, GenOut::Empty(_)));
}
