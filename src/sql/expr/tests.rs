use super::*;

#[test]
fn like_matching() {
    assert!(like_match("AAPL", "AA%", false));
    assert!(like_match("AAPL", "A_P%", false));
    assert!(like_match("AAPL", "%PL", false));
    assert!(like_match("", "%", false));
    assert!(like_match("abc", "abc", false));
    assert!(!like_match("abc", "abd", false));
    assert!(!like_match("ab", "a_c", false));
    assert!(like_match("AbC", "a_c", true));
    assert!(like_match("aab", "%ab", false));
    assert!(!like_match("aab", "%ac", false));
}

/// speed fix: the branch-free constant-comparison forms
/// must agree with `cmp_hit(op, cmp_f64_pg(v, c))` for every
/// operator and every (value, constant) pair over finite, ±Inf,
/// NaN (several payloads, incl. the canonical NULL bits and the
/// escaped relation payload), ±0.0 and denormals; the slice
/// kernel must additionally map only the canonical bits to NULL.
#[test]
fn cmp_f64_const_hit_matches_pg_ordering() {
    let vals: Vec<f64> = vec![
        0.0,
        -0.0,
        1.0,
        -1.0,
        500.0,
        -500.5,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::NAN,
        f64::from_bits(0x7ff8_0000_0000_0001), // escaped genuine NaN
        f64::from_bits(0xfff8_0000_0000_0000), // negative quiet NaN
        f64::from_bits(0x7ff0_0000_0000_0001), // signalling payload
        f64::from_bits(1),                     // denormal
        f64::MAX,
        f64::MIN_POSITIVE,
    ];
    let consts: Vec<f64> = vals.clone();
    let ops = [
        BinaryOp::Eq,
        BinaryOp::NotEq,
        BinaryOp::Lt,
        BinaryOp::LtEq,
        BinaryOp::Gt,
        BinaryOp::GtEq,
    ];
    for &v in &vals {
        for &c in &consts {
            for op in ops {
                assert_eq!(
                    cmp_f64_const_hit(v, c, op),
                    cmp_hit(op, cmp_f64_pg(v, c)),
                    "v={v:?} ({:#x}) c={c:?} ({:#x}) op={op:?}",
                    v.to_bits(),
                    c.to_bits()
                );
            }
        }
    }
    // Slice kernel: canonical NULL bits -> -1, everything else
    // follows PG ordering (round-4 semantics, unchanged).
    let slice: Vec<f64> = vals
        .iter()
        .copied()
        .chain(std::iter::once(f64::from_bits(
            crate::types::FLOAT_NULL_BITS,
        )))
        .collect();
    for &c in &consts {
        for op in ops {
            let expect: Vec<i8> = slice
                .iter()
                .map(|&v| {
                    if v.to_bits() == crate::types::FLOAT_NULL_BITS {
                        -1
                    } else {
                        tri_hit(cmp_hit(op, cmp_f64_pg(v, c)))
                    }
                })
                .collect();
            assert_eq!(
                cmp_f64_slice_const(&slice, c, op),
                expect,
                "c={c:?} op={op:?}"
            );
        }
    }
    // Non-comparison operators keep the round-4 default arm.
    for &c in &consts {
        let out = cmp_f64_slice_const(&slice, c, BinaryOp::Plus);
        for (i, &v) in slice.iter().enumerate() {
            let want = if v.to_bits() == crate::types::FLOAT_NULL_BITS {
                -1
            } else {
                0
            };
            assert_eq!(out[i], want, "c={c:?} i={i}");
        }
    }
}

#[test]
fn three_valued_logic() {
    assert_eq!(and3(Some(false), None), Some(false));
    assert_eq!(and3(Some(true), None), None);
    assert_eq!(and3(Some(true), Some(true)), Some(true));
    assert_eq!(and3(None, None), None);
}

#[test]
fn integer_division_rules() {
    let dict = SymSnapshot::from_list(vec![]);
    let err = apply_binary_scalar(
        BinaryOp::Divide,
        ScalarRef::Long(1),
        ScalarRef::Long(0),
        SqlType::Long,
        SqlType::Long,
        SqlType::Long,
        &dict,
    );
    assert!(matches!(err, Err(Error::DivisionByZero)));
    // PG: float division by zero errors (22012) too; only a NaN
    // dividend yields NaN instead of an error.
    let ferr = apply_binary_scalar(
        BinaryOp::Divide,
        ScalarRef::Float(1.0),
        ScalarRef::Float(0.0),
        SqlType::Float,
        SqlType::Float,
        SqlType::Float,
        &dict,
    );
    assert!(matches!(ferr, Err(Error::DivisionByZero)));
    let nan = apply_binary_scalar(
        BinaryOp::Divide,
        ScalarRef::Float(f64::NAN),
        ScalarRef::Float(0.0),
        SqlType::Float,
        SqlType::Float,
        SqlType::Float,
        &dict,
    )
    .expect("NaN/0");
    assert!(
        matches!(nan, Value::Float(v) if v.is_nan()),
        "NaN/0 must be NaN, got {nan:?}"
    );
}
