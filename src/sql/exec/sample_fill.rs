use super::*;

/// LINEAR-fill interpolation between two `Numeric` anchors (task
/// N3: `sum(bigint)`/numeric aggregates return `Numeric`, so they
/// must interpolate like `Long` aggregates did). Exact i128
/// coefficient arithmetic at the anchors' common scale when it
/// fits — the same half-away adjustment as the `Long` arm —
/// otherwise exact `Decimal` arithmetic rounded to that scale.
/// `None` when the `Decimal` ops overflow (caller then holds the
/// previous anchor).
fn interp_decimal_fill(a: &Decimal, b: &Decimal, step: i128, total: i128) -> Option<Decimal> {
    let s = a.scale().max(b.scale());
    if let (Some(ai), Some(bi)) = (a.coeff_i128_at_scale(s), b.coeff_i128_at_scale(s)) {
        let adj = div_round_i128(bi.checked_sub(ai)?.checked_mul(step)?, total);
        return Some(Decimal::from_coeff16(ai.checked_add(adj)?, s));
    }
    let delta = b
        .sub(a)
        .ok()?
        .mul(&Decimal::from_i128(step))
        .ok()?
        .div(&Decimal::from_i128(total))
        .ok()?;
    Some(a.add(&delta).ok()?.round(s))
}

/// `Numeric` form of #312 integer interpolation: exact coefficient
/// arithmetic at the anchors' common scale, then truncate toward
/// zero to scale 0 (the anchors of an integer aggregate are
/// integral). `None` on overflow (caller holds the previous anchor).
fn interp_decimal_fill_trunc0(
    a: &Decimal,
    b: &Decimal,
    step: i128,
    total: i128,
) -> Option<Decimal> {
    // Round 2 (#312 speed): integral scale-0 anchors (every
    // `sum(LONG)` anchor) take the i64 path and build the result
    // directly at scale 0 — no `trunc` call on the result.
    if a.scale() == 0 && b.scale() == 0 && total > 0 {
        if let (Some(ai), Some(bi)) = (a.coeff_i128(), b.coeff_i128()) {
            if let (Ok(a64), Ok(b64), Ok(s64), Ok(t64)) = (
                i64::try_from(ai),
                i64::try_from(bi),
                i64::try_from(step),
                i64::try_from(total),
            ) {
                if let Some(num) = a64
                    .checked_mul(t64 - s64)
                    .and_then(|x| b64.checked_mul(s64).and_then(|y| x.checked_add(y)))
                {
                    return Some(Decimal::from_i64(num / t64));
                }
            }
            let num = ai
                .checked_mul(total - step)?
                .checked_add(bi.checked_mul(step)?)?;
            return Some(Decimal::from_coeff16(num / total, 0));
        }
    }
    let s = a.scale().max(b.scale());
    if let (Some(ai), Some(bi)) = (a.coeff_i128_at_scale(s), b.coeff_i128_at_scale(s)) {
        if total <= 0 {
            return Some(a.trunc(0));
        }
        let num = ai
            .checked_mul(total - step)?
            .checked_add(bi.checked_mul(step)?)?;
        return Some(Decimal::from_coeff16(num / total, s).trunc(0));
    }
    let delta = b
        .sub(a)
        .ok()?
        .mul(&Decimal::from_i128(step))
        .ok()?
        .div(&Decimal::from_i128(total))
        .ok()?;
    Some(a.add(&delta).ok()?.trunc(0))
}

/// Apply `FILL` semantics to synthetic SAMPLE BY rows
/// (`[bucket, keys..., aggregates...]`).
fn apply_sample_fill(
    rows: Vec<Vec<Value>>,
    sample: &SamplePlan,
    aggregates: &[AggregateDef],
    dict: &SymSnapshot,
    linear_int: &[bool],
) -> Result<Vec<Vec<Value>>> {
    // Calendar / offset / FROM-anchored grids step in wall space on
    // their own label sequences (see `apply_sample_fill_generic`);
    // plain fixed-width shapes keep the arithmetic paths below.
    if sample.calendar.is_some() || sample.offset_ns != 0 || sample.from_wall_ns.is_some() {
        return apply_sample_fill_generic(rows, sample, aggregates, dict, linear_int);
    }
    if matches!(sample.fill, FillSpec::None) || rows.is_empty() {
        return Ok(rows);
    }
    // Zoned (non-align-first) fills step in wall space: the labels
    // between two observed buckets are the zone's bucket boundaries,
    // whose instant spacing is 23 h/25 h across DST changes, not
    // `interval_ns` (defects #3/#4). Align-first buckets are spaced
    // in instant space even with a zone, so they keep the plain
    // stepping below.
    let fill_zone: Option<crate::sql::tz::Zone> = if sample.align_first {
        None
    } else {
        sample
            .zone
            .as_deref()
            .and_then(|n| crate::sql::tz::parse_zone(n).ok())
    };
    let nkeys = sample.key_cols.len();
    let agg_off = 1 + nkeys;
    // #312: integral-result aggregate columns keep their own type
    // under LINEAR (observed rows untouched); only their
    // interpolated values are truncated toward zero (see
    // `sample_linear_int_agg_flags`).
    let mut group_order: Vec<Vec<KeyVal>> = Vec::new();
    let mut groups: HashMap<Vec<KeyVal>, Vec<Vec<Value>>> = HashMap::new();
    for row in rows {
        let key: Vec<KeyVal> = row
            .get(1..agg_off)
            .unwrap_or(&[])
            .iter()
            .map(KeyVal::of)
            .collect();
        if !groups.contains_key(&key) {
            group_order.push(key.clone());
        }
        groups.entry(key).or_default().push(row);
    }
    let mut out: Vec<Vec<Value>> = Vec::new();
    for key in &group_order {
        let mut grows = groups.remove(key).unwrap_or_default();
        grows.sort_by(|a, b| {
            compare_values(
                a.first().unwrap_or(&Value::Null),
                b.first().unwrap_or(&Value::Null),
                dict,
            )
        });
        if grows.is_empty() {
            continue;
        }
        let key_vals: Vec<Value> = grows[0].get(1..agg_off).unwrap_or(&[]).to_vec();
        let first_ts = value_to_ts(grows[0].first().unwrap_or(&Value::Null)).unwrap_or(i64::MIN);
        let last_ts =
            value_to_ts(grows[grows.len() - 1].first().unwrap_or(&Value::Null)).unwrap_or(i64::MIN);
        let total_steps = match fill_zone.as_ref() {
            Some(z) => {
                match zoned_steps_between(z, first_ts, last_ts, sample.interval_ns, 5_000_000) {
                    // `None` = absurd range: report it exactly like the
                    // over-cap arithmetic total below.
                    Some(steps) => steps + 1,
                    None => i128::MAX,
                }
            }
            None => (last_ts as i128 - first_ts as i128) / sample.interval_ns as i128 + 1,
        };
        if total_steps > 5_000_000 {
            return Err(Error::Unsupported(
                "SAMPLE BY FILL would generate more than 5000000 buckets".to_string(),
            ));
        }
        let make_row = |bucket: i64, agg_vals: Vec<Value>| -> Vec<Value> {
            let mut r = vec![Value::Timestamp(bucket)];
            r.extend(key_vals.iter().cloned());
            r.extend(agg_vals);
            r
        };
        // LINEAR anchors: per aggregate column, the observed values
        // that may anchor interpolation — numeric and non-NULL (a
        // NULL aggregate, e.g. avg over an all-NULL bucket, means
        // "no measurement": interpolation skips over it to the
        // nearest measured buckets instead of treating NULL as a
        // number).  With an anchor on only one side the value is
        // held constant; with none (all-NULL or non-numeric column)
        // the fill falls back to the previous row's value.  See
        // README's FILL description.
        let linear_anchors: Vec<Vec<(i64, Value)>> = (0..aggregates.len())
            .map(|j| {
                grows
                    .iter()
                    .filter_map(|row| {
                        let v = row.get(agg_off + j)?.clone();
                        let numeric = match &v {
                            Value::Long(_) => true,
                            Value::Float(f) => !f.is_nan(),
                            // Task N3: bigint/numeric aggregates now
                            // return `Numeric`; they anchor LINEAR
                            // fill like `Long` did.
                            Value::Numeric(d) => !d.is_special(),
                            _ => false,
                        };
                        numeric.then(|| {
                            (
                                value_to_ts(row.first().unwrap_or(&Value::Null))
                                    .unwrap_or(i64::MIN),
                                v,
                            )
                        })
                    })
                    .collect()
            })
            .collect();
        // Cache for zoned LINEAR step counts between anchor pairs
        // (segment base offsets repeat for every filled bucket).
        let zoned_step_cache: std::cell::RefCell<std::collections::HashMap<(i64, i64), i128>> =
            std::cell::RefCell::new(std::collections::HashMap::new());
        let fill_agg = |prev: &[Value],
                        _next: &[Value],
                        step: i128,
                        total: i128,
                        bucket: i64,
                        seg_pb: i64,
                        seg_nb: i64|
         -> Vec<Value> {
            match &sample.fill {
                FillSpec::Null => aggregates
                    .iter()
                    .map(|d| {
                        if d.func == AggFunc::Count {
                            Value::Long(0)
                        } else {
                            Value::Null
                        }
                    })
                    .collect(),
                FillSpec::Const(v) => aggregates
                    .iter()
                    .map(|d| {
                        if d.func == AggFunc::Count {
                            Value::Long(0)
                        } else {
                            v.clone()
                        }
                    })
                    .collect(),
                FillSpec::Prev => prev.to_vec(),
                FillSpec::Linear => aggregates
                    .iter()
                    .enumerate()
                    .map(|(j, _)| {
                        let trunc_int = linear_int.get(j).copied().unwrap_or(false);
                        let pv = prev.get(j).cloned().unwrap_or(Value::Null);
                        let anchors = &linear_anchors[j];
                        let prev_anchor = anchors.iter().rev().find(|(ab, _)| *ab < bucket);
                        let next_anchor = anchors.iter().find(|(ab, _)| *ab > bucket);
                        match (prev_anchor, next_anchor) {
                            (Some((pa_b, pa_v)), Some((na_b, na_v))) => {
                                // Steps are counted in bucket steps
                                // between the anchors. Zoned: boundary
                                // counts (23 h/25 h days, repeated
                                // fall-back hour), composed from the
                                // segment ends so the per-bucket walk
                                // is only over the (usually zero-length)
                                // anchor-to-segment bases. Plain: exact
                                // instant division, as before.
                                let (step_a, total_a) = match fill_zone.as_ref() {
                                    Some(z) => {
                                        let mut cache = zoned_step_cache.borrow_mut();
                                        let pre =
                                            *cache.entry((*pa_b, seg_pb)).or_insert_with(|| {
                                                zoned_steps_between(
                                                    z,
                                                    *pa_b,
                                                    seg_pb,
                                                    sample.interval_ns,
                                                    i64::MAX / 2,
                                                )
                                                .unwrap_or(0)
                                            });
                                        let post =
                                            *cache.entry((seg_nb, *na_b)).or_insert_with(|| {
                                                zoned_steps_between(
                                                    z,
                                                    seg_nb,
                                                    *na_b,
                                                    sample.interval_ns,
                                                    i64::MAX / 2,
                                                )
                                                .unwrap_or(0)
                                            });
                                        (pre + step, pre + total + post)
                                    }
                                    None => (
                                        (i128::from(bucket) - i128::from(*pa_b))
                                            / i128::from(sample.interval_ns),
                                        (i128::from(*na_b) - i128::from(*pa_b))
                                            / i128::from(sample.interval_ns),
                                    ),
                                };
                                match (pa_v, na_v) {
                                    (Value::Long(a), Value::Long(b)) => {
                                        let s = if trunc_int {
                                            interp_trunc_i128(
                                                *a as i128, *b as i128, step_a, total_a,
                                            )
                                        } else {
                                            let adj = div_round_i128(
                                                (*b as i128 - *a as i128) * step_a,
                                                total_a,
                                            );
                                            *a as i128 + adj
                                        };
                                        Value::Long(i64::try_from(s).unwrap_or(if s > 0 {
                                            i64::MAX
                                        } else {
                                            i64::MIN
                                        }))
                                    }
                                    (Value::Float(a), Value::Float(b)) => Value::Float(
                                        a + (b - a) * (step_a as f64) / (total_a as f64),
                                    ),
                                    (Value::Long(a), Value::Float(b)) => Value::Float(
                                        *a as f64
                                            + (b - *a as f64) * (step_a as f64) / (total_a as f64),
                                    ),
                                    (Value::Float(a), Value::Long(b)) => Value::Float(
                                        a + (*b as f64 - a) * (step_a as f64) / (total_a as f64),
                                    ),
                                    (Value::Numeric(a), Value::Numeric(b)) => {
                                        if trunc_int {
                                            interp_decimal_fill_trunc0(a, b, step_a, total_a)
                                                .map(Value::Numeric)
                                                .unwrap_or_else(|| pa_v.clone())
                                        } else {
                                            interp_decimal_fill(a, b, step_a, total_a)
                                                .map(Value::Numeric)
                                                .unwrap_or_else(|| pa_v.clone())
                                        }
                                    }
                                    (Value::Long(a), Value::Numeric(b)) => interp_decimal_fill(
                                        &Decimal::from_i64(*a),
                                        b,
                                        step_a,
                                        total_a,
                                    )
                                    .map(Value::Numeric)
                                    .unwrap_or_else(|| pa_v.clone()),
                                    (Value::Numeric(a), Value::Long(b)) => interp_decimal_fill(
                                        a,
                                        &Decimal::from_i64(*b),
                                        step_a,
                                        total_a,
                                    )
                                    .map(Value::Numeric)
                                    .unwrap_or_else(|| pa_v.clone()),
                                    (Value::Float(a), Value::Numeric(b)) => Value::Float(
                                        a + (b.to_f64() - a) * (step_a as f64) / (total_a as f64),
                                    ),
                                    (Value::Numeric(a), Value::Float(b)) => Value::Float(
                                        a.to_f64()
                                            + (b - a.to_f64()) * (step_a as f64) / (total_a as f64),
                                    ),
                                    _ => pa_v.clone(),
                                }
                            }
                            (Some((_, pa_v)), None) => pa_v.clone(),
                            (None, Some((_, na_v))) => na_v.clone(),
                            (None, None) => pv,
                        }
                    })
                    .collect(),
                FillSpec::None => Vec::new(),
            }
        };
        for seg in 0..grows.len() {
            if seg > 0 {
                let prev_row = &grows[seg - 1];
                let next_row = &grows[seg];
                let pb = value_to_ts(prev_row.first().unwrap_or(&Value::Null)).unwrap_or(i64::MIN);
                let nb = value_to_ts(next_row.first().unwrap_or(&Value::Null)).unwrap_or(i64::MIN);
                let prev_agg: Vec<Value> = prev_row.get(agg_off..).unwrap_or(&[]).to_vec();
                let next_agg: Vec<Value> = next_row.get(agg_off..).unwrap_or(&[]).to_vec();
                match fill_zone.as_ref() {
                    Some(z) => {
                        // Wall-space stepping: enumerate the zone's
                        // bucket boundaries between the observed
                        // labels (23 h spring day, repeated fall-back
                        // hour) instead of dividing instants.
                        let labels = zoned_boundaries_between(z, pb, nb, sample.interval_ns);
                        let total = labels.len() as i128 + 1;
                        for (idx, b) in labels.into_iter().enumerate() {
                            let s = idx as i128 + 1;
                            out.push(make_row(
                                b,
                                fill_agg(&prev_agg, &next_agg, s, total, b, pb, nb),
                            ));
                        }
                    }
                    None => {
                        let total = ((nb as i128 - pb as i128) / sample.interval_ns as i128).max(0);
                        let mut s: i128 = 1;
                        while s < total {
                            let b =
                                pb.saturating_add((s as i64).saturating_mul(sample.interval_ns));
                            out.push(make_row(
                                b,
                                fill_agg(&prev_agg, &next_agg, s, total, b, pb, nb),
                            ));
                            s += 1;
                        }
                    }
                }
            }
            out.push(grows[seg].clone());
        }
    }
    Ok(out)
}

/// LINEAR interpolation between two anchor values (shared arms of
/// the generic calendar-grid fill below; mirrors the interpolation
/// in `apply_sample_fill`).
fn interp_anchor_fill(pa: &Value, na: &Value, step: i128, total: i128, trunc_int: bool) -> Value {
    match (pa, na) {
        (Value::Long(a), Value::Long(b)) => {
            let s = if trunc_int {
                interp_trunc_i128(*a as i128, *b as i128, step, total)
            } else {
                let adj = div_round_i128((*b as i128 - *a as i128) * step, total);
                *a as i128 + adj
            };
            Value::Long(i64::try_from(s).unwrap_or(if s > 0 { i64::MAX } else { i64::MIN }))
        }
        (Value::Float(a), Value::Float(b)) => {
            Value::Float(a + (b - a) * (step as f64) / (total as f64))
        }
        (Value::Long(a), Value::Float(b)) => {
            Value::Float(*a as f64 + (b - *a as f64) * (step as f64) / (total as f64))
        }
        (Value::Float(a), Value::Long(b)) => {
            Value::Float(a + (*b as f64 - a) * (step as f64) / (total as f64))
        }
        (Value::Numeric(a), Value::Numeric(b)) => {
            if trunc_int {
                interp_decimal_fill_trunc0(a, b, step, total)
                    .map(Value::Numeric)
                    .unwrap_or_else(|| pa.clone())
            } else {
                interp_decimal_fill(a, b, step, total)
                    .map(Value::Numeric)
                    .unwrap_or_else(|| pa.clone())
            }
        }
        (Value::Long(a), Value::Numeric(b)) => {
            interp_decimal_fill(&Decimal::from_i64(*a), b, step, total)
                .map(Value::Numeric)
                .unwrap_or_else(|| pa.clone())
        }
        (Value::Numeric(a), Value::Long(b)) => {
            interp_decimal_fill(a, &Decimal::from_i64(*b), step, total)
                .map(Value::Numeric)
                .unwrap_or_else(|| pa.clone())
        }
        (Value::Float(a), Value::Numeric(b)) => {
            Value::Float(a + (b.to_f64() - a) * (step as f64) / (total as f64))
        }
        (Value::Numeric(a), Value::Float(b)) => {
            Value::Float(a.to_f64() + (b - a.to_f64()) * (step as f64) / (total as f64))
        }
        _ => pa.clone(),
    }
}

/// FILL expansion on calendar / offset / FROM-anchored grids.
/// Sequences come from the wall-space label generators above.
/// With `FROM ... TO ...`, the grid is anchored at FROM and labels
/// run while `< TO`: NULL/CONST/PREV synthetics are emitted before
/// the first and after the last observed bucket (PREV before the
/// first observed bucket is all-NULL — there is no previous), while
/// LINEAR emits nothing outside the observed span. Without FROM,
/// synthetics fill only between the first and last observed
/// buckets, exactly like the fixed-width path.
fn apply_sample_fill_generic(
    mut rows: Vec<Vec<Value>>,
    sample: &SamplePlan,
    aggregates: &[AggregateDef],
    dict: &SymSnapshot,
    linear_int: &[bool],
) -> Result<Vec<Vec<Value>>> {
    let fill_cap_err = || {
        Error::Unsupported("SAMPLE BY FILL would generate more than 5000000 buckets".to_string())
    };
    let zone = sample
        .zone
        .as_deref()
        .and_then(|n| crate::sql::tz::parse_zone(n).ok());
    let zone_ref = zone.as_ref();
    let nkeys = sample.key_cols.len();
    let agg_off = 1 + nkeys;
    if matches!(sample.fill, FillSpec::None) {
        if sample.from_wall_ns.is_some() {
            let lo = sample_from_instant(sample, zone_ref).unwrap_or(i64::MIN);
            let hi = sample_to_instant(sample, zone_ref).unwrap_or(i64::MAX);
            rows.retain(|r| {
                let t = value_to_ts(r.first().unwrap_or(&Value::Null)).unwrap_or(i64::MIN);
                t >= lo && t < hi
            });
        }
        return Ok(rows);
    }
    // #312: no float widening here either — integer columns keep
    // their type in observed rows; `linear_int` truncates only the
    // interpolated values in `interp_anchor_fill`.
    if rows.is_empty() {
        if sample.key_cols.is_empty()
            && sample.from_wall_ns.is_some()
            && !matches!(sample.fill, FillSpec::Linear)
        {
            let seq = sample_range_labels(sample, zone_ref).ok_or_else(fill_cap_err)?;
            let agg_vals = generic_synth_agg(sample, aggregates, None);
            return Ok(seq
                .into_iter()
                .map(|b| {
                    let mut r = vec![Value::Timestamp(b)];
                    r.extend(agg_vals.iter().cloned());
                    r
                })
                .collect());
        }
        return Ok(rows);
    }
    let range_seq: Option<Vec<i64>> =
        if sample.from_wall_ns.is_some() && !matches!(sample.fill, FillSpec::Linear) {
            Some(sample_range_labels(sample, zone_ref).ok_or_else(fill_cap_err)?)
        } else {
            None
        };
    let from_inst = sample_from_instant(sample, zone_ref);
    let to_inst = sample_to_instant(sample, zone_ref);
    let mut group_order: Vec<Vec<KeyVal>> = Vec::new();
    let mut groups: HashMap<Vec<KeyVal>, Vec<Vec<Value>>> = HashMap::new();
    for row in rows {
        let key: Vec<KeyVal> = row
            .get(1..agg_off)
            .unwrap_or(&[])
            .iter()
            .map(KeyVal::of)
            .collect();
        if !groups.contains_key(&key) {
            group_order.push(key.clone());
        }
        groups.entry(key).or_default().push(row);
    }
    let mut out: Vec<Vec<Value>> = Vec::new();
    for key in &group_order {
        let mut grows = groups.remove(key).unwrap_or_default();
        grows.sort_by(|a, b| {
            compare_values(
                a.first().unwrap_or(&Value::Null),
                b.first().unwrap_or(&Value::Null),
                dict,
            )
        });
        if grows.is_empty() {
            continue;
        }
        let key_vals: Vec<Value> = grows[0].get(1..agg_off).unwrap_or(&[]).to_vec();
        let make_row = |bucket: i64, agg_vals: Vec<Value>| -> Vec<Value> {
            let mut r = vec![Value::Timestamp(bucket)];
            r.extend(key_vals.iter().cloned());
            r.extend(agg_vals);
            r
        };
        let mut obs: HashMap<i64, Vec<Value>> = HashMap::new();
        for row in &grows {
            let lab = value_to_ts(row.first().unwrap_or(&Value::Null)).unwrap_or(i64::MIN);
            if let (Some(lo), Some(hi)) = (from_inst, to_inst) {
                if !(lab >= lo && lab < hi) {
                    continue;
                }
            }
            obs.insert(lab, row.get(agg_off..).unwrap_or(&[]).to_vec());
        }
        if obs.is_empty() {
            continue;
        }
        let mut obs_labels: Vec<i64> = obs.keys().copied().collect();
        obs_labels.sort_unstable();
        let anchor_wall: Option<i64> = if sample.align_first && sample.calendar.is_some() {
            let first = obs_labels[0];
            Some(match zone_ref {
                Some(z) => z.utc_to_wall(first),
                None => first,
            })
        } else {
            None
        };
        let mut seq: Vec<i64> = if let Some(rs) = &range_seq {
            rs.clone()
        } else {
            sample_labels_between(
                sample,
                zone_ref,
                obs_labels[0],
                obs_labels[obs_labels.len() - 1],
                anchor_wall,
            )
            .ok_or_else(fill_cap_err)?
        };
        if seq.is_empty() {
            continue;
        }
        // Observed labels are grid labels by construction; merge any
        // straggler defensively so no observed row is ever dropped.
        {
            let have: std::collections::HashSet<i64> = seq.iter().copied().collect();
            for l in &obs_labels {
                if !have.contains(l) {
                    seq.push(*l);
                }
            }
            seq.sort_unstable();
            seq.dedup();
            if seq.len() > 5_000_000 {
                return Err(fill_cap_err());
            }
        }
        let pos_of: HashMap<i64, usize> = seq.iter().enumerate().map(|(i, l)| (*l, i)).collect();
        let first_obs_pos = obs_labels
            .iter()
            .filter_map(|l| pos_of.get(l).copied())
            .min()
            .unwrap_or(0);
        let last_obs_pos = obs_labels
            .iter()
            .filter_map(|l| pos_of.get(l).copied())
            .max()
            .unwrap_or(0);
        let anchors: Vec<Vec<(usize, Value)>> = (0..aggregates.len())
            .map(|j| {
                obs_labels
                    .iter()
                    .filter_map(|l| {
                        let v = obs.get(l)?.get(j)?.clone();
                        let numeric = match &v {
                            Value::Long(_) => true,
                            Value::Float(f) => !f.is_nan(),
                            Value::Numeric(d) => !d.is_special(),
                            _ => false,
                        };
                        numeric.then(|| (pos_of[l], v))
                    })
                    .collect()
            })
            .collect();
        let prev_obs_agg = |pos: usize| -> Option<Vec<Value>> {
            obs_labels
                .iter()
                .rev()
                .find(|l| pos_of[*l] < pos)
                .and_then(|l| obs.get(l).cloned())
        };
        for (pos, label) in seq.iter().enumerate() {
            let label = *label;
            if let Some(agg) = obs.get(&label) {
                out.push(make_row(label, agg.clone()));
                continue;
            }
            match &sample.fill {
                FillSpec::None => {}
                FillSpec::Null | FillSpec::Const(_) => {
                    let agg_vals = generic_synth_agg(sample, aggregates, None);
                    out.push(make_row(label, agg_vals));
                }
                FillSpec::Prev => {
                    let agg_vals =
                        generic_synth_agg(sample, aggregates, prev_obs_agg(pos).as_deref());
                    out.push(make_row(label, agg_vals));
                }
                FillSpec::Linear => {
                    if sample.from_wall_ns.is_some() && (pos < first_obs_pos || pos > last_obs_pos)
                    {
                        continue;
                    }
                    let fallback = prev_obs_agg(pos);
                    let agg_vals = aggregates
                        .iter()
                        .enumerate()
                        .map(|(j, _)| {
                            let anchors_j = &anchors[j];
                            let prev_a = anchors_j.iter().rev().find(|(p, _)| *p < pos);
                            let next_a = anchors_j.iter().find(|(p, _)| *p > pos);
                            match (prev_a, next_a) {
                                (Some((pp, pv)), Some((np, nv))) => interp_anchor_fill(
                                    pv,
                                    nv,
                                    (pos - *pp) as i128,
                                    (*np - *pp) as i128,
                                    linear_int.get(j).copied().unwrap_or(false),
                                ),
                                (Some((_, pv)), None) => pv.clone(),
                                (None, Some((_, nv))) => nv.clone(),
                                (None, None) => fallback
                                    .as_ref()
                                    .and_then(|p| p.get(j).cloned())
                                    .unwrap_or(Value::Null),
                            }
                        })
                        .collect();
                    out.push(make_row(label, agg_vals));
                }
            }
        }
    }
    Ok(out)
}

/// Shared SAMPLE BY tail: HAVING filter (observed groups, before
/// FILL), FILL expansion, default bucket/key ordering, projection and
/// ORDER BY/LIMIT evaluation. `rows` are synthetic
/// `[bucket, keys..., aggregates...]` rows.
pub(super) fn finish_sample_by(
    plan: &SelectPlan,
    sample: &SamplePlan,
    group_by: &[Expr],
    out_plan: &SelectPlan,
    rows: Vec<Vec<Value>>,
    dict_ref: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<ResultSet> {
    check_token(cancel)?;
    let nkey = group_by.len();
    // No HAVING: rows pass through untouched (the loop below would
    // only move them into a second Vec).
    let observed: Vec<Vec<Value>> = if out_plan.having.is_none() {
        rows
    } else {
        let mut observed: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
        for (ri, row) in rows.into_iter().enumerate() {
            if ri & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            let having = out_plan.having.as_ref().unwrap_or_else(|| unreachable!());
            // Borrow segments instead of cloning both per row.
            let klen = nkey.min(row.len());
            let agg_values: &[Value] = if row.len() >= nkey { &row[nkey..] } else { &[] };
            let verdict =
                eval_group_expr(having, group_by, &row[..klen], agg_values, dict_ref, now_ns)?;
            if !matches!(verdict, Value::Bool(true)) {
                continue;
            }
            observed.push(row);
        }
        observed
    };
    let linear_int = sample_linear_int_agg_flags(plan);
    let rows = apply_sample_fill(observed, sample, &plan.aggregates, dict_ref, &linear_int)?;
    let mut filled_rows = rows;
    // Direct resolvers, computed once: when every projection /
    // ORDER BY item resolves to a group key or aggregate slot,
    // `eval_group_expr`'s per-row re-search of `group_by` (and the
    // Entry build/clone/sort/resolve chain) can be skipped entirely.
    #[derive(Clone, Copy)]
    enum GroupRef {
        Key(usize),
        Agg(usize),
    }
    fn resolve_group_ref(expr: &Expr, group_by: &[Expr]) -> Option<GroupRef> {
        if let Some(pos) = group_by.iter().position(|g| g == expr) {
            return Some(GroupRef::Key(pos));
        }
        match expr {
            Expr::Aggregate { id, .. } => Some(GroupRef::Agg(*id)),
            _ => None,
        }
    }
    let proj_refs: Option<Vec<GroupRef>> = out_plan
        .projection
        .iter()
        .map(|item| resolve_group_ref(&item.expr, group_by))
        .collect();
    let order_refs: Option<Vec<GroupRef>> = out_plan
        .order_by
        .iter()
        .map(|item| resolve_group_ref(&item.expr, group_by))
        .collect();
    // Fast path (perf-queries Q9all finish): no FILL, no DISTINCT, no
    // cancel token, and every projection/ORDER BY item resolves
    // directly. Rows are sorted in place with the exact generic
    // comparators (stable parallel sort == stable serial sort), then
    // columns are built straight from the sorted rows. Any value kind
    // `build_sample_column` cannot mirror exactly bails to the
    // generic Entry path below (re-sorting is then a stable no-op).
    if cancel.is_none()
        && matches!(sample.fill, FillSpec::None)
        && !out_plan.distinct
        && plan.order_by.is_empty() == out_plan.order_by.is_empty()
    {
        if let (Some(prefs), Some(orefs)) = (&proj_refs, &order_refs) {
            let pos_of = |r: GroupRef| -> usize {
                match r {
                    GroupRef::Key(i) => i,
                    GroupRef::Agg(id) => nkey + id,
                }
            };
            if filled_rows.len() >= 2 {
                if plan.order_by.is_empty() {
                    let cmp = |a: &Vec<Value>, b: &Vec<Value>| {
                        for pos in 0..nkey {
                            let ord = compare_values(
                                a.get(pos).unwrap_or(&Value::Null),
                                b.get(pos).unwrap_or(&Value::Null),
                                dict_ref,
                            );
                            if ord != std::cmp::Ordering::Equal {
                                return ord;
                            }
                        }
                        std::cmp::Ordering::Equal
                    };
                    let already = filled_rows
                        .windows(2)
                        .all(|w| cmp(&w[0], &w[1]) != std::cmp::Ordering::Greater);
                    if !already {
                        if filled_rows.len() >= 16_384 {
                            filled_rows.par_sort_by(cmp);
                        } else {
                            filled_rows.sort_by(cmp);
                        }
                    }
                } else {
                    let cmp = |a: &Vec<Value>, b: &Vec<Value>| {
                        for (idx, item) in out_plan.order_by.iter().enumerate() {
                            let ord = compare_key(
                                a.get(pos_of(orefs[idx])).unwrap_or(&Value::Null),
                                b.get(pos_of(orefs[idx])).unwrap_or(&Value::Null),
                                item,
                                dict_ref,
                            );
                            if ord != std::cmp::Ordering::Equal {
                                return ord;
                            }
                        }
                        std::cmp::Ordering::Equal
                    };
                    let already = filled_rows
                        .windows(2)
                        .all(|w| cmp(&w[0], &w[1]) != std::cmp::Ordering::Greater);
                    if !already {
                        if filled_rows.len() >= 16_384 {
                            filled_rows.par_sort_by(cmp);
                        } else {
                            filled_rows.sort_by(cmp);
                        }
                    }
                }
            }
            let start = out_plan.offset.min(filled_rows.len());
            let end = out_plan.limit.map_or(filled_rows.len(), |l| {
                start.saturating_add(l).min(filled_rows.len())
            });
            let slice = &filled_rows[start..end];
            let tys = out_plan.output_types();
            let cols: Option<Vec<ResultColumn>> = if slice.len() >= 16_384 {
                let stmt_ctx = super::super::stmt_context::StmtContext::capture();
                (0..prefs.len())
                    .into_par_iter()
                    .map(|i| {
                        let _ctx_guard = stmt_ctx.enter();
                        build_sample_column(slice, pos_of(prefs[i]), tys[i])
                    })
                    .collect()
            } else {
                prefs
                    .iter()
                    .enumerate()
                    .map(|(i, &r)| build_sample_column(slice, pos_of(r), tys[i]))
                    .collect()
            };
            if let Some(columns) = cols {
                return Ok(ResultSet {
                    column_names: out_plan.output_names(),
                    columns,
                    column_types: tys.clone(),
                    column_oids: wire_oids_for_query(&out_plan.output_names(), &tys),
                });
            }
        }
    }
    if plan.order_by.is_empty() {
        // SAMPLE BY default order: bucket, then group keys. With a
        // token, cancellable merge sort over a row permutation.
        let cmp_filled = |a: &Vec<Value>, b: &Vec<Value>| {
            for pos in 0..nkey {
                let ord = compare_values(
                    a.get(pos).unwrap_or(&Value::Null),
                    b.get(pos).unwrap_or(&Value::Null),
                    dict_ref,
                );
                if ord != std::cmp::Ordering::Equal {
                    return ord;
                }
            }
            std::cmp::Ordering::Equal
        };
        if cancel.is_some() {
            let mut perm: Vec<u32> = (0..filled_rows.len() as u32).collect();
            merge_sort_cancellable(
                &mut perm,
                |&a, &b| cmp_filled(&filled_rows[a as usize], &filled_rows[b as usize]),
                cancel,
            )?;
            let mut taken: Vec<Option<Vec<Value>>> = std::mem::take(&mut filled_rows)
                .into_iter()
                .map(Some)
                .collect();
            filled_rows = perm
                .iter()
                .map(|&i| taken[i as usize].take().unwrap_or_default())
                .collect();
        } else {
            filled_rows.sort_by(|a, b| cmp_filled(a, b));
        }
    }
    let mut entries: Vec<Entry> = Vec::with_capacity(filled_rows.len());
    for (ri, row) in filled_rows.into_iter().enumerate() {
        if ri & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        if let (Some(prefs), Some(orefs)) = (&proj_refs, &order_refs) {
            let mut row_iter = row.into_iter();
            let key_values: Vec<Value> = row_iter.by_ref().take(nkey).collect();
            let agg_values: Vec<Value> = row_iter.collect();
            let pick = |refs: &[GroupRef]| -> Vec<Value> {
                refs.iter()
                    .map(|r| match r {
                        GroupRef::Key(i) => key_values.get(*i).cloned().unwrap_or(Value::Null),
                        GroupRef::Agg(id) => agg_values.get(*id).cloned().unwrap_or(Value::Null),
                    })
                    .collect()
            };
            entries.push(Entry {
                values: pick(prefs),
                keys: pick(orefs),
            });
            continue;
        }
        let key_values: Vec<Value> = row.iter().take(nkey).cloned().collect();
        let agg_values: Vec<Value> = row.iter().skip(nkey).cloned().collect();
        let mut values = Vec::with_capacity(out_plan.projection.len());
        for item in &out_plan.projection {
            values.push(eval_group_expr(
                &item.expr,
                group_by,
                &key_values,
                &agg_values,
                dict_ref,
                now_ns,
            )?);
        }
        let mut keys = Vec::with_capacity(out_plan.order_by.len());
        for item in &out_plan.order_by {
            keys.push(eval_group_expr(
                &item.expr,
                group_by,
                &key_values,
                &agg_values,
                dict_ref,
                now_ns,
            )?);
        }
        entries.push(Entry { values, keys });
    }
    if out_plan.distinct {
        entries = apply_distinct(entries);
    }
    sort_entries(&mut entries, &out_plan.order_by, dict_ref, cancel)?;
    check_token(cancel)?;
    let entries = apply_offset_limit(entries, out_plan.offset, out_plan.limit);
    entries_to_result_set(out_plan, entries)
}
