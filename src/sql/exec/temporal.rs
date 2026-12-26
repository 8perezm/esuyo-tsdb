use super::*;

/// Identifiable time-bucket grouping for incremental refresh:
/// `SAMPLE BY` (calendar-aligned) or `date_trunc(<unit>, <ts>)`
/// in GROUP BY over the single source table.
pub(super) enum BucketSpec {
    Sample { ts_idx: usize, interval_ns: i64 },
    DateTrunc { ts_idx: usize, unit: String },
}

impl BucketSpec {
    pub(super) fn bucket_of(&self, ts: i64) -> Option<i64> {
        if ts == crate::types::TIMESTAMP_NULL {
            return None;
        }
        match self {
            BucketSpec::Sample { interval_ns, .. } => {
                Some(ts.div_euclid(*interval_ns) * interval_ns)
            }
            BucketSpec::DateTrunc { unit, .. } => super::super::value::date_trunc_ns(unit, ts).ok(),
        }
    }

    /// Exclusive end of the bucket containing `bucket_start`
    /// (sampled value `ts` is a member). Fixed-width units add
    /// their width; calendar units add a provably-crossing span
    /// and re-truncate.
    pub(super) fn bucket_end(&self, bucket_start: i64) -> Option<i64> {
        match self {
            BucketSpec::Sample { interval_ns, .. } => bucket_start.checked_add(*interval_ns),
            BucketSpec::DateTrunc { unit, .. } => {
                const SEC: i64 = 1_000_000_000;
                const DAY: i64 = 86_400 * SEC;
                let span = match unit.as_str() {
                    "millisecond" => 1_000_000,
                    "second" => SEC,
                    "minute" => 60 * SEC,
                    "hour" => 3_600 * SEC,
                    "day" => DAY,
                    "week" => 7 * DAY,
                    "month" => 31 * DAY,
                    "quarter" => 93 * DAY,
                    "year" => 366 * DAY,
                    _ => return None,
                };
                super::super::value::date_trunc_ns(unit, bucket_start.checked_add(span)?).ok()
            }
        }
    }
}

/// Convert one scalar into the typed column vector for `def`,
/// mirroring the old `coerce_for_column` + storage-builder semantics.
/// Assignment-cast conversion for temporal values entering a column
/// PostgreSQL applies the session-zone assignment cast when a
/// plain TIMESTAMP (or DATE) is stored into a TIMESTAMPTZ column and
/// vice versa, but `RawScalar` erases that distinction, so the VALUES /
/// UPDATE paths must convert the evaluated `Value` before erasure.
/// Mirrors `cast_expr_scalar`'s temporal arms. Returns a borrow when no
/// conversion applies (the common INSERT path stays allocation-free).
pub(super) fn convert_temporal_assignment<'v>(
    v: &'v Value,
    src: SqlType,
    def: &ColumnDef,
) -> std::borrow::Cow<'v, Value> {
    use std::borrow::Cow;
    let zone = || super::super::tz::current_zone();
    // The evaluated Value alone cannot drive this: TIMESTAMPTZ/TIME travel
    // as Timestamp scalars, so an instant may arrive labelled
    // Value::Timestamp. The planned source type `src` is authoritative.
    let ns = match v {
        Value::Timestamp(ns) | Value::TimestampTz(ns) | Value::Date(ns) | Value::Time(ns) => ns,
        _ => return Cow::Borrowed(v),
    };
    if *ns == TIMESTAMP_NULL {
        return Cow::Borrowed(v);
    }
    // identity arms whose value already carries
    // the exact output variant need no re-tagging — borrow instead of
    // allocating an owned copy per row. Guards mirror the match arms
    // below one-to-one (same src/target pairs, same output variant).
    match (src, v) {
        (SqlType::Timestamp, Value::Timestamp(_))
            if !def.is_timestamptz() && !def.is_date() && !def.is_time() =>
        {
            return Cow::Borrowed(v);
        }
        (SqlType::Date, Value::Date(_)) if !def.is_timestamptz() => {
            return Cow::Borrowed(v);
        }
        (SqlType::TimestampTz, Value::TimestampTz(_)) if def.is_timestamptz() => {
            return Cow::Borrowed(v);
        }
        _ => {}
    }
    // also normalise the variant to the source type on the
    // identity arms, so a TIMESTAMPTZ source travelling as
    // `Value::Timestamp` (instant) re-tags correctly downstream
    // (`RawScalar::from_value` in the successor merge) instead of
    // being re-read as wall time by `push_typed`.
    match src {
        SqlType::Timestamp | SqlType::Date if def.is_timestamptz() => {
            Cow::Owned(Value::TimestampTz(zone().wall_to_utc(*ns)))
        }
        SqlType::Timestamp if def.is_date() => {
            Cow::Owned(Value::Date(crate::sql::value::start_of_day_ns(*ns)))
        }
        SqlType::Timestamp if def.is_time() => {
            Cow::Owned(Value::Time(ns.rem_euclid(86_400_000_000_000)))
        }
        SqlType::Timestamp => Cow::Owned(Value::Timestamp(*ns)),
        SqlType::Date => Cow::Owned(Value::Date(*ns)),
        SqlType::TimestampTz if def.is_timestamptz() => Cow::Owned(Value::TimestampTz(*ns)),
        SqlType::TimestampTz if def.is_date() => Cow::Owned(Value::Date(
            crate::sql::value::start_of_day_ns(zone().utc_to_wall(*ns)),
        )),
        SqlType::TimestampTz if def.is_time() => Cow::Owned(Value::Time(
            zone().utc_to_wall(*ns).rem_euclid(86_400_000_000_000),
        )),
        SqlType::TimestampTz if def.is_timestamp_column() => {
            Cow::Owned(Value::Timestamp(zone().utc_to_wall(*ns)))
        }
        _ => Cow::Borrowed(v),
    }
}

// The ONE central assignment-cast conversion: storage ns for
// a temporal source of kind `src` entering column `def`, through
// the session zone. `push_typed` and `PartitionedColumns::
// partition_date` both funnel through here, so every ingest path
// (fast INSERT, bound parameters, executemany, INSERT..SELECT,
// COPY-decoded scalars, defaults, generated columns) converts
// identically. The NULL sentinel passes through untouched.
// one-entry thread-local memo for the
// zone-converting arms of `convert_temporal_ns`. INSERT..SELECT of
// a constant wall literal into a TIMESTAMPTZ column re-converts the
// same (zone, source kind, target typmod, ns) per row; pristine main
// pushed the raw ns, so the per-row `wall_to_utc` (66 ns measured)
// showed up as +30 % on that path. The key carries the full session
// `super::tz::Zone` value, the source kind and the target typmod,
// so a zone change, a different target class or a varying value
// always misses — the same completeness argument as the UPDATE
// cast cache, one entry deep. Zone-free arms never consult it.
pub(super) type TemporalConvMemo =
    std::cell::RefCell<Option<(super::super::tz::Zone, u8, i32, i64, i64)>>;

fn temporal_memo<F: FnOnce(&super::super::tz::Zone) -> i64>(
    zone: &super::super::tz::Zone,
    src_disc: u8,
    typmod: i32,
    ns: i64,
    compute: F,
) -> i64 {
    if let Some(out) = TEMPORAL_CONV_MEMO.with(|m| {
        let m = m.borrow();
        match m.as_ref() {
            Some((z, s, t, n, out)) if z == zone && *s == src_disc && *t == typmod && *n == ns => {
                Some(*out)
            }
            _ => None,
        }
    }) {
        return out;
    }
    let out = compute(zone);
    TEMPORAL_CONV_MEMO.with(|m| {
        *m.borrow_mut() = Some((zone.clone(), src_disc, typmod, ns, out));
    });
    out
}

pub(super) fn convert_temporal_ns(src: SqlType, ns: i64, def: &ColumnDef) -> i64 {
    if ns == TIMESTAMP_NULL || def.ty != ColumnType::Timestamp {
        return ns;
    }
    // decide the conversion per (source kind,
    // target kind) pair BEFORE any session-zone lookup, and resolve
    // the zone only in the arms that actually convert. Identity
    // arms (already-typed same-kind values — storage values copied
    // through `from_value_for_def`, INSERT..SELECT/COPY re-pushes,
    // successor merges) and the zone-free DATE/TIME arms return
    // without touching the thread-local zone at all; the shape
    // fetched `current_zone()` unconditionally, costing a zone
    // lookup per value per row even for no-op conversions.
    if def.is_timestamptz() {
        match src {
            SqlType::TimestampTz => ns,
            SqlType::Timestamp | SqlType::Date => {
                let zone = super::super::tz::current_zone();
                temporal_memo(&zone, sql_type_disc(src), def.typmod, ns, |z| {
                    z.wall_to_utc(ns)
                })
            }
            _ => ns,
        }
    } else if def.is_date() {
        match src {
            SqlType::TimestampTz => {
                let zone = super::super::tz::current_zone();
                temporal_memo(&zone, sql_type_disc(src), def.typmod, ns, |z| {
                    crate::sql::value::start_of_day_ns(z.utc_to_wall(ns))
                })
            }
            SqlType::Timestamp | SqlType::Date => crate::sql::value::start_of_day_ns(ns),
            _ => ns,
        }
    } else if def.is_time() {
        match src {
            SqlType::TimestampTz => {
                let zone = super::super::tz::current_zone();
                temporal_memo(&zone, sql_type_disc(src), def.typmod, ns, |z| {
                    z.utc_to_wall(ns).rem_euclid(86_400_000_000_000)
                })
            }
            SqlType::Timestamp | SqlType::Date => ns.rem_euclid(86_400_000_000_000),
            _ => ns,
        }
    } else {
        match src {
            SqlType::TimestampTz => {
                let zone = super::super::tz::current_zone();
                temporal_memo(&zone, sql_type_disc(src), def.typmod, ns, |z| {
                    z.utc_to_wall(ns)
                })
            }
            _ => ns,
        }
    }
}

/// chunk-level temporal append plan: decided ONCE per column
/// per INSERT..SELECT statement from (source kind, target kind),
/// mirroring `convert_temporal_ns` arm-for-arm. The memo in
/// `convert_temporal_ns` stays for the scalar paths (VALUES
/// literals, bound params, defaults); the bulk path resolves the
/// zone once and converts with a register-cached tight loop
/// (constant columns convert once per run of equal values).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TemporalPlan {
    Identity,
    WallToUtc,
    UtcToWall,
    UtcToWallDate,
    StartOfDay,
    UtcToWallTime,
    RemEuclid,
}

pub(super) fn temporal_plan(src: SqlType, def: &ColumnDef) -> Option<TemporalPlan> {
    if def.ty != ColumnType::Timestamp {
        return None;
    }
    Some(if def.is_timestamptz() {
        match src {
            SqlType::TimestampTz => TemporalPlan::Identity,
            SqlType::Timestamp | SqlType::Date => TemporalPlan::WallToUtc,
            _ => TemporalPlan::Identity,
        }
    } else if def.is_date() {
        match src {
            SqlType::TimestampTz => TemporalPlan::UtcToWallDate,
            SqlType::Timestamp | SqlType::Date => TemporalPlan::StartOfDay,
            _ => TemporalPlan::Identity,
        }
    } else if def.is_time() {
        match src {
            SqlType::TimestampTz => TemporalPlan::UtcToWallTime,
            SqlType::Timestamp | SqlType::Date => TemporalPlan::RemEuclid,
            _ => TemporalPlan::Identity,
        }
    } else {
        match src {
            SqlType::TimestampTz => TemporalPlan::UtcToWall,
            _ => TemporalPlan::Identity,
        }
    })
}

pub(super) fn apply_temporal_plan(
    plan: TemporalPlan,
    ns: i64,
    zone: &crate::sql::tz::Zone,
    cache: &mut (i64, i64, bool),
) -> i64 {
    if ns == TIMESTAMP_NULL {
        return TIMESTAMP_NULL;
    }
    match plan {
        TemporalPlan::Identity => ns,
        TemporalPlan::StartOfDay => crate::sql::value::start_of_day_ns(ns),
        TemporalPlan::RemEuclid => ns.rem_euclid(86_400_000_000_000),
        TemporalPlan::WallToUtc
        | TemporalPlan::UtcToWall
        | TemporalPlan::UtcToWallDate
        | TemporalPlan::UtcToWallTime => {
            if cache.2 && cache.0 == ns {
                return cache.1;
            }
            let out = match plan {
                TemporalPlan::WallToUtc => zone.wall_to_utc(ns),
                TemporalPlan::UtcToWall => zone.utc_to_wall(ns),
                TemporalPlan::UtcToWallDate => {
                    crate::sql::value::start_of_day_ns(zone.utc_to_wall(ns))
                }
                _ => zone.utc_to_wall(ns).rem_euclid(86_400_000_000_000),
            };
            *cache = (ns, out, true);
            out
        }
    }
}

pub(super) fn append_temporal_slice(
    out: &mut Vec<i64>,
    vals: &[Option<i64>],
    plan: TemporalPlan,
    zone: &crate::sql::tz::Zone,
) {
    if plan == TemporalPlan::Identity {
        out.extend(vals.iter().map(|v| v.unwrap_or(TIMESTAMP_NULL)));
        return;
    }
    let mut cache = (0i64, 0i64, false);
    for v in vals {
        out.push(match v {
            None => TIMESTAMP_NULL,
            Some(ns) => apply_temporal_plan(plan, *ns, zone, &mut cache),
        });
    }
}

/// Temporal source slice + ingest source kind for a result column,
/// mirroring `RawScalar::from_result_column` tagging (TIME travels
/// as `Timestamp`). `None` for non-temporal result columns.
pub(super) fn result_temporal_src(col: &crate::ResultColumn) -> Option<(SqlType, &[Option<i64>])> {
    use crate::ResultColumn as RC;
    match col {
        RC::Timestamp(v) => Some((SqlType::Timestamp, v)),
        RC::TimestampTz(v) => Some((SqlType::TimestampTz, v)),
        RC::Date(v) => Some((SqlType::Date, v)),
        RC::Time(v) => Some((SqlType::Timestamp, v)),
        _ => None,
    }
}

pub(crate) fn wall_now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

pub(super) fn bucket_start_ns(ts: i64, interval: i64, anchor: i64) -> i64 {
    anchor.saturating_add(
        ts.saturating_sub(anchor)
            .div_euclid(interval)
            .saturating_mul(interval),
    )
}

pub(super) fn weeks_step_ns(n: i64) -> i64 {
    // 7 days per week, saturating (absurd counts are capped by the
    // fill enumeration / label saturations, never panics).
    n.saturating_mul(7)
        .saturating_mul(crate::sql::value::NS_PER_DAY)
}

fn days_in_month_ym(year: i64, month: i64) -> i64 {
    let first = crate::sql::value::days_from_civil(year, month, 1);
    let (ny, nm) = if month >= 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    crate::sql::value::days_from_civil(ny, nm, 1) - first
}

/// `anchor_wall` shifted by `delta_months` calendar months, keeping
/// the anchor's day-of-month and time-of-day, clamped to the target
/// month's length (Jan 31 + 1 month = Feb 28/29, + 2 = Mar 31).
pub(super) fn add_months_clamped_wall(anchor_wall: i64, delta_months: i64) -> i64 {
    let day_ns = crate::sql::value::NS_PER_DAY;
    let anchor_days = anchor_wall.div_euclid(day_ns);
    let tod = anchor_wall.rem_euclid(day_ns);
    let (ay, am, ad) = crate::sql::value::civil_from_days(anchor_days);
    let total = ay
        .saturating_mul(12)
        .saturating_add(i64::from(am) - 1)
        .saturating_add(delta_months);
    let ny = total.div_euclid(12);
    let nm = total.rem_euclid(12) + 1;
    let nd = i64::from(ad).min(days_in_month_ym(ny, nm));
    crate::sql::value::days_from_civil(ny, nm, nd)
        .saturating_mul(day_ns)
        .saturating_add(tod)
}

pub(super) fn months_between_walls(a_wall: i64, b_wall: i64) -> i64 {
    let day_ns = crate::sql::value::NS_PER_DAY;
    let (ay, am, _) = crate::sql::value::civil_from_days(a_wall.div_euclid(day_ns));
    let (by, bm, _) = crate::sql::value::civil_from_days(b_wall.div_euclid(day_ns));
    by.saturating_mul(12)
        .saturating_add(i64::from(bm))
        .saturating_sub(ay.saturating_mul(12).saturating_add(i64::from(am)))
}

/// Largest anchored calendar label wall at or before `wall_ts` on
/// the grid `anchor_wall + k*n_months` (day clamped per target).
pub(super) fn anchored_calendar_label_wall(anchor_wall: i64, wall_ts: i64, n_months: i64) -> i64 {
    if n_months <= 0 {
        return wall_ts;
    }
    let diff = months_between_walls(anchor_wall, wall_ts);
    let mut k = diff.div_euclid(n_months);
    let mut cand = add_months_clamped_wall(anchor_wall, k.saturating_mul(n_months));
    if cand > wall_ts {
        k -= 1;
        cand = add_months_clamped_wall(anchor_wall, k.saturating_mul(n_months));
    }
    cand
}

/// Calendar-aligned month/year label wall: the first day of the
/// epoch-anchored (1970-01) bucket month containing
/// `wall_ts - offset_ns`, plus `offset_ns` back.
pub(super) fn calendar_aligned_label_wall(wall_ts: i64, offset_ns: i64, n_months: i64) -> i64 {
    if n_months <= 0 {
        return wall_ts;
    }
    let day_ns = crate::sql::value::NS_PER_DAY;
    let shifted = wall_ts.saturating_sub(offset_ns);
    let (y, m, _) = crate::sql::value::civil_from_days(shifted.div_euclid(day_ns));
    let total = (y - 1970)
        .saturating_mul(12)
        .saturating_add(i64::from(m) - 1);
    let bucket_total = total - total.rem_euclid(n_months);
    let by = 1970 + bucket_total.div_euclid(12);
    let bm = bucket_total.rem_euclid(12) + 1;
    crate::sql::value::days_from_civil(by, bm, 1)
        .saturating_mul(day_ns)
        .saturating_add(offset_ns)
}

/// Monday-of-ISO-week label wall for `wall_ts` on the epoch-anchored
/// (1969-12-29 Monday) `n_weeks` grid. Delegates to the shared
/// [`crate::sql::value::iso_week_bucket_start_i128`] helper so SAMPLE
/// BY week labels cannot drift from `date_trunc('week')` and the
/// week-spelled bucket functions.
pub(super) fn monday_week_label_wall(wall_ts: i64, n_weeks: i64) -> i64 {
    let out =
        crate::sql::value::iso_week_bucket_start_i128(i128::from(wall_ts), i128::from(n_weeks));
    i64::try_from(out).unwrap_or(if out < 0 { i64::MIN } else { i64::MAX })
}

pub(super) fn anchored_fixed_label_wall(anchor_wall: i64, wall_ts: i64, step: i64) -> i64 {
    if step <= 0 {
        return wall_ts;
    }
    bucket_start_ns(wall_ts, step, anchor_wall)
}

/// PG-resolution instant of a wall reading in `zone` (None = naive).
pub(super) fn resolve_wall_instant(zone: Option<&crate::sql::tz::Zone>, wall: i64) -> i64 {
    match zone {
        Some(z) => z.wall_to_utc(wall),
        None => wall,
    }
}

/// Occurrence-aware instant for a label wall, for a row at `ts`.
pub(super) fn wall_label_to_instant(
    zone: Option<&crate::sql::tz::Zone>,
    label_wall: i64,
    ts: i64,
) -> i64 {
    match zone {
        None => label_wall,
        Some(z) => {
            let cands = z.wall_candidates(label_wall);
            if let Some(&c) = cands.iter().rev().find(|&&c| c <= ts) {
                return c;
            }
            if !cands.is_empty() {
                return cands[0];
            }
            z.gap_boundary_instant(label_wall)
        }
    }
}

/// Every instant labelled by wall `label_wall` (one normally, two in
/// a fall-back overlap, the transition instant in a spring gap).
pub(super) fn wall_label_instants(
    zone: Option<&crate::sql::tz::Zone>,
    label_wall: i64,
) -> Vec<i64> {
    match zone {
        None => vec![label_wall],
        Some(z) => {
            let cands = z.wall_candidates(label_wall);
            if cands.is_empty() {
                vec![z.gap_boundary_instant(label_wall)]
            } else {
                cands
            }
        }
    }
}

/// Every zoned bucket-boundary instant for grid walls in
/// `wall_lo..=wall_hi` (step `interval`), sorted and deduplicated.
/// A gap grid wall contributes the transition instant (which may
/// coincide with the next wall's occurrence — deduplicated).
fn zoned_boundary_instants(
    zone: &crate::sql::tz::Zone,
    wall_lo: i64,
    wall_hi: i64,
    interval: i64,
) -> Vec<i64> {
    let mut out: Vec<i64> = Vec::new();
    let mut w = wall_lo;
    loop {
        let cands = zone.wall_candidates(w);
        if cands.is_empty() {
            out.push(zone.gap_boundary_instant(w));
        } else {
            out.extend(cands);
        }
        if w >= wall_hi {
            break;
        }
        match w.checked_add(interval) {
            Some(next) if next > w => w = next,
            _ => break,
        }
    }
    out.sort_unstable();
    out.dedup();
    out
}

/// Zoned bucket-boundary instants strictly between labels `a` and
/// `b` (the buckets `FILL` must synthesise between two observed
/// buckets). Walks grid walls from one step before `a`'s wall bucket
/// to one step after `b`'s, so gap-transition labels (whose wall is
/// past the gap) and repeated fall-back walls are both covered.
pub(super) fn zoned_boundaries_between(
    zone: &crate::sql::tz::Zone,
    a: i64,
    b: i64,
    interval: i64,
) -> Vec<i64> {
    if b <= a {
        return Vec::new();
    }
    let wall_lo = bucket_start_ns(zone.utc_to_wall(a), interval, 0).saturating_sub(interval);
    let wall_hi = bucket_start_ns(zone.utc_to_wall(b), interval, 0).saturating_add(interval);
    zoned_boundary_instants(zone, wall_lo, wall_hi, interval)
        .into_iter()
        .filter(|&x| x > a && x < b)
        .collect()
}

/// Number of zoned bucket steps from label `a` to label `b` (the
/// count of boundary instants in `(a, b]`). Wall-space: a 47-hour
/// spring-forward span over a 1-day grid is 2 steps, and the
/// fall-back repeated hour counts as its own step (defects #3/#4).
/// Returns `None` when the walk would exceed `cap` wall steps plus
/// a per-day slack for repeated walls, so absurd ranges error out
/// instead of enumerating forever.
pub(super) fn zoned_steps_between(
    zone: &crate::sql::tz::Zone,
    a: i64,
    b: i64,
    interval: i64,
    cap: i64,
) -> Option<i128> {
    if b <= a {
        return Some(0);
    }
    let wall_lo = bucket_start_ns(zone.utc_to_wall(a), interval, 0).saturating_sub(interval);
    let wall_hi = bucket_start_ns(zone.utc_to_wall(b), interval, 0).saturating_add(interval);
    let walk_steps = (i128::from(wall_hi) - i128::from(wall_lo)) / i128::from(interval) + 1;
    let day_slack = (i128::from(b) - i128::from(a)) / i128::from(crate::sql::value::NS_PER_DAY) + 2;
    if walk_steps > i128::from(cap) + 4 * day_slack + 4 {
        return None;
    }
    let bounds = zoned_boundary_instants(zone, wall_lo, wall_hi, interval);
    Some(bounds.iter().filter(|&&x| x > a && x <= b).count() as i128)
}
