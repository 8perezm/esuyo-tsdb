use super::*;

/// Named-zone wall resolution: direct blob fast path first (the
/// per-row `AT TIME ZONE` hot path), sampled probes for gaps and
/// the post-table footer era. Probes go through the ≥2100-aware
/// Zone methods so wall times past the compiled table resolve by
/// the recurring rule too.
pub(super) fn named_wall_to_utc(tz: chrono_tz::Tz, wall_ns: i64) -> i64 {
    if let Some(zone) = blob_zone_for(tz) {
        if let Some(v) = blob_wall_fast(&zone, wall_ns) {
            return v;
        }
    }
    let z = Zone::Named(tz);
    sampled_wall_to_utc(&z, wall_ns)
}

/// All round-tripping instants for `wall_ns` in a named zone (see
/// [`Zone::wall_candidates`]): the same sampled-probe scan
/// [`sampled_wall_to_utc`] uses, collecting every distinct
/// candidate instead of only the chosen one.
pub(super) fn named_wall_candidates(tz: chrono_tz::Tz, wall_ns: i64) -> Vec<i64> {
    let z = Zone::Named(tz);
    sampled_wall_candidates(&z, wall_ns)
}

// ---------------------------------------------------------------------------
// Calendar helpers in a zone
// ---------------------------------------------------------------------------

/// PostgreSQL `timestamptz_trunc_internal` splits units at the day:
/// sub-day units (hour and smaller) keep the source instant's zone
/// offset (`redotz` stays false in PG, so the truncated wall reading
/// is converted back with the offset in effect at the source
/// instant, even when that instant does not round-trip — e.g. the
/// exact Chatham fall-back transition instant, #659), while day-and-
/// larger units re-determine the offset for the truncated wall
/// time with `DetermineTimeZoneOffset` (see [`pg_determine_instant`]),
/// whose result can be a second-occurrence instant after the
/// source (e.g. a midnight fall-back day start).
fn trunc_is_subday(unit: &str) -> bool {
    matches!(
        unit.trim().to_ascii_lowercase().as_str(),
        "hour"
            | "hours"
            | "minute"
            | "minutes"
            | "second"
            | "seconds"
            | "millisecond"
            | "milliseconds"
            | "microsecond"
            | "microseconds"
    )
}

/// First DST-transition instant strictly after `t_ns`, if the zone
/// has one within the search horizon. Named zones use the blob
/// transition table while it lasts; the footer era and POSIX zones
/// fall back to a coarse scan for the first offset change (PG
/// assumes transitions are never closer than 48 h, and the scan
/// only runs on the slow path).
fn next_boundary_after(zone: &Zone, t_ns: i64) -> Option<i64> {
    match zone {
        Zone::Fixed(_) => None,
        Zone::Named(tz) => {
            if let Some(bz) = blob_zone_for(*tz) {
                let sec = t_ns.div_euclid(1_000_000_000);
                let i = bz.transitions.partition_point(|(e, _)| *e <= sec);
                if i < bz.transitions.len() {
                    // Transition epochs are second-aligned and fit
                    // the i64 nanosecond range by construction.
                    return Some(bz.transitions[i].0.saturating_mul(1_000_000_000));
                }
            }
            scan_next_boundary(zone, t_ns)
        }
        Zone::Posix(_) => scan_next_boundary(zone, t_ns),
    }
}

fn scan_next_boundary(zone: &Zone, t_ns: i64) -> Option<i64> {
    let off0 = zone.offset_at(t_ns);
    let step: i64 = 43_200_000_000_000; // 12 h
    let mut prev = t_ns;
    for _ in 0..1_600 {
        let cur = prev.saturating_add(step);
        if zone.offset_at(cur) != off0 {
            // First instant in (prev, cur] carrying the new offset.
            let (mut lo, mut hi) = (prev, cur);
            while lo + 1 < hi {
                let mid = lo + (hi - lo) / 2;
                if zone.offset_at(mid) == off0 {
                    lo = mid;
                } else {
                    hi = mid;
                }
            }
            return Some(hi);
        }
        prev = cur;
    }
    None
}

/// PostgreSQL `DetermineTimeZoneOffset` for a truncated wall
/// reading: anchor 24 h before the wall time (taken as a UTC
/// epoch), find the next DST boundary after that anchor, and pick
/// the before/after offset by PG's candidate comparison (both
/// candidates before the boundary -> before; both at/after ->
/// after; otherwise the ambiguous/gap rule: spring-forward picks
/// before, fall-back picks after). Returns the imputed instant.
fn pg_determine_instant(zone: &Zone, wall_ns: i64) -> i128 {
    let mytime = i128::from(wall_ns);
    let prev_ns = wall_ns.saturating_sub(DAY_NS);
    let before_off = zone.offset_at(prev_ns);
    let Some(boundary) = next_boundary_after(zone, prev_ns) else {
        return mytime - i128::from(before_off) * 1_000_000_000;
    };
    let after_off = zone.offset_at(boundary);
    let bnd = i128::from(boundary);
    let beforetime = mytime - i128::from(before_off) * 1_000_000_000;
    let aftertime = mytime - i128::from(after_off) * 1_000_000_000;
    if beforetime < bnd && aftertime < bnd {
        beforetime
    } else if beforetime > bnd && aftertime >= bnd {
        aftertime
    } else if beforetime > aftertime {
        beforetime
    } else {
        aftertime
    }
}

/// `date_trunc(unit, instant)` in `zone`: convert to the zone wall
/// clock, truncate there, convert back with PostgreSQL's rules
/// (see [`trunc_is_subday`]).
pub fn date_trunc_in_zone(unit: &str, instant_ns: i64, zone: &Zone) -> Result<i64> {
    if let Some(v) = date_trunc_in_zone_fast(unit, instant_ns, zone)? {
        return Ok(v);
    }
    let wall = zone.utc_to_wall(instant_ns);
    // Edge window: within one zone offset of either range end the
    // wall reading itself falls outside the i64 instant range and
    // `utc_to_wall` saturates it, which would truncate the wrong
    // wall time (or error where the true result is representable,
    // e.g. a negative-zone microsecond truncation at the first
    // representable instant). Truncate the exact i128 wall reading
    // and range-check the converted-back instant instead.
    let wall128 = zone.utc_to_wall128(instant_ns);
    // The truncated wall reading can also leave the i64 range while
    // the wall reading itself is in range: in a negative-offset zone
    // near i64::MIN the wall reading is up to one offset earlier
    // than the instant, so truncating it (e.g. to its local day)
    // lands below MIN even though subtracting the offset yields a
    // representable instant. Route that shape through the same
    // exact i128 resolution below and range-check only the
    // converted-back instant.
    let trunc_pre = crate::sql::value::date_trunc_i128(unit, wall128)?;
    if wall128 != i128::from(wall)
        || trunc_pre <= i128::from(i64::MIN)
        || trunc_pre > i128::from(i64::MAX)
    {
        // Sub-day units convert back with the source instant's
        // offset in PG (`redotz` false), exactly as in-range; only
        // the range check on the converted-back instant applies.
        if trunc_is_subday(unit) {
            let cand128 = trunc_pre - i128::from(zone.offset_at(instant_ns)) * 1_000_000_000;
            if cand128 <= i128::from(i64::MIN) || cand128 > i128::from(i64::MAX) {
                return Err(Error::TypeError(format!(
                    "timestamp out of range: date_trunc({unit:?}, {})",
                    crate::sql::value::format_timestamp_ns(instant_ns)
                )));
            }
            return Ok(cand128 as i64);
        }
        // Resolve the truncated wall reading exactly, in i128:
        // sample the offsets in effect around it (the instant's own
        // offset first, then the usual wall probes, clamped into
        // the representable instant range) and keep every candidate
        // instant that round-trips to the truncated wall reading
        // and is not after the source instant — the latest such
        // candidate wins, exactly as in the in-range path below.
        // Never fall through to the saturated-wall path here: it
        // would truncate the clamped edge reading instead of the
        // true one. When no candidate round-trips the truncated
        // wall reading sits in a spring-forward gap and the
        // pre-transition offset applies (the largest sampled offset
        // gives the earliest candidate, which precedes the
        // transition), as in `sampled_wall_to_utc`. Only a result
        // instant outside the representable range is an error.
        let trunc128 = crate::sql::value::date_trunc_i128(unit, wall128)?;
        let clamp_instant =
            |v: i128| -> i64 { v.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64 };
        let mut offs: Vec<i32> = vec![zone.offset_at(instant_ns)];
        for p in WALL_PROBES {
            let o = zone.offset_at(clamp_instant(trunc128 + i128::from(p)));
            if !offs.contains(&o) {
                offs.push(o);
            }
        }
        let mut best: Option<i128> = None;
        for o in &offs {
            let cand128 = trunc128 - i128::from(*o) * 1_000_000_000;
            if cand128 <= i128::from(i64::MIN)
                || cand128 > i128::from(i64::MAX)
                || cand128 > i128::from(instant_ns)
            {
                continue;
            }
            let cand = cand128 as i64;
            if zone.utc_to_wall128(cand) == trunc128 {
                best = Some(match best {
                    Some(b) => b.max(cand128),
                    None => cand128,
                });
            }
        }
        if let Some(b) = best {
            return Ok(b as i64);
        }
        let max_off = *offs.iter().max().unwrap_or(&0);
        let pre = zone.offset_at(clamp_instant(
            trunc128 - i128::from(max_off) * 1_000_000_000 - 1_000_000_000,
        ));
        let cand128 = trunc128 - i128::from(pre) * 1_000_000_000;
        if cand128 <= i128::from(i64::MIN) || cand128 > i128::from(i64::MAX) {
            return Err(Error::TypeError(format!(
                "timestamp out of range: date_trunc({unit:?}, {})",
                crate::sql::value::format_timestamp_ns(instant_ns)
            )));
        }
        return Ok(cand128 as i64);
    }
    let trunc = date_trunc_ns(unit, wall)?;
    // PostgreSQL conversion back (see `trunc_is_subday`): sub-day
    // units reuse the source instant's offset with no round-trip
    // check; day-and-larger units use `DetermineTimeZoneOffset` on
    // the truncated wall reading, whose result may even be a
    // second-occurrence instant after the source (#659 class). A
    // converted-back instant at/below i64::MIN (the NULL sentinel)
    // or above i64::MAX is the same out-of-range outcome
    // `date_trunc_ns` reports for a plain timestamp (22008), never
    // a clamped edge instant.
    let out128 = if trunc_is_subday(unit) {
        i128::from(trunc) - i128::from(zone.offset_at(instant_ns)) * 1_000_000_000
    } else {
        pg_determine_instant(zone, trunc)
    };
    if out128 <= i128::from(i64::MIN) || out128 > i128::from(i64::MAX) {
        return Err(Error::TypeError(format!(
            "timestamp out of range: date_trunc({unit:?}, {})",
            crate::sql::value::format_timestamp_ns(instant_ns)
        )));
    }
    Ok(out128 as i64)
}

/// Multi-week ISO bucket start of `instant_ns` in `zone`: the
/// zoned counterpart of [`date_trunc_in_zone`] for `weeks > 1`
/// (`weeks == 1` delegates to it, hot path included). The wall
/// reading is floored by the shared
/// [`crate::sql::value::iso_week_bucket_start_i128`] helper and the
/// truncated wall reading is resolved back occurrence-aware, with
/// the same i128 edge handling as `date_trunc_in_zone`.
pub fn week_bucket_in_zone(weeks: i128, instant_ns: i64, zone: &Zone) -> Result<i64> {
    if weeks <= 1 {
        return date_trunc_in_zone("week", instant_ns, zone);
    }
    let wall = zone.utc_to_wall(instant_ns);
    let wall128 = zone.utc_to_wall128(instant_ns);
    let trunc_pre = crate::sql::value::iso_week_bucket_start_i128(wall128, weeks);
    if wall128 == i128::from(wall)
        && trunc_pre > i128::from(i64::MIN)
        && trunc_pre <= i128::from(i64::MAX)
    {
        let trunc = trunc_pre as i64;
        let mut best: Option<i64> = None;
        for cand in zone.wall_candidates(trunc) {
            if cand <= instant_ns {
                best = Some(match best {
                    Some(b) => b.max(cand),
                    None => cand,
                });
            }
        }
        let out = match best {
            Some(b) => b,
            None => zone.wall_to_utc(trunc),
        };
        if out == i64::MIN {
            return Err(Error::TypeError(format!(
                "timestamp out of range: week bucket ({weeks} weeks, {})",
                crate::sql::value::format_timestamp_ns(instant_ns)
            )));
        }
        return Ok(out);
    }
    // Edge window (see date_trunc_in_zone): resolve the exact i128
    // truncated wall reading by sampling offsets around it.
    let trunc128 = trunc_pre;
    let clamp_instant =
        |v: i128| -> i64 { v.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64 };
    let mut offs: Vec<i32> = vec![zone.offset_at(instant_ns)];
    for p in WALL_PROBES {
        let o = zone.offset_at(clamp_instant(trunc128 + i128::from(p)));
        if !offs.contains(&o) {
            offs.push(o);
        }
    }
    let mut best: Option<i128> = None;
    for o in &offs {
        let cand128 = trunc128 - i128::from(*o) * 1_000_000_000;
        if cand128 <= i128::from(i64::MIN)
            || cand128 > i128::from(i64::MAX)
            || cand128 > i128::from(instant_ns)
        {
            continue;
        }
        let cand = cand128 as i64;
        if zone.utc_to_wall128(cand) == trunc128 {
            best = Some(match best {
                Some(b) => b.max(cand128),
                None => cand128,
            });
        }
    }
    if let Some(b) = best {
        return Ok(b as i64);
    }
    let max_off = *offs.iter().max().unwrap_or(&0);
    let pre = zone.offset_at(clamp_instant(
        trunc128 - i128::from(max_off) * 1_000_000_000 - 1_000_000_000,
    ));
    let cand128 = trunc128 - i128::from(pre) * 1_000_000_000;
    if cand128 <= i128::from(i64::MIN) || cand128 > i128::from(i64::MAX) {
        return Err(Error::TypeError(format!(
            "timestamp out of range: week bucket ({weeks} weeks, {})",
            crate::sql::value::format_timestamp_ns(instant_ns)
        )));
    }
    Ok(cand128 as i64)
}

/// Cheap `date_trunc` kernel: `Some(result)` when the obvious
/// candidate (the truncated wall read with the instant's own offset)
/// round-trips and is not after the instant — the overwhelmingly
/// common case, including both occurrences of a repeated fall-back
/// hour. `None` means the caller must take the full
/// candidate-enumerating path in [`date_trunc_in_zone`]. This is the
/// per-row fast path that keeps zoned `date_trunc` GROUP BY at
/// plain-timestamp speed (a couple of offset lookups instead of the
/// sampled probes of a full wall resolution).
pub fn date_trunc_in_zone_fast(unit: &str, instant_ns: i64, zone: &Zone) -> Result<Option<i64>> {
    // UTC is Named (for abbreviation/canonical-name fidelity) but its
    // offset is identically zero, so it takes the Fixed euclid path.
    // (perf recheck: the Named arm's per-row blob lookups made
    // zoned GROUP BY truncation ~30x slower than the previous baseline.)
    let utc_fast = matches!(zone, Zone::Named(chrono_tz::Tz::UTC));
    if utc_fast {
        return date_trunc_in_zone_fast(unit, instant_ns, &Zone::Fixed(0));
    }
    match zone {
        Zone::Fixed(off) => {
            let off_ns = i64::from(*off) * 1_000_000_000;
            let shifted = instant_ns.saturating_add(off_ns);
            if i128::from(instant_ns) + i128::from(off_ns) != i128::from(shifted) {
                // Wall reading saturated at a range edge: the full
                // path truncates the exact i128 wall reading.
                return Ok(None);
            }
            // Sub-day units (and days, which are epoch-aligned) are
            // pure euclid divisions in the shifted frame — no civil
            // conversion needed. This is the hot GROUP BY path.
            let span: Option<i64> = match unit.trim().to_ascii_lowercase().as_str() {
                "day" | "days" => Some(86_400_000_000_000),
                "hour" | "hours" => Some(3_600_000_000_000),
                "minute" | "minutes" => Some(60_000_000_000),
                "second" | "seconds" => Some(1_000_000_000),
                "millisecond" | "milliseconds" => Some(1_000_000),
                "microsecond" | "microseconds" => Some(1_000),
                _ => None,
            };
            // Span arithmetic in i128: truncating a shifted wall
            // reading near i64::MIN (e.g. the first representable
            // instant at day/second width) mathematically lands
            // below MIN, and i64 multiplication would wrap that to
            // a positive near-MAX value instead of erroring.
            let out128 = match span {
                Some(span) => {
                    let s = i128::from(shifted);
                    let sp = i128::from(span);
                    s.div_euclid(sp) * sp - i128::from(off_ns)
                }
                // Calendar units truncate the shifted wall reading in
                // i128: the truncated wall can sit below i64::MIN
                // near the low edge while the converted-back instant
                // (the range check below) is representable.
                None => {
                    crate::sql::value::date_trunc_i128(unit, i128::from(shifted))?
                        - i128::from(off_ns)
                }
            };
            if out128 <= i128::from(i64::MIN) || out128 > i128::from(i64::MAX) {
                return Err(Error::TypeError(format!(
                    "timestamp out of range: date_trunc({unit:?}, {})",
                    crate::sql::value::format_timestamp_ns(instant_ns)
                )));
            }
            Ok(Some(out128 as i64))
        }
        Zone::Named(_) | Zone::Posix(_) => {
            let wall = zone.utc_to_wall(instant_ns);
            if i128::from(instant_ns) + i128::from(zone.offset_at(instant_ns)) * 1_000_000_000
                != i128::from(wall)
            {
                return Ok(None);
            }
            // Truncate in i128: near i64::MIN in a negative-offset
            // zone the truncated wall reading falls below MIN while
            // the instant converted back with this zone's offset is
            // representable. Defer every such shape (and any
            // saturated candidate) to the full path, which resolves
            // the exact wall reading and range-checks only the
            // converted-back instant.
            let trunc128 = crate::sql::value::date_trunc_i128(unit, i128::from(wall))?;
            if trunc128 <= i128::from(i64::MIN) || trunc128 > i128::from(i64::MAX) {
                return Ok(None);
            }
            let trunc = trunc128 as i64;
            let off = zone.offset_at(instant_ns);
            let off_ns = i64::from(off) * 1_000_000_000;
            let cand = trunc.saturating_sub(off_ns);
            if cand == i64::MIN {
                return Ok(None);
            }
            if cand <= instant_ns && zone.utc_to_wall(cand) == trunc {
                // Day-and-larger units re-determine the offset in
                // PG: the source-offset candidate is also PG's
                // answer only when no transition lies within the
                // determination window around it (a fall-back
                // midnight day-start resolves to the second
                // occurrence even for a first-occurrence source).
                // Defer every transition-proximate shape to the
                // full `pg_determine_instant` path.
                if !trunc_is_subday(unit)
                    && (zone.offset_at(cand.saturating_sub(2 * DAY_NS)) != off
                        || zone.offset_at(cand.saturating_add(2 * DAY_NS)) != off)
                {
                    return Ok(None);
                }
                Ok(Some(cand))
            } else {
                Ok(None)
            }
        }
    }
}

/// Extract a field from an instant as a `TIMESTAMPTZ` in `zone`
/// (PostgreSQL session-zone semantics), except `epoch` (the true
/// UTC epoch seconds, zone-independent) and `timezone` (the zone
/// offset in seconds). `apply_wall` operates on wall nanoseconds.
pub fn extract_from_instant(field: &str, instant_ns: i64, zone: &Zone) -> Result<i64> {
    let f = field.trim().to_ascii_lowercase();
    match f.as_str() {
        "timezone" => Ok(i64::from(zone.offset_at(instant_ns))),
        // PostgreSQL truncates toward zero for both parts (C `%`/`/`).
        "timezone_hour" | "timezone_hours" => Ok(i64::from(zone.offset_at(instant_ns) / 3600)),
        "timezone_minute" | "timezone_minutes" => {
            Ok(i64::from((zone.offset_at(instant_ns) % 3600) / 60))
        }
        "epoch" => Ok(instant_ns / 1_000_000_000),
        _ => {
            let wall = zone.utc_to_wall(instant_ns);
            Ok(ExtractPart::parse(&f)
                .map_err(Error::Unsupported)?
                .apply(wall))
        }
    }
}

/// Days in a Gregorian month (proleptic).
pub(super) fn days_in_month(year: i64, month: i64) -> i64 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 {
                29
            } else {
                28
            }
        }
        _ => 30,
    }
}

/// Add `months` (with PostgreSQL month-end clamping: Jan 31 + 1
/// month = Feb 28) and then `days` to a wall-time nanosecond count.
/// The time-of-day nanoseconds are preserved by the month step;
/// day/month arithmetic is exact integer calendar math.
pub fn add_months_days_wall(wall_ns: i64, months: i64, days: i64) -> Result<i64> {
    let (year, month, day, hour, minute, second, sub) = crate::sql::value::split_ns_pub(wall_ns);
    let total_months = year
        .checked_mul(12)
        .and_then(|y| y.checked_add(i64::from(month) - 1))
        .and_then(|m| m.checked_add(months))
        .ok_or_else(|| Error::Overflow("timestamp out of range".into()))?;
    let new_year = total_months.div_euclid(12);
    let new_month = total_months.rem_euclid(12) + 1;
    let clamped_day = i64::from(day).min(days_in_month(new_year, new_month));
    let days_from = crate::sql::value::days_from_civil(new_year, new_month, clamped_day);
    let out_days = days_from
        .checked_add(days)
        .ok_or_else(|| Error::Overflow("timestamp out of range".into()))?;
    let secs = hour * 3600 + minute * 60 + second;
    let ns = i128::from(out_days) * i128::from(NS_PER_DAY)
        + i128::from(secs) * 1_000_000_000i128
        + i128::from(sub);
    i64::try_from(ns)
        .ok()
        .filter(|v| *v != i64::MIN)
        .ok_or_else(|| Error::Overflow("timestamp out of range".into()))
}
