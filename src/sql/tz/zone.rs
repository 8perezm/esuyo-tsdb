use super::*;

/// A resolved time zone: an IANA name or a fixed UTC offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Zone {
    /// Named IANA zone from the compiled-in database.
    Named(chrono_tz::Tz),
    /// Fixed offset from UTC, in seconds.
    Fixed(i32),
    /// POSIX TZ string (`UTC+3`, `+05:30`, `EST5EDT,…`) held inline
    /// behind an `Arc` owned by this zone/session. The written POSIX
    /// offset is inverted vs UTC, as in PostgreSQL. No global
    /// interning: distinct zone strings never accumulate in process
    /// memory.
    Posix(std::sync::Arc<PosixSpec>),
}

/// One resolved POSIX zone.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PosixSpec {
    /// Canonical display name (`SHOW TIME ZONE`): for abbreviation
    /// forms the input spelling with abbreviations uppercased; for
    /// bare hour-only forms the constructed `<±HH>∓HH`; for bare
    /// `±HH:MM` forms the input as-is.
    pub(super) display: String,
    /// Standard-time abbreviation (may be empty for bare `±HH:MM`).
    pub(super) std_abbrev: String,
    /// Standard-time UTC offset in seconds (already inverted).
    pub(super) std_off: i32,
    /// Full POSIX spec for DST evaluation (`footer_offset` input),
    /// present only when a DST rule applies.
    pub(super) dst_spec: Option<String>,
}

pub(super) fn make_posix(spec: PosixSpec) -> Zone {
    Zone::Posix(std::sync::Arc::new(spec))
}

pub(super) fn posix_display(spec: &PosixSpec) -> String {
    spec.display.clone()
}

fn posix_offset_at(spec: &PosixSpec, ns: i64) -> i32 {
    match &spec.dst_spec {
        Some(dst) => footer_offset(dst, ns.div_euclid(1_000_000_000)).unwrap_or(spec.std_off),
        None => spec.std_off,
    }
}

fn posix_abbrev_at(spec: &PosixSpec, ns: i64) -> String {
    match &spec.dst_spec {
        Some(dst) => {
            let off = footer_offset(dst, ns.div_euclid(1_000_000_000)).unwrap_or(spec.std_off);
            footer_abbrev(dst, off).unwrap_or_else(|| spec.std_abbrev.clone())
        }
        None => spec.std_abbrev.clone(),
    }
}

impl Zone {
    /// UTC.
    pub fn utc() -> Zone {
        Zone::Named(chrono_tz::Tz::UTC)
    }

    /// Offset from UTC in seconds in effect at instant `ns`.
    pub fn offset_at(&self, ns: i64) -> i32 {
        match self {
            Zone::Fixed(off) => *off,
            Zone::Named(tz) => tz_offset_at(*tz, ns),
            Zone::Posix(spec) => posix_offset_at(spec, ns),
        }
    }

    /// Timezone abbreviation (e.g. `EST`, `-05`) in effect at `ns`.
    /// Used by `to_char` TZ patterns.
    pub fn abbrev_at(&self, ns: i64) -> String {
        match self {
            Zone::Fixed(off) => format_offset_abbrev(*off),
            Zone::Posix(spec) => posix_abbrev_at(spec, ns),
            Zone::Named(tz) => {
                let tz = *tz;
                let sec = ns.div_euclid(1_000_000_000);
                if let Some(zone) = blob_zone_for(tz) {
                    let i = zone.transitions.partition_point(|(e, _)| *e <= sec);
                    if sec < zone.transitions.last().map(|t| t.0).unwrap_or(i64::MIN) {
                        let ti = if i == 0 {
                            zone.init
                        } else {
                            zone.transitions[i - 1].1
                        };
                        if let Some(t) = zone.types.get(ti) {
                            return t.2.clone();
                        }
                    } else if let Some(off) = footer_offset(&zone.footer, sec) {
                        if let Some(ab) = footer_abbrev(&zone.footer, off) {
                            return ab;
                        }
                    }
                }
                let dt =
                    DateTime::<Utc>::from_timestamp_nanos(mapped_instant_ns(ns)).with_timezone(&tz);
                dt.format("%Z").to_string()
            }
        }
    }

    /// Exact wall-clock reading (naive ns) of instant `ns` in this
    /// zone as an `i128`, with no saturation: within one zone offset
    /// of either representable end the true wall reading falls
    /// outside the `i64` instant range (e.g. the last representable
    /// instant reads as the next day in a positive-offset zone).
    /// Display paths format this exact reading; arithmetic paths
    /// that must produce an instant range-check the result instead.
    pub fn utc_to_wall128(&self, ns: i64) -> i128 {
        i128::from(ns) + i128::from(self.offset_at(ns)) * 1_000_000_000
    }

    /// Wall-clock reading (naive ns) of instant `ns` in this zone.
    pub fn utc_to_wall(&self, ns: i64) -> i64 {
        match self {
            Zone::Fixed(off) => ns.saturating_add(i64::from(*off) * 1_000_000_000),
            Zone::Named(tz) => ns.saturating_add(i64::from(tz_offset_at(*tz, ns)) * 1_000_000_000),
            Zone::Posix(spec) => {
                ns.saturating_add(i64::from(posix_offset_at(spec, ns)) * 1_000_000_000)
            }
        }
    }

    /// Vectorised instant-to-wall conversion over a timestamp slice
    /// (`null` marks SQL NULL). Equivalent to calling
    /// [`Zone::utc_to_wall`] per element, but resolves the embedded
    /// IANA blob zone and its transitions once per call; monotonic
    /// inputs advance a transition cursor instead of binary-searching
    /// every row (perf). Null slots are preserved.
    pub fn utc_to_wall_slice(&self, src: &[i64], null: i64) -> Vec<Option<i64>> {
        let mut out: Vec<Option<i64>> = Vec::with_capacity(src.len());
        match self {
            Zone::Fixed(off) => {
                let delta = i64::from(*off) * 1_000_000_000;
                for &ns in src {
                    if ns == null {
                        out.push(None);
                    } else {
                        out.push(Some(ns.saturating_add(delta)));
                    }
                }
            }
            Zone::Named(tz) => {
                if let Some(zone) = blob_zone_for(*tz) {
                    let trans = &zone.transitions;
                    let n = trans.len();
                    let mut cursor = 0usize;
                    let mut have_cursor = false;
                    let mut prev_sec = 0i64;
                    let mut cur_i = usize::MAX;
                    let mut cur_off: Option<i32> = None;
                    for &ns in src {
                        if ns == null {
                            out.push(None);
                            have_cursor = false;
                            continue;
                        }
                        let sec = ns.div_euclid(1_000_000_000);
                        let i = if have_cursor && sec >= prev_sec {
                            let mut j = cursor;
                            while j < n && trans[j].0 <= sec {
                                j += 1;
                            }
                            j
                        } else {
                            let mut lo = 0usize;
                            let mut hi = n;
                            while lo < hi {
                                let mid = lo + (hi - lo) / 2;
                                if trans[mid].0 <= sec {
                                    lo = mid + 1;
                                } else {
                                    hi = mid;
                                }
                            }
                            lo
                        };
                        cursor = i;
                        have_cursor = true;
                        prev_sec = sec;
                        // The offset only depends on the bounded interval
                        // index `i` until the footer era (i == n), where
                        // the recurring POSIX rule must be evaluated at
                        // each instant.
                        let off = if i < n {
                            if i != cur_i {
                                cur_i = i;
                                cur_off = if i == 0 {
                                    zone.types.get(zone.init).map(|t| t.0)
                                } else {
                                    zone.types.get(trans[i - 1].1).map(|t| t.0)
                                };
                            }
                            cur_off
                        } else if let Some(off) = footer_offset(&zone.footer, sec) {
                            Some(off)
                        } else {
                            zone.types.get(trans[i - 1].1).map(|t| t.0)
                        };
                        match off {
                            Some(off) => {
                                out.push(Some(ns.saturating_add(i64::from(off) * 1_000_000_000)))
                            }
                            None => out.push(Some(
                                ns.saturating_add(i64::from(tz_offset_at(*tz, ns)) * 1_000_000_000),
                            )),
                        }
                    }
                } else {
                    for &ns in src {
                        if ns == null {
                            out.push(None);
                        } else {
                            out.push(Some(self.utc_to_wall(ns)));
                        }
                    }
                }
            }
            Zone::Posix(spec) => {
                for &ns in src {
                    if ns == null {
                        out.push(None);
                    } else {
                        let off = posix_offset_at(spec, ns);
                        out.push(Some(ns.saturating_add(i64::from(off) * 1_000_000_000)));
                    }
                }
            }
        }
        out
    }

    /// Instant (`ns`) of wall time `wall_ns` in this zone, with
    /// PostgreSQL's resolution (see module docs): a fall-back
    /// overlap resolves to the second (post-transition) instant; a
    /// spring-forward gap uses the pre-transition offset.
    pub fn wall_to_utc(&self, wall_ns: i64) -> i64 {
        match self {
            Zone::Fixed(off) => wall_ns.saturating_sub(i64::from(*off) * 1_000_000_000),
            Zone::Named(tz) => named_wall_to_utc(*tz, wall_ns),
            Zone::Posix(spec) => match &spec.dst_spec {
                None => wall_ns.saturating_sub(i64::from(spec.std_off) * 1_000_000_000),
                Some(_) => sampled_wall_to_utc(self, wall_ns),
            },
        }
    }

    /// Every instant whose wall reading is exactly `wall_ns`, sorted
    /// ascending: one for ordinary wall times, two inside a fall-back
    /// overlap, none inside a spring-forward gap. Used for zoned
    /// `SAMPLE BY` bucket boundaries, where the repeated fall-back
    /// hour must stay two distinct buckets labelled by their start
    /// instants.
    pub fn wall_candidates(&self, wall_ns: i64) -> Vec<i64> {
        match self {
            Zone::Fixed(off) => {
                vec![wall_ns.saturating_sub(i64::from(*off) * 1_000_000_000)]
            }
            Zone::Named(tz) => named_wall_candidates(*tz, wall_ns),
            Zone::Posix(spec) => match &spec.dst_spec {
                None => vec![wall_ns.saturating_sub(i64::from(spec.std_off) * 1_000_000_000)],
                Some(_) => sampled_wall_candidates(self, wall_ns),
            },
        }
    }

    /// First instant whose wall reading is at or after `wall_ns`,
    /// for a `wall_ns` inside a spring-forward gap: that is the
    /// transition instant, where the wall clock jumps past the gap.
    /// (For ordinary wall times this is just the round-tripping
    /// instant; callers use it only for gap walls.) The wall reading
    /// is monotonic over the ±2 day window around a spring
    /// transition, so a binary search finds it.
    pub fn gap_boundary_instant(&self, wall_ns: i64) -> i64 {
        let approx = self.wall_to_utc(wall_ns);
        let mut lo = approx.saturating_sub(2 * DAY_NS);
        let mut hi = approx.saturating_add(2 * DAY_NS);
        // Invariant: wall(lo) < wall_ns <= wall(hi) (checked by
        // construction for the offsets tzdata can produce; the
        // search degrades to the fold-0 instant if not).
        if self.utc_to_wall(lo) >= wall_ns || self.utc_to_wall(hi) < wall_ns {
            return approx;
        }
        while lo + 1 < hi {
            let mid = lo + (hi - lo) / 2;
            if self.utc_to_wall(mid) >= wall_ns {
                hi = mid;
            } else {
                lo = mid;
            }
        }
        hi
    }
}
