use super::*;

/// Gather the values at `positions` from one column slice into an owned
/// column, preserving the schema's null sentinels/types. `None` yields
/// an empty column of the schema type (the row count keeps alignment).
pub(super) fn gather_column(
    slice: Option<ColumnSlice<'_>>,
    positions: &[usize],
    ct: ColumnType,
) -> ColumnData {
    let Some(slice) = slice else {
        return empty_column_data(ct);
    };
    match slice {
        ColumnSlice::Bool(v) => ColumnData::Bool(
            positions
                .iter()
                .map(|&p| v.get(p).copied().unwrap_or(0))
                .collect(),
        ),
        ColumnSlice::Short(v) => ColumnData::Short(
            positions
                .iter()
                .map(|&p| v.get(p).copied().unwrap_or(SHORT_NULL))
                .collect(),
        ),
        ColumnSlice::Int(v) => ColumnData::Int(
            positions
                .iter()
                .map(|&p| v.get(p).copied().unwrap_or(INT_NULL))
                .collect(),
        ),
        ColumnSlice::Long(v) => ColumnData::Long(
            positions
                .iter()
                .map(|&p| v.get(p).copied().unwrap_or(LONG_NULL))
                .collect(),
        ),
        ColumnSlice::Real(v) => ColumnData::Real(
            positions
                .iter()
                .map(|&p| v.get(p).copied().unwrap_or(REAL_NULL))
                .collect(),
        ),
        ColumnSlice::Float(v) => ColumnData::Float(
            positions
                .iter()
                .map(|&p| v.get(p).copied().unwrap_or(FLOAT_NULL))
                .collect(),
        ),
        ColumnSlice::Symbol(v) => ColumnData::Symbol(
            positions
                .iter()
                .map(|&p| v.get(p).copied().unwrap_or(SYMBOL_NULL))
                .collect(),
        ),
        ColumnSlice::Timestamp(v) => ColumnData::Timestamp(
            positions
                .iter()
                .map(|&p| v.get(p).copied().unwrap_or(TIMESTAMP_NULL))
                .collect(),
        ),
        ColumnSlice::Numeric8 { coeff, .. } => ColumnData::Numeric8(
            positions
                .iter()
                .map(|&p| coeff.get(p).copied().unwrap_or(NUMERIC8_NULL))
                .collect(),
        ),
        ColumnSlice::Numeric16 { coeff, .. } => ColumnData::Numeric16(
            positions
                .iter()
                .map(|&p| coeff.get(p).copied().unwrap_or(NUMERIC16_NULL))
                .collect(),
        ),
        ColumnSlice::NumericVar { offsets, blob } => ColumnData::NumericVar(
            positions
                .iter()
                .map(|&p| var_decimal_at(offsets, blob, p))
                .collect(),
        ),
        ColumnSlice::TextVar { offsets, blob, .. } => ColumnData::SymbolStr(
            positions
                .iter()
                .map(|&p| text_var_at(offsets, blob, p))
                .collect(),
        ),
        ColumnSlice::Uuid(v) => ColumnData::Uuid(
            positions
                .iter()
                .map(|&p| v.get(p).copied().unwrap_or(UUID_NULL))
                .collect(),
        ),
    }
}

/// Gather `cols` by `perm` into fresh columns.
pub(super) fn gather_result_columns(
    cols: &[ResultColumn],
    perm: &[u32],
    _types: &[SqlType],
) -> Result<Vec<ResultColumn>> {
    // Built source-kind-first (instead of into `empty_for_type`
    // placeholders) so dictionary-encoded symbol columns stay
    // id-carrying through an ORDER BY gather instead of being
    // materialised to text here.
    let mut out: Vec<ResultColumn> = Vec::with_capacity(cols.len());
    for src in cols {
        out.push(match src {
            ResultColumn::Bool(b) => ResultColumn::Bool(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Long(b) => ResultColumn::Long(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Short(b) => ResultColumn::Short(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Int(b) => ResultColumn::Int(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Real(b) => ResultColumn::Real(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Float(b) => ResultColumn::Float(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Timestamp(b) => ResultColumn::Timestamp(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Date(b) => ResultColumn::Date(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Time(b) => ResultColumn::Time(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::TimestampTz(b) => ResultColumn::TimestampTz(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Interval(b) => ResultColumn::Interval(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Text(b) => ResultColumn::Text(
                perm.iter()
                    .map(|&p| b.get(p as usize).cloned().flatten())
                    .collect(),
            ),
            ResultColumn::Numeric(b) => ResultColumn::Numeric(
                perm.iter()
                    .map(|&p| b.get(p as usize).cloned().flatten())
                    .collect(),
            ),
            ResultColumn::Uuid(b) => ResultColumn::Uuid(
                perm.iter()
                    .map(|&p| b.get(p as usize).copied().flatten())
                    .collect(),
            ),
            ResultColumn::Symbol { ids, symbols, len } => ResultColumn::Symbol {
                ids: perm
                    .iter()
                    .map(|&p| ids.get(p as usize).copied().flatten())
                    .collect(),
                symbols: Arc::clone(symbols),
                len: *len,
            },
        });
    }
    Ok(out)
}

/// Chunk-local owned gathered column (typed; borrowed back as a
/// `ChunkCol` slice for the runners).
pub(super) enum GatheredCol {
    Bool(Vec<u8>),
    BoolOpt(Vec<Option<bool>>),
    Long(Vec<i64>),
    Float(Vec<f64>),
    Symbol(Vec<u32>),
    Timestamp(Vec<i64>),
    Text(Vec<Option<String>>),
    Numeric(Vec<Option<Decimal>>),
    Uuid(Vec<Option<crate::uuid::Uuid>>),
    Interval(Vec<Option<crate::sql::tz::PgInterval>>),
}

impl GatheredCol {
    pub(super) fn null_for(ty: SqlType, n: usize) -> GatheredCol {
        match ty {
            SqlType::Bool => GatheredCol::BoolOpt(vec![None; n]),
            SqlType::Real | SqlType::Float => GatheredCol::Float(vec![f64::NAN; n]),
            SqlType::Symbol => GatheredCol::Symbol(vec![SYMBOL_NULL; n]),
            SqlType::Timestamp | SqlType::Date | SqlType::Time | SqlType::TimestampTz => {
                GatheredCol::Timestamp(vec![i64::MIN; n])
            }
            SqlType::Interval => GatheredCol::Interval(vec![None; n]),
            SqlType::Text
            | SqlType::TypedText(_, _)
            | SqlType::Json
            | SqlType::Jsonb
            | SqlType::Array(_) => GatheredCol::Text(vec![None; n]),
            SqlType::Numeric(_) => GatheredCol::Numeric(vec![None; n]),
            SqlType::Uuid => GatheredCol::Uuid(vec![None; n]),
            // Join-gathered columns stay widened (see RelCol).
            SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null => {
                GatheredCol::Long(vec![LONG_NULL; n])
            }
        }
    }

    pub(super) fn chunk_col(&self) -> ChunkCol<'_> {
        match self {
            GatheredCol::Bool(v) => ChunkCol::Storage(ColumnSlice::Bool(v)),
            GatheredCol::BoolOpt(v) => ChunkCol::BoolOpt(v),
            GatheredCol::Long(v) => ChunkCol::Storage(ColumnSlice::Long(v)),
            GatheredCol::Float(v) => ChunkCol::Storage(ColumnSlice::Float(v)),
            GatheredCol::Symbol(v) => ChunkCol::Storage(ColumnSlice::Symbol(v)),
            GatheredCol::Timestamp(v) => ChunkCol::Storage(ColumnSlice::Timestamp(v)),
            GatheredCol::Text(v) => ChunkCol::Text(v),
            GatheredCol::Numeric(v) => ChunkCol::Numeric(v),
            GatheredCol::Uuid(v) => ChunkCol::Uuid(v),
            GatheredCol::Interval(v) => ChunkCol::Interval(v),
        }
    }
}

pub(super) fn gather_probe_slice(slice: &ColumnSlice<'_>, positions: &[u32]) -> GatheredCol {
    match slice {
        ColumnSlice::Bool(v) => GatheredCol::Bool(
            positions
                .iter()
                .map(|&i| {
                    v.get(i as usize)
                        .copied()
                        .unwrap_or(crate::types::BOOL_NULL)
                })
                .collect(),
        ),
        ColumnSlice::Long(v) => GatheredCol::Long(
            positions
                .iter()
                .map(|&i| v.get(i as usize).copied().unwrap_or(LONG_NULL))
                .collect(),
        ),
        // Narrow storage widened to executor scratch types until
        // the SQL-layer types land (task N2); sentinel-mapped.
        ColumnSlice::Short(v) => GatheredCol::Long(
            positions
                .iter()
                .map(|&i| {
                    v.get(i as usize)
                        .map(|&x| widen_short(x))
                        .unwrap_or(LONG_NULL)
                })
                .collect(),
        ),
        ColumnSlice::Int(v) => GatheredCol::Long(
            positions
                .iter()
                .map(|&i| {
                    v.get(i as usize)
                        .map(|&x| widen_int(x))
                        .unwrap_or(LONG_NULL)
                })
                .collect(),
        ),
        ColumnSlice::Real(v) => GatheredCol::Float(
            positions
                .iter()
                .map(|&i| {
                    v.get(i as usize)
                        .map(|&x| storage_float_to_rel(x as f64))
                        .unwrap_or(f64::NAN)
                })
                .collect(),
        ),
        ColumnSlice::Float(v) => {
            // Whole-slice gathers (sort perms) take a no-NaN fast path
            // that skips the per-element canonicalisation branch; the
            // one validation scan is vectorisable. Small gathers keep
            // the per-element form.
            if positions.len() * 2 >= v.len() && !v.iter().any(|x| x.is_nan()) {
                GatheredCol::Float(
                    positions
                        .iter()
                        .map(|&i| v.get(i as usize).copied().unwrap_or(f64::NAN))
                        .collect(),
                )
            } else {
                GatheredCol::Float(
                    positions
                        .iter()
                        .map(|&i| {
                            v.get(i as usize)
                                .map(|&x| storage_float_to_rel(x))
                                .unwrap_or(f64::NAN)
                        })
                        .collect(),
                )
            }
        }
        ColumnSlice::Symbol(v) => GatheredCol::Symbol(
            positions
                .iter()
                .map(|&i| v.get(i as usize).copied().unwrap_or(SYMBOL_NULL))
                .collect(),
        ),
        ColumnSlice::Timestamp(v) => GatheredCol::Timestamp(
            positions
                .iter()
                .map(|&i| v.get(i as usize).copied().unwrap_or(i64::MIN))
                .collect(),
        ),
        ColumnSlice::Numeric8 { coeff, scale } => GatheredCol::Numeric(
            positions
                .iter()
                .map(|&i| {
                    coeff.get(i as usize).and_then(|&x| {
                        (x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale))
                    })
                })
                .collect(),
        ),
        ColumnSlice::Numeric16 { coeff, scale } => GatheredCol::Numeric(
            positions
                .iter()
                .map(|&i| {
                    coeff.get(i as usize).and_then(|&x| {
                        (x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale))
                    })
                })
                .collect(),
        ),
        ColumnSlice::NumericVar { offsets, blob } => GatheredCol::Numeric(
            positions
                .iter()
                .map(|&i| var_decimal_at(offsets, blob, i as usize))
                .collect(),
        ),
        ColumnSlice::TextVar { offsets, blob, .. } => GatheredCol::Text(
            positions
                .iter()
                .map(|&i| text_var_at(offsets, blob, i as usize))
                .collect(),
        ),
        ColumnSlice::Uuid(v) => GatheredCol::Uuid(
            positions
                .iter()
                .map(|&i| {
                    v.get(i as usize)
                        .copied()
                        .and_then(|u| (!u.is_null()).then_some(u))
                })
                .collect(),
        ),
    }
}

fn gather_build_col(col: &RelCol, rows: &[u32]) -> GatheredCol {
    let at = |idx: u32| -> Option<usize> {
        if idx == NO_BUILD_ROW {
            None
        } else {
            Some(idx as usize)
        }
    };
    match col {
        RelCol::Bool(v) => GatheredCol::BoolOpt(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).copied().flatten()))
                .collect(),
        ),
        RelCol::Long(v) => GatheredCol::Long(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).copied()).unwrap_or(LONG_NULL))
                .collect(),
        ),
        RelCol::Float(v) => GatheredCol::Float(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).copied()).unwrap_or(f64::NAN))
                .collect(),
        ),
        RelCol::Symbol(v) => GatheredCol::Symbol(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).copied()).unwrap_or(SYMBOL_NULL))
                .collect(),
        ),
        RelCol::Timestamp(v) => GatheredCol::Timestamp(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).copied()).unwrap_or(i64::MIN))
                .collect(),
        ),
        RelCol::Text(v) => GatheredCol::Text(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).and_then(|o| o.as_ref().cloned())))
                .collect(),
        ),
        RelCol::Numeric(v) => GatheredCol::Numeric(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).cloned().flatten()))
                .collect(),
        ),
        RelCol::Uuid(v) => GatheredCol::Uuid(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).copied().flatten()))
                .collect(),
        ),
        RelCol::Interval(v) => GatheredCol::Interval(
            rows.iter()
                .map(|&i| at(i).and_then(|r| v.get(r).copied().flatten()))
                .collect(),
        ),
    }
}

/// Gather a probe storage slice as a contiguous prefix copy (the
/// identity-pairs fast path: probe rows map 1:1 in order).
fn gather_probe_prefix(slice: &ColumnSlice<'_>, n: usize) -> GatheredCol {
    match slice {
        ColumnSlice::Bool(v) => GatheredCol::Bool(v[..n.min(v.len())].to_vec()),
        ColumnSlice::Long(v) => GatheredCol::Long(v[..n.min(v.len())].to_vec()),
        ColumnSlice::Short(v) => GatheredCol::Long(
            v[..n.min(v.len())]
                .iter()
                .map(|&x| widen_short(x))
                .collect(),
        ),
        ColumnSlice::Int(v) => {
            GatheredCol::Long(v[..n.min(v.len())].iter().map(|&x| widen_int(x)).collect())
        }
        ColumnSlice::Real(v) => GatheredCol::Float(
            v[..n.min(v.len())]
                .iter()
                .map(|&x| storage_float_to_rel(x as f64))
                .collect(),
        ),
        ColumnSlice::Float(v) => {
            let p = &v[..n.min(v.len())];
            // No-NaN fast path: bulk copy is a memcpy (same pattern as
            // the chunk materialisation above).
            if p.iter().any(|x| x.is_nan()) {
                GatheredCol::Float(p.iter().map(|&x| storage_float_to_rel(x)).collect())
            } else {
                GatheredCol::Float(p.to_vec())
            }
        }
        ColumnSlice::Symbol(v) => GatheredCol::Symbol(v[..n.min(v.len())].to_vec()),
        ColumnSlice::Timestamp(v) => GatheredCol::Timestamp(v[..n.min(v.len())].to_vec()),
        ColumnSlice::Numeric8 { coeff, scale } => GatheredCol::Numeric(
            coeff[..n.min(coeff.len())]
                .iter()
                .map(|&x| (x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale)))
                .collect(),
        ),
        ColumnSlice::Numeric16 { coeff, scale } => GatheredCol::Numeric(
            coeff[..n.min(coeff.len())]
                .iter()
                .map(|&x| (x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale)))
                .collect(),
        ),
        ColumnSlice::NumericVar { offsets, blob } => GatheredCol::Numeric(
            (0..n.min(offsets.len().saturating_sub(1)))
                .map(|i| var_decimal_at(offsets, blob, i))
                .collect(),
        ),
        ColumnSlice::TextVar { offsets, blob, .. } => GatheredCol::Text(
            (0..n.min(offsets.len().saturating_sub(1)))
                .map(|i| text_var_at(offsets, blob, i))
                .collect(),
        ),
        ColumnSlice::Uuid(v) => GatheredCol::Uuid(
            v[..n.min(v.len())]
                .iter()
                .map(|&u| (!u.is_null()).then_some(u))
                .collect(),
        ),
    }
}

/// Gather, for every wanted position in `srcs`, the chunk-local typed
/// vector over `pairs` (`(kept-probe index, build row)`).
/// `probe_identity` means probe positions are exactly `0..pairs.len()`
/// (no pushed probe predicates and every kept probe row produced
/// exactly one pair in order), so probe columns gather by prefix copy.
pub(super) fn gather_for_sources(
    srcs: &[SideSrc],
    tys: &[SqlType],
    wanted: &[usize],
    probe_chunk: &ChunkView<'_>,
    kept: &[u32],
    pairs: &[(u32, u32)],
    probe_identity: bool,
    build_rel: &Relation,
) -> Vec<GatheredCol> {
    let mut out: Vec<GatheredCol> = tys.iter().map(|&t| GatheredCol::null_for(t, 0)).collect();
    if wanted.is_empty() {
        return out;
    }
    let want_probe = wanted.iter().any(|&p| matches!(srcs[p], SideSrc::Probe(_)));
    let want_build = wanted.iter().any(|&p| matches!(srcs[p], SideSrc::Build(_)));
    let probe_positions: Vec<u32> = if want_probe && !probe_identity {
        pairs.iter().map(|&(ki, _)| kept[ki as usize]).collect()
    } else {
        Vec::new()
    };
    let build_rows: Vec<u32> = if want_build {
        pairs.iter().map(|&(_, b)| b).collect()
    } else {
        Vec::new()
    };
    for &pos in wanted {
        out[pos] = match srcs[pos] {
            SideSrc::Probe(leaf) => match probe_chunk.slices.get(leaf).and_then(|s| s.as_ref()) {
                Some(ChunkCol::Storage(s)) => {
                    if probe_identity {
                        gather_probe_prefix(s, pairs.len())
                    } else {
                        gather_probe_slice(s, &probe_positions)
                    }
                }
                _ => GatheredCol::null_for(tys[pos], pairs.len()),
            },
            SideSrc::Build(bp) => match build_rel.cols.get(bp) {
                Some(c) => gather_build_col(c, &build_rows),
                None => GatheredCol::null_for(tys[pos], pairs.len()),
            },
        };
    }
    out
}

pub(super) fn chunk_from_gathered<'a>(
    gathered: &'a [GatheredCol],
    wanted: &[usize],
    len: usize,
    dict: &'a SymSnapshot,
    now_ns: i64,
) -> ChunkView<'a> {
    let mut slices: Vec<Option<ChunkCol<'a>>> = (0..gathered.len()).map(|_| None).collect();
    for &pos in wanted {
        if let Some(g) = gathered.get(pos) {
            slices[pos] = Some(g.chunk_col());
        }
    }
    ChunkView {
        slices,
        len,
        deleted: None,
        base_row: 0,
        dict,
        now_ns,
    }
}

/// Per-chunk probe key column accessor (slice variant + key mode
/// resolved once per chunk instead of per row).
pub(super) enum ProbeCol<'a> {
    I(&'a [i64]),
    F(&'a [f64]),
    LongF(&'a [i64]),
    B(&'a [u8]),
    S(&'a [u32]),
    SS(&'a [u32]),
    /// Narrow storage widened on read (Short/Int as `I64` key words,
    /// Short/Int/Real as `F64` key words), mirroring the build-side
    /// relation widening and `gather_probe_slice`: without these arms
    /// `probe_col_for` fell through to `None` and every probe row was
    /// silently dropped (INNER -> no rows, LEFT -> NULL-extended).
    ShortI(&'a [i16]),
    IntI(&'a [i32]),
    ShortF(&'a [i16]),
    IntF(&'a [i32]),
    RealF(&'a [f32]),
    /// UUID/GUID storage (hashed from the 16 raw bytes).
    Uuid(&'a [crate::uuid::Uuid]),
    /// Declared TEXT storage (round 3, #226): probe by dense id when
    /// the partition carries one (word = the precomputed hash of that
    /// id's dictionary bytes, string = the dictionary slice — never
    /// an owned `String` per row); otherwise hash the resolved span
    /// bytes per row (still allocation-free).
    TextVar {
        offsets: &'a [u64],
        blob: &'a [u8],
        dense: Option<crate::types::TextVarDense<'a>>,
        hash_by_id: Vec<u64>,
    },
    None,
}

impl ProbeCol<'_> {
    #[inline]
    pub(super) fn word(&self, pos: usize, dict: &SymSnapshot) -> Option<u64> {
        Some(match self {
            ProbeCol::I(v) => {
                let x = *v.get(pos)?;
                if x == LONG_NULL {
                    return None;
                }
                x as u64
            }
            ProbeCol::F(v) => {
                let x = *v.get(pos)?;
                if x.is_nan() {
                    return None;
                }
                f64_key_word(x)
            }
            ProbeCol::LongF(v) => {
                let x = *v.get(pos)?;
                if x == LONG_NULL {
                    return None;
                }
                f64_key_word(x as f64)
            }
            // `v` holds stored bytes (0=false, 1=true, BOOL_NULL=2). Decode
            // through the sentinel-aware helper: a NULL key must not match
            // `true` (or another NULL) on the streaming join probe.
            ProbeCol::B(v) => u64::from(crate::types::bool_from_stored(*v.get(pos)?)?),
            ProbeCol::S(v) => {
                let x = *v.get(pos)?;
                if x == SYMBOL_NULL {
                    return None;
                }
                u64::from(x)
            }
            ProbeCol::SS(v) => {
                let x = *v.get(pos)?;
                if x == SYMBOL_NULL {
                    return None;
                }
                stream_hash_bytes(dict.get_str(x)?)
            }
            ProbeCol::ShortI(v) => {
                let x = *v.get(pos)?;
                if x == SHORT_NULL {
                    return None;
                }
                (x as i64) as u64
            }
            ProbeCol::IntI(v) => {
                let x = *v.get(pos)?;
                if x == INT_NULL {
                    return None;
                }
                (x as i64) as u64
            }
            ProbeCol::ShortF(v) => {
                let x = *v.get(pos)?;
                if x == SHORT_NULL {
                    return None;
                }
                f64_key_word(x as f64)
            }
            ProbeCol::IntF(v) => {
                let x = *v.get(pos)?;
                if x == INT_NULL {
                    return None;
                }
                f64_key_word(x as f64)
            }
            ProbeCol::RealF(v) => {
                let x = *v.get(pos)?;
                if x.is_nan() {
                    return None;
                }
                f64_key_word(x as f64)
            }
            ProbeCol::Uuid(v) => {
                let u = *v.get(pos)?;
                if u.is_null() {
                    return None;
                }
                stream_hash_raw(u.as_bytes())
            }
            ProbeCol::TextVar {
                offsets,
                blob,
                dense,
                hash_by_id,
            } => {
                if let Some(dense) = dense {
                    let id = *dense.ids.get(pos)?;
                    if id == crate::types::TEXT_DENSE_NULL {
                        return None;
                    }
                    return hash_by_id.get(id as usize).copied();
                }
                let bytes = crate::sql::expr::text_var_bytes_at(offsets, blob, pos)?;
                stream_hash_raw(bytes)
            }
            ProbeCol::None => return None,
        })
    }

    pub(super) fn str_at<'s>(&'s self, pos: usize, dict: &'s SymSnapshot) -> Option<&'s str> {
        match self {
            ProbeCol::SS(v) => {
                let x = *v.get(pos)?;
                if x == SYMBOL_NULL {
                    None
                } else {
                    dict.get_str(x)
                }
            }
            ProbeCol::TextVar {
                offsets,
                blob,
                dense,
                ..
            } => {
                if let Some(dense) = dense {
                    let id = *dense.ids.get(pos)?;
                    if id == crate::types::TEXT_DENSE_NULL {
                        return None;
                    }
                    let bytes = dense.bytes_at(blob, id)?;
                    return std::str::from_utf8(bytes).ok();
                }
                crate::sql::expr::text_var_scalar_at(offsets, blob, pos)
            }
            _ => None,
        }
    }
}

pub(super) fn probe_col_for<'a>(chunk: &ChunkView<'a>, leaf: usize, mode: KeyMode) -> ProbeCol<'a> {
    // Numeric probe slices never reach here: `stream_key_mode` maps
    // only Symbol/Text/Bool/Float/Long/Timestamp/Uuid columns to a
    // `KeyMode`, and `KeyMode` has no numeric variant (F3 guard —
    // NUMERIC-key joins use the materialised fallback). Do not add a
    // numeric `KeyMode` without also handling `ColumnSlice::Numeric*`
    // here (a mismatch would silently return `ProbeCol::None` and drop
    // every probe row).
    let slice = match chunk.slices.get(leaf).and_then(|s| s.as_ref()) {
        Some(ChunkCol::Storage(s)) => s,
        _ => return ProbeCol::None,
    };
    match (slice, mode) {
        (ColumnSlice::Long(v), KeyMode::I64) | (ColumnSlice::Timestamp(v), KeyMode::I64) => {
            ProbeCol::I(v)
        }
        (ColumnSlice::Float(v), KeyMode::F64) => ProbeCol::F(v),
        (ColumnSlice::Long(v), KeyMode::F64) | (ColumnSlice::Timestamp(v), KeyMode::F64) => {
            ProbeCol::LongF(v)
        }
        (ColumnSlice::Bool(v), KeyMode::BoolK) => ProbeCol::B(v),
        (ColumnSlice::Symbol(v), KeyMode::SymRaw) => ProbeCol::S(v),
        (ColumnSlice::Symbol(v), KeyMode::Str) => ProbeCol::SS(v),
        // Narrow storage (Short/Int/Real): widen exactly like the
        // build side's relation materialisation. Falling through to
        // `ProbeCol::None` here silently dropped every probe row.
        (ColumnSlice::Short(v), KeyMode::I64) => ProbeCol::ShortI(v),
        (ColumnSlice::Int(v), KeyMode::I64) => ProbeCol::IntI(v),
        (ColumnSlice::Short(v), KeyMode::F64) => ProbeCol::ShortF(v),
        (ColumnSlice::Int(v), KeyMode::F64) => ProbeCol::IntF(v),
        (ColumnSlice::Real(v), KeyMode::F64) => ProbeCol::RealF(v),
        (ColumnSlice::Uuid(v), KeyMode::Uuid) => ProbeCol::Uuid(v),
        (
            ColumnSlice::TextVar {
                offsets,
                blob,
                dense,
            },
            KeyMode::Str,
        ) => {
            // Round 3 (#226): one hash per distinct dictionary value
            // per chunk (never per row, never an owned String); the
            // probe then hashes/compares by dense id, translating to
            // the build side's string hash only through this table.
            let hash_by_id: Vec<u64> = dense
                .map(|d| {
                    d.dict
                        .iter()
                        .map(|&(t, len)| {
                            let t = t as usize;
                            blob.get(t + 1..t + 1 + len as usize)
                                .map_or(0, stream_hash_raw)
                        })
                        .collect()
                })
                .unwrap_or_default();
            ProbeCol::TextVar {
                offsets,
                blob,
                dense: *dense,
                hash_by_id,
            }
        }
        _ => ProbeCol::None,
    }
}

/// Push the `i`-th value of a gathered column onto a relation column.
/// Append every row of `g` to `col` in bulk (Phase 7c Q11: when a
/// positions selection passes the predicate mask unchanged, the
/// per-row `push_gathered_at` loop over 100k+ rows was pure overhead
/// next to `extend_from_slice`).
pub(super) fn append_gathered_all(col: &mut RelCol, g: &GatheredCol, dict: &SymSnapshot) {
    match (&mut *col, g) {
        (RelCol::Bool(out), GatheredCol::Bool(v)) => {
            out.extend(v.iter().map(|&b| Some(b != 0)));
        }
        (RelCol::Bool(out), GatheredCol::BoolOpt(v)) => {
            out.extend(v.iter().copied());
        }
        (RelCol::Long(out), GatheredCol::Long(v)) => out.extend_from_slice(v),
        (RelCol::Float(out), GatheredCol::Float(v)) => out.extend_from_slice(v),
        (RelCol::Symbol(out), GatheredCol::Symbol(v)) => out.extend_from_slice(v),
        (RelCol::Timestamp(out), GatheredCol::Timestamp(v)) => out.extend_from_slice(v),
        (RelCol::Text(out), GatheredCol::Text(v)) => out.extend(v.iter().cloned()),
        // Declared TEXT columns stored as symbol ids.
        (RelCol::Text(out), GatheredCol::Symbol(v)) => {
            out.extend(v.iter().map(|&x| decode_symbol_text(x, dict)));
        }
        (RelCol::Numeric(out), GatheredCol::Numeric(v)) => out.extend(v.iter().cloned()),
        (RelCol::Uuid(out), GatheredCol::Uuid(v)) => out.extend(v.iter().copied()),
        (RelCol::Interval(out), GatheredCol::Interval(v)) => out.extend(v.iter().copied()),
        _ => {
            let n = match g {
                GatheredCol::Bool(v) => v.len(),
                GatheredCol::BoolOpt(v) => v.len(),
                GatheredCol::Long(v) => v.len(),
                GatheredCol::Float(v) => v.len(),
                GatheredCol::Symbol(v) => v.len(),
                GatheredCol::Timestamp(v) => v.len(),
                GatheredCol::Text(v) => v.len(),
                GatheredCol::Numeric(v) => v.len(),
                GatheredCol::Uuid(v) => v.len(),
                GatheredCol::Interval(v) => v.len(),
            };
            col.extend_nulls(n);
        }
    }
}

pub(super) fn push_gathered_at(col: &mut RelCol, g: &GatheredCol, i: usize, dict: &SymSnapshot) {
    match (&mut *col, g) {
        (RelCol::Bool(out), GatheredCol::Bool(v)) => {
            out.push(v.get(i).and_then(|&b| crate::types::bool_from_stored(b)))
        }
        (RelCol::Bool(out), GatheredCol::BoolOpt(v)) => out.push(v.get(i).copied().flatten()),
        (RelCol::Long(out), GatheredCol::Long(v)) => {
            out.push(v.get(i).copied().unwrap_or(LONG_NULL))
        }
        (RelCol::Float(out), GatheredCol::Float(v)) => {
            out.push(v.get(i).copied().unwrap_or(f64::NAN))
        }
        (RelCol::Symbol(out), GatheredCol::Symbol(v)) => {
            out.push(v.get(i).copied().unwrap_or(SYMBOL_NULL))
        }
        (RelCol::Timestamp(out), GatheredCol::Timestamp(v)) => {
            out.push(v.get(i).copied().unwrap_or(i64::MIN))
        }
        (RelCol::Text(out), GatheredCol::Text(v)) => out.push(v.get(i).cloned().flatten()),
        // Declared TEXT columns stored as symbol ids.
        (RelCol::Text(out), GatheredCol::Symbol(v)) => {
            out.push(v.get(i).and_then(|&x| decode_symbol_text(x, dict)));
        }
        (RelCol::Numeric(out), GatheredCol::Numeric(v)) => out.push(v.get(i).cloned().flatten()),
        (RelCol::Uuid(out), GatheredCol::Uuid(v)) => out.push(v.get(i).copied().flatten()),
        (RelCol::Interval(out), GatheredCol::Interval(v)) => out.push(v.get(i).copied().flatten()),
        _ => col.extend_nulls(1),
    }
}
