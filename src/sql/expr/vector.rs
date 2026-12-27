use super::*;

/// A typed column vector over one chunk. Borrowed variants reference the
/// partition's storage slices directly (zero-copy); owned variants are
/// intermediate results. `Const` broadcasts one value over the chunk.
pub enum Vector<'a> {
    /// Broadcast constant.
    Const(Value),
    /// Bool column bytes (0/1) borrowed from storage.
    BoolSlice(&'a [u8]),
    /// Bool values from an expression.
    BoolVec(Vec<Option<bool>>),
    /// Short column borrowed from storage (`i16::MIN` is NULL);
    /// scalars widen to `Long` on extraction (task N2).
    ShortSlice(&'a [i16]),
    /// Int column borrowed from storage (`i32::MIN` is NULL);
    /// scalars widen to `Long` on extraction.
    IntSlice(&'a [i32]),
    /// Long column borrowed from storage (`i64::MIN` is NULL).
    LongSlice(&'a [i64]),
    /// Long values from an expression.
    LongVec(Vec<Option<i64>>),
    /// Real column borrowed from storage (NaN is NULL); scalars widen
    /// to `Float(f64)` on extraction.
    RealSlice(&'a [f32]),
    /// Float column borrowed from storage (NaN is NULL).
    FloatSlice(&'a [f64]),
    /// Float values from an expression.
    FloatVec(Vec<Option<f64>>),
    /// Timestamp column borrowed from storage (`i64::MIN` is NULL).
    TimestampSlice(&'a [i64]),
    /// Timestamp values from an expression.
    TimestampVec(Vec<Option<i64>>),
    /// Symbol column borrowed from storage (`u32::MAX` is NULL).
    SymbolSlice(&'a [u32]),
    /// Text values (materialized).
    TextVec(Vec<Option<String>>),
    /// Boolean values borrowed from a materialised relation (Phase 2b:
    /// joined/derived bool columns can be NULL, unlike storage bytes).
    BoolOptSlice(&'a [Option<bool>]),
    /// Text values borrowed from a materialised relation.
    TextSlice(&'a [Option<String>]),
    /// 8-byte-tier numeric coefficients borrowed from storage at
    /// `scale` ([`NUMERIC8_NULL`] is NULL).
    Numeric8Slice { coeff: &'a [i64], scale: i32 },
    /// 16-byte-tier numeric coefficients borrowed from storage at
    /// `scale` ([`NUMERIC16_NULL`] is NULL).
    Numeric16Slice { coeff: &'a [i128], scale: i32 },
    /// Exact decimal values from an expression.
    NumericVec(Vec<Option<Decimal>>),
    /// Exact decimal values borrowed from a materialised relation.
    NumericOptSlice(&'a [Option<Decimal>]),
    /// Variable-tier numeric values from the offset-pair blob. Each
    /// record is decoded on first access and cached in `decoded` so
    /// `get_scalar` can borrow it as `ScalarRef::Decimal` (design
    /// §5.4, the documented slow path).
    NumericVar {
        offsets: &'a [u64],
        blob: &'a [u8],
        decoded: std::sync::OnceLock<Vec<Option<Decimal>>>,
    },
    /// Declared TEXT/VARCHAR storage borrowed from the partition
    /// offset-pair (round 2, #226): literals inline, dictionary
    /// references resolved against `blob` on access — no per-row
    /// `String` materialisation (records were validated at mmap load).
    /// `dense` (round 3) is the partition's cached dense-id view when
    /// available; fast kernels scan it exactly like a symbol column.
    TextVarSlice {
        offsets: &'a [u64],
        blob: &'a [u8],
        dense: Option<crate::types::TextVarDense<'a>>,
    },
    /// UUID column borrowed from storage (16 bytes each; the all-zero
    /// GUID is NULL).
    UuidSlice(&'a [crate::uuid::Uuid]),
    /// UUID values from an expression / materialised relation.
    UuidVec(Vec<Option<crate::uuid::Uuid>>),
    /// UUID values borrowed from a materialised relation.
    UuidOptSlice(&'a [Option<crate::uuid::Uuid>]),
    /// Interval values from an expression (expression-only type).
    IntervalVec(Vec<Option<PgInterval>>),
    /// Interval values borrowed from a materialised relation (#282).
    IntervalSlice(&'a [Option<PgInterval>]),
}

impl<'a> Vector<'a> {
    /// Borrowed symbol indexes, if this vector is a symbol column/vector.
    pub fn as_symbol_slice(&self) -> Option<&[u32]> {
        match self {
            Vector::SymbolSlice(v) => Some(v),
            _ => None,
        }
    }

    /// The constant scalar, if this is a broadcast vector.
    pub fn const_scalar(&self) -> Option<ScalarRef<'_>> {
        match self {
            Vector::Const(v) => Some(value_scalar(v)),
            _ => None,
        }
    }

    /// Extract row `i` as a borrowed scalar (NULL outside the vector's
    /// storage range — defensive; chunk vectors are length-checked).
    pub fn get_scalar<'s>(&'s self, i: usize, _dict: &'s SymSnapshot) -> ScalarRef<'s> {
        match self {
            Vector::Const(v) => value_scalar(v),
            Vector::BoolSlice(v) => match v.get(i) {
                Some(b) => {
                    crate::types::bool_from_stored(*b).map_or(ScalarRef::Null, ScalarRef::Bool)
                }
                None => ScalarRef::Null,
            },
            Vector::BoolVec(v) => match v.get(i) {
                Some(Some(b)) => ScalarRef::Bool(*b),
                _ => ScalarRef::Null,
            },
            Vector::ShortSlice(v) => match v.get(i) {
                Some(x) if *x != SHORT_NULL => ScalarRef::Long(i64::from(*x)),
                _ => ScalarRef::Null,
            },
            Vector::IntSlice(v) => match v.get(i) {
                Some(x) if *x != INT_NULL => ScalarRef::Long(i64::from(*x)),
                _ => ScalarRef::Null,
            },
            Vector::LongSlice(v) => match v.get(i) {
                Some(x) if *x != LONG_NULL => ScalarRef::Long(*x),
                _ => ScalarRef::Null,
            },
            Vector::LongVec(v) => match v.get(i) {
                Some(Some(x)) => ScalarRef::Long(*x),
                _ => ScalarRef::Null,
            },
            Vector::RealSlice(v) => match v.get(i) {
                Some(x) if !x.is_nan() => ScalarRef::Float(f64::from(*x)),
                _ => ScalarRef::Null,
            },
            Vector::FloatSlice(v) => match v.get(i) {
                // Canonical bits = storage NULL; an escaped payload
                // is a computed NaN in a relation chunk (see
                // `F64Col::get`).
                Some(x) if x.to_bits() != crate::types::FLOAT_NULL_BITS => ScalarRef::Float(*x),
                _ => ScalarRef::Null,
            },
            Vector::FloatVec(v) => match v.get(i) {
                // Computed vector: NaN is a genuine value (H7).
                Some(Some(x)) => ScalarRef::Float(*x),
                _ => ScalarRef::Null,
            },
            Vector::TimestampSlice(v) => match v.get(i) {
                Some(x) if *x != TIMESTAMP_NULL => ScalarRef::Timestamp(*x),
                _ => ScalarRef::Null,
            },
            Vector::TimestampVec(v) => match v.get(i) {
                Some(Some(x)) => ScalarRef::Timestamp(*x),
                _ => ScalarRef::Null,
            },
            Vector::SymbolSlice(v) => match v.get(i) {
                Some(x) if *x != SYMBOL_NULL => ScalarRef::Symbol(*x),
                _ => ScalarRef::Null,
            },
            Vector::TextVec(v) => match v.get(i) {
                Some(Some(s)) => ScalarRef::Text(s),
                _ => ScalarRef::Null,
            },
            Vector::BoolOptSlice(v) => match v.get(i) {
                Some(Some(b)) => ScalarRef::Bool(*b),
                _ => ScalarRef::Null,
            },
            Vector::TextSlice(v) => match v.get(i) {
                Some(Some(s)) => ScalarRef::Text(s),
                _ => ScalarRef::Null,
            },
            Vector::Numeric8Slice { coeff, scale } => match coeff.get(i) {
                Some(c) if *c != NUMERIC8_NULL => ScalarRef::Numeric8(*c, *scale),
                _ => ScalarRef::Null,
            },
            Vector::Numeric16Slice { coeff, scale } => match coeff.get(i) {
                Some(c) if *c != NUMERIC16_NULL => ScalarRef::Numeric16(*c, *scale),
                _ => ScalarRef::Null,
            },
            Vector::NumericVec(v) => match v.get(i) {
                Some(Some(d)) => ScalarRef::Decimal(d),
                _ => ScalarRef::Null,
            },
            Vector::NumericOptSlice(v) => match v.get(i) {
                Some(Some(d)) => ScalarRef::Decimal(d),
                _ => ScalarRef::Null,
            },
            Vector::NumericVar {
                offsets,
                blob,
                decoded,
            } => {
                let values = decoded.get_or_init(|| decode_numeric_var(offsets, blob));
                match values.get(i) {
                    Some(Some(d)) => ScalarRef::Decimal(d),
                    _ => ScalarRef::Null,
                }
            }
            Vector::TextVarSlice { offsets, blob, .. } => {
                match text_var_scalar_at(offsets, blob, i) {
                    Some(s) => ScalarRef::Text(s),
                    None => ScalarRef::Null,
                }
            }
            Vector::UuidSlice(v) => match v.get(i) {
                Some(u) if !u.is_null() => ScalarRef::Uuid(*u),
                _ => ScalarRef::Null,
            },
            Vector::UuidVec(v) => match v.get(i) {
                Some(Some(u)) => ScalarRef::Uuid(*u),
                _ => ScalarRef::Null,
            },
            Vector::UuidOptSlice(v) => match v.get(i) {
                Some(Some(u)) => ScalarRef::Uuid(*u),
                _ => ScalarRef::Null,
            },
            Vector::IntervalVec(v) => match v.get(i) {
                Some(Some(iv)) => ScalarRef::Interval(*iv),
                _ => ScalarRef::Null,
            },
            Vector::IntervalSlice(v) => match v.get(i) {
                Some(Some(iv)) => ScalarRef::Interval(*iv),
                _ => ScalarRef::Null,
            },
        }
    }

    /// Materialize row `i` as a [`Value`].
    pub fn get_value(&self, i: usize, dict: &SymSnapshot) -> Value {
        self.get_scalar(i, dict).to_value(dict)
    }

    /// Whether any of the first `len` rows is NULL, mirroring
    /// [`Vector::get_scalar`] exactly (sentinels, NaN-as-NULL for
    /// float slices, out-of-range reads as NULL). Slice/vector
    /// variants scan their storage directly — no per-row
    /// `ScalarRef` materialisation — which keeps the STRICT
    /// guard's no-NULL fast path (review F11) at typed-kernel
    /// speed. Exotic variants fall back to the `get_scalar` loop.
    pub fn any_null_in(&self, len: usize, dict: &SymSnapshot) -> bool {
        let n = len;
        match self {
            Vector::Const(v) => n > 0 && v.is_null(),
            Vector::BoolSlice(v) => v.len() < n,
            Vector::BoolVec(v) => v.len() < n || v[..n].iter().any(|x| x.is_none()),
            Vector::ShortSlice(v) => v.len() < n || v[..n].contains(&SHORT_NULL),
            Vector::IntSlice(v) => v.len() < n || v[..n].contains(&INT_NULL),
            Vector::LongSlice(v) => v.len() < n || v[..n].contains(&LONG_NULL),
            Vector::LongVec(v) => v.len() < n || v[..n].iter().any(|x| x.is_none()),
            Vector::RealSlice(v) => v.len() < n || v[..n].iter().any(|x| x.is_nan()),
            Vector::FloatSlice(v) => {
                v.len() < n
                    || v[..n]
                        .iter()
                        .any(|x| x.to_bits() == crate::types::FLOAT_NULL_BITS)
            }
            Vector::FloatVec(v) => v.len() < n || v[..n].iter().any(|x| x.is_none()),
            Vector::TimestampSlice(v) => v.len() < n || v[..n].contains(&TIMESTAMP_NULL),
            Vector::TimestampVec(v) => v.len() < n || v[..n].iter().any(|x| x.is_none()),
            Vector::SymbolSlice(v) => v.len() < n || v[..n].contains(&SYMBOL_NULL),
            Vector::TextVec(v) => v.len() < n || v[..n].iter().any(|x| x.is_none()),
            _ => (0..n).any(|i| self.get_scalar(i, dict).is_null()),
        }
    }
}

/// One column available to a [`ChunkView`]: either a storage slice
/// (base tables) or a borrowed optional vector from a materialised
/// relation (joins / derived tables, where bool and text columns can
/// be NULL and text has no storage slice form).
pub enum ChunkCol<'a> {
    /// Storage slice borrowed from a partition.
    Storage(ColumnSlice<'a>),
    /// Optional bools borrowed from a materialised relation.
    BoolOpt(&'a [Option<bool>]),
    /// Optional text borrowed from a materialised relation.
    Text(&'a [Option<String>]),
    /// Optional exact decimals borrowed from a materialised relation.
    Numeric(&'a [Option<Decimal>]),
    /// Optional UUIDs borrowed from a materialised relation.
    Uuid(&'a [Option<crate::uuid::Uuid>]),
    /// Optional intervals borrowed from a materialised relation (#282).
    Interval(&'a [Option<PgInterval>]),
}

/// A view of one chunk (≤64Ki rows) of one partition: the referenced
/// columns pre-sliced to the chunk range, plus the query's symbol
/// snapshot and `now()` value.
pub struct ChunkView<'a> {
    /// Per-schema-index column slices sub-sliced to this chunk
    /// (`None` for unreferenced columns).
    pub slices: Vec<Option<ChunkCol<'a>>>,
    /// Rows in this chunk.
    pub len: usize,
    /// Tombstone state for the owning partition (§10.1), when the
    /// chunk comes from a disk partition with a live `.deleted`
    /// pointer. `None` = no tombstones (every pre-DELETE path).
    /// Owned `Arc` (one refcount bump per 64Ki-row chunk) so the
    /// borrowed chunk view needs no extra lifetime.
    pub deleted: Option<std::sync::Arc<crate::partition::DeletedState>>,
    /// Physical row index of this chunk's first row in its
    /// partition (0 for materialised relations). Tombstone bits are
    /// addressed `base_row + i`.
    pub base_row: usize,
    /// Symbol dictionary snapshot for the query.
    pub dict: &'a SymSnapshot,
    /// Query-wide `now()` (ns since epoch).
    pub now_ns: i64,
}

impl<'a> ChunkView<'a> {
    /// Whether local row `i` is tombstoned (always false without a
    /// tombstone state).
    pub fn deleted_at(&self, i: usize) -> bool {
        match &self.deleted {
            Some(state) => state.is_deleted(self.base_row + i),
            None => false,
        }
    }

    /// Whether any row in this chunk is tombstoned (the §10.2 gate
    /// for the chunk's physical range).
    pub fn any_deleted(&self) -> bool {
        match &self.deleted {
            Some(state) => state.any_deleted_in(self.base_row..self.base_row + self.len),
            None => false,
        }
    }

    /// Borrow schema column `idx` as a vector over this chunk.
    pub fn column_vector(&self, idx: usize) -> Result<Vector<'a>> {
        let slice = self
            .slices
            .get(idx)
            .and_then(|s| s.as_ref())
            .ok_or_else(|| Error::UnknownColumn(format!("column index {idx}")))?;
        Ok(match slice {
            ChunkCol::Storage(ColumnSlice::Bool(v)) => Vector::BoolSlice(v),
            ChunkCol::Storage(ColumnSlice::Short(v)) => Vector::ShortSlice(v),
            ChunkCol::Storage(ColumnSlice::Int(v)) => Vector::IntSlice(v),
            ChunkCol::Storage(ColumnSlice::Long(v)) => Vector::LongSlice(v),
            ChunkCol::Storage(ColumnSlice::Real(v)) => Vector::RealSlice(v),
            ChunkCol::Storage(ColumnSlice::Float(v)) => Vector::FloatSlice(v),
            ChunkCol::Storage(ColumnSlice::Symbol(v)) => Vector::SymbolSlice(v),
            ChunkCol::Storage(ColumnSlice::Timestamp(v)) => Vector::TimestampSlice(v),
            ChunkCol::Storage(ColumnSlice::Numeric8 { coeff, scale }) => Vector::Numeric8Slice {
                coeff,
                scale: *scale,
            },
            ChunkCol::Storage(ColumnSlice::Numeric16 { coeff, scale }) => Vector::Numeric16Slice {
                coeff,
                scale: *scale,
            },
            ChunkCol::Storage(ColumnSlice::NumericVar { offsets, blob }) => Vector::NumericVar {
                offsets,
                blob,
                decoded: std::sync::OnceLock::new(),
            },
            ChunkCol::Storage(ColumnSlice::TextVar {
                offsets,
                blob,
                dense,
            }) => {
                // Round 2 (#226): borrow the offset-pair instead of
                // materialising owned strings per chunk; generic
                // paths resolve spans via `get_scalar`, fast paths
                // compare/hash resolved bytes directly. Round 3
                // carries the dense-id view into the fast kernels.
                Vector::TextVarSlice {
                    offsets,
                    blob,
                    dense: *dense,
                }
            }
            ChunkCol::Storage(ColumnSlice::Uuid(v)) => Vector::UuidSlice(v),
            ChunkCol::BoolOpt(v) => Vector::BoolOptSlice(v),
            ChunkCol::Text(v) => Vector::TextSlice(v),
            ChunkCol::Numeric(v) => Vector::NumericOptSlice(v),
            ChunkCol::Uuid(v) => Vector::UuidOptSlice(v),
            ChunkCol::Interval(v) => Vector::IntervalSlice(v),
        })
    }
}

/// Sub-slice a column slice to `range`, clamping to the slice length
/// (never panics on a short/corrupt column: out-of-range reads yield
/// short slices whose missing rows extract as NULL).
pub fn sub_slice<'a>(slice: ColumnSlice<'a>, range: Range<usize>) -> ColumnSlice<'a> {
    fn clamp<'a, T>(v: &'a [T], range: &Range<usize>) -> &'a [T] {
        let start = range.start.min(v.len());
        let end = range.end.min(v.len()).max(start);
        v.get(start..end).unwrap_or(&[])
    }
    match slice {
        ColumnSlice::Bool(v) => ColumnSlice::Bool(clamp(v, &range)),
        ColumnSlice::Short(v) => ColumnSlice::Short(clamp(v, &range)),
        ColumnSlice::Int(v) => ColumnSlice::Int(clamp(v, &range)),
        ColumnSlice::Long(v) => ColumnSlice::Long(clamp(v, &range)),
        ColumnSlice::Real(v) => ColumnSlice::Real(clamp(v, &range)),
        ColumnSlice::Float(v) => ColumnSlice::Float(clamp(v, &range)),
        ColumnSlice::Symbol(v) => ColumnSlice::Symbol(clamp(v, &range)),
        ColumnSlice::Timestamp(v) => ColumnSlice::Timestamp(clamp(v, &range)),
        ColumnSlice::Numeric8 { coeff, scale } => ColumnSlice::Numeric8 {
            coeff: clamp(coeff, &range),
            scale,
        },
        ColumnSlice::Numeric16 { coeff, scale } => ColumnSlice::Numeric16 {
            coeff: clamp(coeff, &range),
            scale,
        },
        ColumnSlice::NumericVar { offsets, blob } => {
            // Offsets are absolute into `blob`, so keep the whole blob
            // and sub-slice only the offset boundary list (rows + 1).
            let start = range.start.min(offsets.len().saturating_sub(1));
            let end = range.end.min(offsets.len().saturating_sub(1)).max(start);
            ColumnSlice::NumericVar {
                offsets: &offsets[start..=end],
                blob,
            }
        }
        ColumnSlice::TextVar {
            offsets,
            blob,
            dense,
        } => {
            let start = range.start.min(offsets.len().saturating_sub(1));
            let end = range.end.min(offsets.len().saturating_sub(1)).max(start);
            ColumnSlice::TextVar {
                offsets: &offsets[start..=end],
                blob,
                dense: dense.map(|d| crate::types::TextVarDense {
                    ids: &d.ids[start..end.min(d.ids.len())],
                    dict: d.dict,
                    index: d.index,
                    dict_bytes: d.dict_bytes,
                }),
            }
        }
        ColumnSlice::Uuid(v) => ColumnSlice::Uuid(clamp(v, &range)),
    }
}

/// Build a typed vector from per-row values (normalizing sentinels).
pub fn build_typed_vector(values: Vec<Value>, ty: SqlType) -> Result<Vector<'static>> {
    Ok(match ty {
        SqlType::Bool => Vector::BoolVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Bool(b) => Some(b),
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Short => Vector::LongVec(
            values
                .into_iter()
                .map(|v| -> Result<Option<i64>> {
                    Ok(match v {
                        Value::Long(x) => Some(i64::from(checked_short(x)?)),
                        Value::Float(f) => Some(i64::from(checked_short(float_to_i64_round(f)?)?)),
                        _ => None,
                    })
                })
                .collect::<Result<Vec<Option<i64>>>>()?,
        ),
        SqlType::Int => Vector::LongVec(
            values
                .into_iter()
                .map(|v| -> Result<Option<i64>> {
                    Ok(match v {
                        Value::Long(x) => Some(i64::from(checked_int(x)?)),
                        Value::Float(f) => Some(i64::from(checked_int(float_to_i64_round(f)?)?)),
                        _ => None,
                    })
                })
                .collect::<Result<Vec<Option<i64>>>>()?,
        ),
        SqlType::Long => Vector::LongVec(
            values
                .into_iter()
                .map(|v| -> Result<Option<i64>> {
                    Ok(match v {
                        Value::Long(x) => Some(x),
                        Value::Float(f) => Some(float_to_i64_round(f)?),
                        _ => None,
                    })
                })
                .collect::<Result<Vec<Option<i64>>>>()?,
        ),
        // Computed NaN is a genuine FloatVec value (Some), distinct
        // from NULL (None) — H7. Storage NaNs never arrive as
        // Value::Float.
        SqlType::Real => Vector::FloatVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Float(f) => Some(f64::from(f as f32)),
                    Value::Long(x) => Some(f64::from(x as f32)),
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Float => Vector::FloatVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Float(f) => Some(f),
                    Value::Long(x) => Some(x as f64),
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Numeric(tm) => Vector::NumericVec(
            values
                .into_iter()
                .map(|v| -> Result<Option<Decimal>> {
                    Ok(match v {
                        Value::Null => None,
                        Value::Numeric(d) => Some(d.apply_precision_scale(
                            crate::types::numeric_precision(tm),
                            crate::types::numeric_scale(tm),
                        )?),
                        Value::Long(x) => Some(Decimal::from_i64(x).apply_precision_scale(
                            crate::types::numeric_precision(tm),
                            crate::types::numeric_scale(tm),
                        )?),
                        Value::Float(f) => Some(Decimal::from_f64(f).apply_precision_scale(
                            crate::types::numeric_precision(tm),
                            crate::types::numeric_scale(tm),
                        )?),
                        _ => None,
                    })
                })
                .collect::<Result<Vec<Option<Decimal>>>>()?,
        ),
        SqlType::Timestamp => Vector::TimestampVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Timestamp(ns) => {
                        if ns == TIMESTAMP_NULL {
                            None
                        } else {
                            Some(ns)
                        }
                    }
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Date => Vector::TimestampVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Date(ns) => {
                        if ns == TIMESTAMP_NULL {
                            None
                        } else {
                            Some(ns)
                        }
                    }
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Time => Vector::TimestampVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Time(ns) => {
                        if ns == TIMESTAMP_NULL {
                            None
                        } else if ns == NS_PER_DAY {
                            // Preserve the distinct parsed 24:00:00
                            // maximum (PG); only arithmetic wraps it.
                            // Genuine timestamp->time casts already
                            // wrapped at the scalar cast stage.
                            Some(ns)
                        } else {
                            Some(ns.rem_euclid(NS_PER_DAY))
                        }
                    }
                    // `TimestampVec` erases the TIME tag, so a
                    // `Timestamp(NS_PER_DAY)` reaching this TIME-typed
                    // builder via a tag-erasing carrier is the
                    // preserved 24:00 case; scalar timestamp->time
                    // casts produce `Value::Time(0)` above instead.
                    Value::Timestamp(ns) => {
                        if ns == NS_PER_DAY {
                            Some(ns)
                        } else {
                            Some(ns.rem_euclid(NS_PER_DAY))
                        }
                    }
                    _ => None,
                })
                .collect(),
        ),
        SqlType::TimestampTz => Vector::TimestampVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::TimestampTz(ns) | Value::Timestamp(ns) => {
                        if ns == TIMESTAMP_NULL {
                            None
                        } else {
                            Some(ns)
                        }
                    }
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Interval => Vector::IntervalVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Interval(iv) => Some(iv),
                    Value::Long(ns) => Some(PgInterval {
                        months: 0,
                        days: 0,
                        ns,
                    }),
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Text
        | SqlType::Symbol
        | SqlType::TypedText(_, _)
        | SqlType::Json
        | SqlType::Jsonb
        | SqlType::Array(_) => Vector::TextVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Null => None,
                    Value::Text(s) => Some(s),
                    other => other.to_text(),
                })
                .collect(),
        ),
        SqlType::Null => Vector::TextVec(values.into_iter().map(|_| None).collect()),
        SqlType::Uuid => Vector::UuidVec(
            values
                .into_iter()
                .map(|v| match v {
                    Value::Uuid(u) => (!u.is_null()).then_some(u),
                    Value::Text(s) => crate::uuid::Uuid::parse(&s).and_then(|u| u.checked()).ok(),
                    _ => None,
                })
                .collect(),
        ),
    })
}

/// View a vector as an integer column, if it is one of the integer
/// flavours (long/timestamp slices and vecs, integer/NULL constants).
pub(crate) fn i64_col<'a>(v: &'a Vector<'a>) -> Option<I64Col<'a>> {
    match v {
        Vector::LongSlice(s) | Vector::TimestampSlice(s) => Some(I64Col::Slice(s)),
        Vector::ShortSlice(s) => Some(I64Col::Short(s)),
        Vector::IntSlice(s) => Some(I64Col::Int(s)),
        Vector::LongVec(s) | Vector::TimestampVec(s) => Some(I64Col::Opt(s)),
        Vector::Const(Value::Long(x)) | Vector::Const(Value::Timestamp(x)) => {
            Some(I64Col::Const(Some(*x)))
        }
        Vector::Const(Value::Null) => Some(I64Col::Const(None)),
        _ => None,
    }
}

/// View a vector as a float column, if it is one of the float flavours.
pub(crate) fn f64_col<'a>(v: &'a Vector<'a>) -> Option<F64Col<'a>> {
    match v {
        Vector::FloatSlice(s) => Some(F64Col::Slice(s)),
        Vector::RealSlice(s) => Some(F64Col::Real(s)),
        Vector::FloatVec(s) => Some(F64Col::Opt(s)),
        Vector::Const(Value::Float(f)) => Some(F64Col::Const(Some(*f))),
        Vector::Const(Value::Null) => Some(F64Col::Const(None)),
        _ => None,
    }
}

/// View a vector as a boolean column, if it is one.
pub(crate) fn bool_col<'a>(v: &'a Vector<'a>) -> Option<BoolCol<'a>> {
    match v {
        Vector::BoolSlice(s) => Some(BoolCol::Slice(s)),
        Vector::BoolVec(s) => Some(BoolCol::Opt(s)),
        Vector::BoolOptSlice(s) => Some(BoolCol::Opt(s)),
        Vector::Const(Value::Bool(b)) => Some(BoolCol::Const(Some(*b))),
        Vector::Const(Value::Null) => Some(BoolCol::Const(None)),
        _ => None,
    }
}

/// Exact decimal at row `i` of a numeric-family vector (`None` for
/// SQL NULL and for non-numeric vectors; callers gate on
/// [`vector_decimal_capable`] when falling back matters).
pub(crate) fn vector_decimal_at(v: &Vector<'_>, i: usize) -> Option<Decimal> {
    match v {
        Vector::Const(value) => scalar_to_decimal(value_scalar(value)).ok().flatten(),
        Vector::Numeric8Slice { coeff, scale } => coeff
            .get(i)
            .and_then(|c| (*c != NUMERIC8_NULL).then(|| Decimal::from_coeff8(*c, *scale))),
        Vector::Numeric16Slice { coeff, scale } => coeff
            .get(i)
            .and_then(|c| (*c != NUMERIC16_NULL).then(|| Decimal::from_coeff16(*c, *scale))),
        Vector::NumericVec(v) => v.get(i).cloned().flatten(),
        Vector::NumericOptSlice(v) => v.get(i).cloned().flatten(),
        Vector::NumericVar {
            offsets,
            blob,
            decoded,
        } => decoded
            .get_or_init(|| decode_numeric_var(offsets, blob))
            .get(i)
            .cloned()
            .flatten(),
        Vector::LongSlice(s) => s
            .get(i)
            .and_then(|x| (*x != LONG_NULL).then(|| Decimal::from_i64(*x))),
        Vector::ShortSlice(s) => s
            .get(i)
            .and_then(|x| (*x != SHORT_NULL).then(|| Decimal::from_i64(i64::from(*x)))),
        Vector::IntSlice(s) => s
            .get(i)
            .and_then(|x| (*x != INT_NULL).then(|| Decimal::from_i64(i64::from(*x)))),
        Vector::LongVec(s) => s.get(i).copied().flatten().map(Decimal::from_i64),
        Vector::FloatSlice(s) => s
            .get(i)
            .filter(|x| x.to_bits() != crate::types::FLOAT_NULL_BITS)
            .map(|x| Decimal::from_f64(*x)),
        Vector::RealSlice(s) => s
            .get(i)
            .filter(|x| !x.is_nan())
            .map(|x| Decimal::from_f32(*x)),
        Vector::FloatVec(s) => s
            .get(i)
            .copied()
            .flatten()
            .filter(|x| !x.is_nan())
            .map(Decimal::from_f64),
        _ => None,
    }
}

/// Whether [`vector_decimal_at`] can read every flavour of this
/// vector (used to decide typed-kernel applicability).
pub(crate) fn vector_decimal_capable(v: &Vector<'_>) -> bool {
    match v {
        Vector::Const(value) => scalar_to_decimal(value_scalar(value)).is_ok(),
        Vector::Numeric8Slice { .. }
        | Vector::Numeric16Slice { .. }
        | Vector::NumericVec(_)
        | Vector::NumericOptSlice(_)
        | Vector::NumericVar { .. }
        | Vector::LongSlice(_)
        | Vector::ShortSlice(_)
        | Vector::IntSlice(_)
        | Vector::LongVec(_)
        | Vector::FloatSlice(_)
        | Vector::RealSlice(_)
        | Vector::FloatVec(_) => true,
        _ => false,
    }
}
