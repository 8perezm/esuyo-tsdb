use super::*;

pub(super) fn value_desc(v: &Value) -> &'static str {
    match v {
        Value::Null => "NULL",
        Value::Bool(_) => "boolean",
        Value::Long(_) => "long",
        Value::Float(_) => "double",
        Value::Text(_) => "text",
        Value::Timestamp(_) => "timestamp",
        Value::Date(_) => "date",
        Value::Time(_) => "time",
        Value::TimestampTz(_) => "timestamptz",
        Value::Interval(_) => "interval",
        Value::Numeric(_) => "numeric",
        Value::Uuid(_) => "uuid",
    }
}

/// Exact decimal view of a legacy row-builder value.
pub(super) fn value_to_decimal(v: &Value) -> Result<Decimal> {
    Ok(match v {
        Value::Long(x) => Decimal::from_i64(*x),
        Value::Float(f) => Decimal::from_f64(*f),
        Value::Numeric(d) => d.clone(),
        Value::Text(t) => Decimal::parse(t)?,
        _ => return Err(Error::TypeError("cannot insert into NUMERIC column".into())),
    })
}

// ---------------------------------------------------------------------------
// Partition sources: the column-slice abstraction over both backends
// ---------------------------------------------------------------------------

/// A borrowed view of one partition's columns, used by the executor's
/// 64Ki-row chunk tasks. On-disk variants borrow a fresh
/// [`Partition`] created per query (so rows appended since the last query
/// are visible even though earlier queries mmap'd the same files);
/// slices are truncated to the row-count snapshot taken when the
/// partition was prepared, so a concurrent append cannot tear a scan.
pub enum PartitionSource<'a> {
    /// On-disk mmap partition.
    Disk {
        /// The partition (lazy per-column mmaps).
        partition: &'a Partition,
        /// Row-count snapshot for this scan.
        row_count: usize,
        /// Tombstone state pinned with the row-count snapshot
        /// (design §10.1); `None` = never deleted from.
        deleted: Option<Arc<DeletedState>>,
    },
    /// In-memory owned columns (guard held by the caller for the scan).
    Mem {
        /// Schema-ordered column vectors.
        columns: &'a [MemColumn],
        /// Rows in the partition.
        row_count: usize,
    },
    /// The single pseudo-row of a `FROM`-less SELECT.
    Empty {
        /// Always 1.
        row_count: usize,
    },
}

impl<'a> PartitionSource<'a> {
    /// Rows available in this snapshot.
    pub fn row_count(&self) -> usize {
        match self {
            PartitionSource::Disk { row_count, .. } => *row_count,
            PartitionSource::Mem { row_count, .. } => *row_count,
            PartitionSource::Empty { row_count } => *row_count,
        }
    }

    /// Tombstone state pinned to this source's snapshot (§10.1);
    /// `None` for in-memory/empty sources and never-deleted disk
    /// partitions. The §10.2 gate reads `any_deleted_in(range)` on it.
    pub fn deleted_state(&self) -> Option<&Arc<DeletedState>> {
        match self {
            PartitionSource::Disk { deleted, .. } => deleted.as_ref(),
            _ => None,
        }
    }

    /// Borrow schema column `idx` as a typed slice (truncated to the
    /// snapshot row count). On disk this opens (mmaps) exactly that one
    /// column file — the column-pruning hook.
    pub fn column_slice(&self, schema: &[ColumnDef], idx: usize) -> Result<ColumnSlice<'a>> {
        let truncate = self.row_count();
        let slice = match self {
            PartitionSource::Disk { partition, .. } => {
                let def = schema.get(idx).ok_or_else(|| {
                    Error::UnknownColumn(format!("column index {idx} out of range"))
                })?;
                partition.column(&def.name)?
            }
            PartitionSource::Mem { columns, .. } => {
                let column = columns.get(idx).ok_or_else(|| {
                    Error::UnknownColumn(format!("column index {idx} out of range"))
                })?;
                column.as_slice()
            }
            PartitionSource::Empty { .. } => {
                return Err(Error::UnknownColumn(format!("column index {idx}")));
            }
        };
        Ok(truncate_slice(slice, truncate))
    }

    /// Opened column files so far (on-disk sources; empty otherwise).
    pub fn opened_columns(&self) -> Vec<String> {
        match self {
            PartitionSource::Disk { partition, .. } => partition.opened_columns(),
            _ => Vec::new(),
        }
    }
}

fn truncate_slice(slice: ColumnSlice<'_>, n: usize) -> ColumnSlice<'_> {
    match slice {
        ColumnSlice::Bool(v) => ColumnSlice::Bool(&v[..n.min(v.len())]),
        ColumnSlice::Short(v) => ColumnSlice::Short(&v[..n.min(v.len())]),
        ColumnSlice::Int(v) => ColumnSlice::Int(&v[..n.min(v.len())]),
        ColumnSlice::Long(v) => ColumnSlice::Long(&v[..n.min(v.len())]),
        ColumnSlice::Real(v) => ColumnSlice::Real(&v[..n.min(v.len())]),
        ColumnSlice::Float(v) => ColumnSlice::Float(&v[..n.min(v.len())]),
        ColumnSlice::Symbol(v) => ColumnSlice::Symbol(&v[..n.min(v.len())]),
        ColumnSlice::Timestamp(v) => ColumnSlice::Timestamp(&v[..n.min(v.len())]),
        ColumnSlice::Numeric8 { coeff, scale } => ColumnSlice::Numeric8 {
            coeff: &coeff[..n.min(coeff.len())],
            scale,
        },
        ColumnSlice::Numeric16 { coeff, scale } => ColumnSlice::Numeric16 {
            coeff: &coeff[..n.min(coeff.len())],
            scale,
        },
        ColumnSlice::NumericVar { offsets, blob } => ColumnSlice::NumericVar {
            offsets: &offsets[..(n + 1).min(offsets.len())],
            blob,
        },
        ColumnSlice::TextVar {
            offsets,
            blob,
            dense,
        } => ColumnSlice::TextVar {
            offsets: &offsets[..(n + 1).min(offsets.len())],
            blob,
            dense: dense.map(|d| crate::types::TextVarDense {
                ids: &d.ids[..n.min(d.ids.len())],
                dict: d.dict,
                index: d.index,
                dict_bytes: d.dict_bytes,
            }),
        },
        ColumnSlice::Uuid(v) => ColumnSlice::Uuid(&v[..n.min(v.len())]),
    }
}

/// Engine backend: in-memory-only or on-disk (wrapping a Phase 1
/// [`Database`]). An engine never mixes the two.
// #514+#450: `Database` (directory-lock fields + boot-WAL reuse)
// sits just over clippy's `large_enum_variant` threshold; boxing
// it would churn every `Backend::Disk` site for no behavior gain.
#[allow(clippy::large_enum_variant)]
pub(crate) enum Backend {
    /// In-memory tables plus their symbol dictionary.
    Mem {
        /// Shared symbol dictionary.
        symbols: Arc<MemSymbols>,
    },
    /// On-disk tables under a database root.
    Disk {
        /// The Phase 1 database.
        db: Database,
    },
}

impl Backend {
    pub(crate) fn is_disk(&self) -> bool {
        matches!(self, Backend::Disk { .. })
    }

    pub(crate) fn root(&self) -> Option<&Path> {
        match self {
            Backend::Disk { db } => Some(db.root()),
            Backend::Mem { .. } => None,
        }
    }
}
