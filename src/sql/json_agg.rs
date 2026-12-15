//! `json_agg` / `jsonb_agg` / `json_object_agg` / `jsonb_object_agg` states.
//!
//! Collecting aggregates: one rendered JSON fragment per non-filtered row,
//! concatenated in input order. Partial states merge by appending in task
//! order — PostgreSQL leaves the element order of an unordered aggregate
//! unspecified, so this is a valid (and deterministic at a fixed thread
//! count) choice; `ORDER BY` inside the aggregate is refused rather than
//! silently producing a different order under parallelism.
//!
//! NULL inputs contribute the JSON `null` literal (PostgreSQL keeps NULLs in
//! `json_agg`); an empty group returns SQL NULL. Memory is charged to the
//! query budget so an aggregate that would build gigabytes fails with the
//! query memory-limit error instead of an OOM.

use std::collections::HashSet;

use crate::error::{Error, Result};

use super::catalog::SymSnapshot;
use super::expr::compare_values;
use super::ext_agg::ExtAggFunc;
use super::json_value::{escape_json_string, sql_to_json};
use super::mem_budget::charge;
use super::plan::{AggregateDef, AggregateOrder};
use super::value::{SqlType, Value};

#[derive(Clone)]
pub(crate) struct JsonAggState {
    func: ExtAggFunc,
    value_ty: SqlType,
    key_ty: SqlType,
    /// `(key, value_fragment, order_keys)`: `key` is `None` for the array
    /// aggregates; `order_keys` carries the inline `ORDER BY` values so the
    /// fragments can be emitted in the requested order at finalize time.
    entries: Vec<(Option<String>, String, Vec<Value>)>,
    /// Inline `ORDER BY` inside the aggregate call (empty = input order).
    order_by: Vec<AggregateOrder>,
    seen: HashSet<String>,
    distinct: bool,
    bytes: u64,
}

impl JsonAggState {
    pub(crate) fn new(func: ExtAggFunc, def: &AggregateDef) -> Self {
        // PostgreSQL's object aggregates are `json_object_agg(key, value)`:
        // the first SQL argument is the key, the second the value.
        let is_object = matches!(func, ExtAggFunc::JsonObjectAgg | ExtAggFunc::JsonbObjectAgg);
        let (value_ty, key_ty) = if is_object {
            (
                def.extra_args.first().map_or(SqlType::Null, |a| a.ty()),
                def.arg.as_ref().map_or(SqlType::Null, |a| a.ty()),
            )
        } else {
            (
                def.arg.as_ref().map_or(SqlType::Null, |a| a.ty()),
                SqlType::Null,
            )
        };
        JsonAggState {
            func,
            value_ty,
            key_ty,
            entries: Vec::new(),
            order_by: def.order_by.clone(),
            seen: HashSet::new(),
            distinct: def.distinct,
            bytes: 0,
        }
    }

    /// Add one row. For `*_object_agg`, `args[0]` is the key and `args[1]` the
    /// value (PostgreSQL's argument order); for the array aggregates
    /// `args[0]` is the value. A value already typed `json`/`jsonb` is inserted
    /// verbatim (canonicalised for jsonb) instead of being quoted as a JSON
    /// string.
    pub(crate) fn update(&mut self, args: &[Option<&Value>], order_vals: &[Value]) -> Result<()> {
        let is_object = matches!(
            self.func,
            ExtAggFunc::JsonObjectAgg | ExtAggFunc::JsonbObjectAgg
        );
        // A FILTER's boolean flag is carried as a trailing planned argument,
        // so a filtered-out row is skipped without confusing a real SQL NULL
        // (which must become a JSON `null`) with an absent row.
        let filter_idx = if is_object { 2 } else { 1 };
        if let Some(flag) = args.get(filter_idx).copied().flatten() {
            if !matches!(flag, Value::Bool(true)) {
                return Ok(());
            }
        }
        let key = if is_object {
            let key_value = args.first().copied().flatten().ok_or_else(|| {
                Error::TypeError(format!("{} requires a key argument", self.func.as_str()))
            })?;
            if key_value.is_null() {
                return Err(Error::TypeError(format!(
                    "null value not allowed as {} object key",
                    self.func.as_str()
                )));
            }
            let key_ty = self.key_ty;
            let text = if key_ty == SqlType::Json || key_ty == SqlType::Jsonb {
                sql_to_json(key_value, key_ty, true)?
            } else {
                key_value.to_text().unwrap_or_default()
            };
            Some(text)
        } else {
            None
        };
        let Some(value) = (if is_object { args.get(1) } else { args.first() })
            .copied()
            .flatten()
        else {
            return Ok(());
        };
        let value_ty = self.value_ty;
        let canonical = matches!(self.func, ExtAggFunc::JsonbAgg | ExtAggFunc::JsonbObjectAgg);
        // Only a value already typed json/jsonb is inserted verbatim; plain
        // text is escaped into a JSON string, exactly like PostgreSQL.
        let fragment = sql_to_json(
            value,
            if canonical {
                SqlType::Jsonb
            } else {
                SqlType::Json
            },
            value_ty == SqlType::Json || value_ty == SqlType::Jsonb,
        )?;
        let dedup_key = match &key {
            Some(k) => format!("{k}\u{0}{fragment}"),
            None => fragment.clone(),
        };
        if self.distinct && !self.seen.insert(dedup_key) {
            return Ok(());
        }
        let added = fragment.len() as u64 + key.as_ref().map_or(0, |k| k.len() as u64) + 64;
        charge(added)?;
        self.bytes = self.bytes.saturating_add(added);
        self.entries.push((key, fragment, order_vals.to_vec()));
        Ok(())
    }

    pub(crate) fn merge(&mut self, other: JsonAggState) -> Result<()> {
        for (key, fragment, order_keys) in other.entries {
            if self.distinct {
                let dedup_key = match &key {
                    Some(k) => format!("{k}\u{0}{fragment}"),
                    None => fragment.clone(),
                };
                if !self.seen.insert(dedup_key) {
                    continue;
                }
            }
            let added = fragment.len() as u64 + key.as_ref().map_or(0, |k| k.len() as u64) + 64;
            charge(added)?;
            self.bytes = self.bytes.saturating_add(added);
            self.entries.push((key, fragment, order_keys));
        }
        Ok(())
    }

    /// Sort collected entries by the aggregate's inline ORDER BY keys.
    /// Mirrors `exec::sort_collected`: NULL placement is independent of the
    /// ASC/DESC direction, defaulting to NULLS LAST for ASC and NULLS FIRST
    /// for DESC.
    fn sort_entries(
        &self,
        entries: &mut [(Option<String>, String, Vec<Value>)],
        dict: &SymSnapshot,
    ) {
        if self.order_by.is_empty() {
            return;
        }
        entries.sort_by(|a, b| {
            for (k, o) in self.order_by.iter().enumerate() {
                let av = a.2.get(k).unwrap_or(&Value::Null);
                let bv = b.2.get(k).unwrap_or(&Value::Null);
                if av.is_null() != bv.is_null() {
                    let nulls_first = o.nulls_first.unwrap_or(o.desc);
                    let ord = if av.is_null() {
                        if nulls_first {
                            std::cmp::Ordering::Less
                        } else {
                            std::cmp::Ordering::Greater
                        }
                    } else if nulls_first {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    };
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                } else {
                    let mut ord = compare_values(av, bv, dict);
                    if o.desc {
                        ord = ord.reverse();
                    }
                    if ord != std::cmp::Ordering::Equal {
                        return ord;
                    }
                }
            }
            std::cmp::Ordering::Equal
        });
    }

    pub(crate) fn finalize(&self, dict: &SymSnapshot) -> Result<Value> {
        let mut sorted = self.entries.clone();
        self.sort_entries(&mut sorted, dict);
        let entries = &sorted;
        if self.entries.is_empty() {
            return Ok(Value::Null);
        }
        let is_object = matches!(
            self.func,
            ExtAggFunc::JsonObjectAgg | ExtAggFunc::JsonbObjectAgg
        );
        let canonical = matches!(self.func, ExtAggFunc::JsonbAgg | ExtAggFunc::JsonbObjectAgg);
        let mut out = String::new();
        if is_object {
            out.push_str(if canonical { "{" } else { "{ " });
            let mut members: Vec<(String, String)> = entries
                .iter()
                .map(|(k, v, _)| (k.clone().unwrap_or_default(), v.clone()))
                .collect();
            if canonical {
                // jsonb collapses duplicate keys (last wins) and sorts by
                // (length, bytes).
                let mut unique: Vec<(String, String)> = Vec::new();
                for (k, v) in members {
                    if let Some(existing) = unique.iter_mut().find(|(ek, _)| *ek == k) {
                        existing.1 = v;
                    } else {
                        unique.push((k, v));
                    }
                }
                members = unique;
                members.sort_by(|a, b| {
                    a.0.len()
                        .cmp(&b.0.len())
                        .then_with(|| a.0.as_bytes().cmp(b.0.as_bytes()))
                });
            }
            for (i, (key, fragment)) in members.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                escape_json_string(key, &mut out);
                if canonical {
                    out.push_str(": ");
                } else {
                    out.push_str(" : ");
                }
                out.push_str(fragment);
            }
            out.push_str(if canonical { "}" } else { " }" });
        } else {
            out.push('[');
            for (i, (_, fragment, _)) in entries.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                out.push_str(fragment);
            }
            out.push(']');
        }
        Ok(Value::Text(out))
    }
}
