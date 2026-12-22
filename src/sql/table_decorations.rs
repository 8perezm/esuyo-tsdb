//! Shared guard for FROM-clause decorations a rewrite or the planner
//! would silently drop (issues #298/#300/#301).
//!
//! Every site that rewrites or replaces a `TableFactor` (the TVF and
//! `pg_compat` stub conversions to derived tables, and the planner's
//! `plan_table_factor`) calls [`refuse_dropped_table_decorations`]
//! before dropping anything: a decoration that is neither honoured by
//! the rewrite nor by the planner is refused loudly (0A000) instead of
//! returning wrong rows.
//!
//! Honoured decorations pass: `TABLESAMPLE` on a plain table (the
//! planner samples it), `WITH ORDINALITY` on `generate_series` /
//! `unnest` (the TVF rewrite emits the ordinality column), and `ONLY`
//! with no parenthesised form — this engine has no table inheritance,
//! so `ONLY t` is exactly `t` for user and catalog tables alike
//! (PostgreSQL semantics with no children). The `t *` "include
//! descendants" marker is still refused: it explicitly asks for
//! inheritance behaviour this engine does not have.

use sqlparser::ast as sast;

use crate::error::{Error, Result};

fn unsupported(msg: impl Into<String>) -> Result<()> {
    Err(Error::Unsupported(msg.into()))
}

/// Last component of an object name, lowercased (`pg_catalog.foo` ->
/// `foo`); empty when the last part is not an identifier.
fn last_name_lower(name: &sast::ObjectName) -> String {
    match name.0.last() {
        Some(sast::ObjectNamePart::Identifier(id)) => id.value.to_ascii_lowercase(),
        _ => String::new(),
    }
}

/// Refuse every decoration on `factor` that the calling rewrite or
/// the planner would drop. See the module docs for what passes.
pub(crate) fn refuse_dropped_table_decorations(factor: &sast::TableFactor) -> Result<()> {
    match factor {
        sast::TableFactor::Table {
            name,
            alias: _,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_directives,
            inheritance,
        } => {
            // `ONLY t` is a no-op (no inheritance); `t *` asks for
            // descendants this engine does not have.
            if matches!(
                inheritance,
                Some(sast::TableInheritance::IncludeDescendants)
            ) {
                return unsupported("FROM ONLY (*) / inheritance markers are not supported yet");
            }
            if !with_hints.is_empty() {
                return unsupported("table hints (WITH (...)) in FROM are not supported yet");
            }
            if let Some(version) = version {
                return unsupported(format!(
                    "table version ({version}) in FROM is not supported yet"
                ));
            }
            if !partitions.is_empty() {
                return unsupported(
                    "partition selection (PARTITION (...)) in FROM is not supported yet",
                );
            }
            if json_path.is_some() {
                return unsupported("PartiQL json_path in FROM is not supported yet");
            }
            if !index_directives.is_empty() {
                return unsupported("index hints in FROM are not supported yet");
            }
            // WITH ORDINALITY passes only where the TVF rewrite honours
            // it (`generate_series`/`unnest` in args form); everywhere
            // else it would be dropped.
            if *with_ordinality
                && !(args.is_some()
                    && matches!(last_name_lower(name).as_str(), "generate_series" | "unnest"))
            {
                return unsupported(
                    "WITH ORDINALITY in FROM is only supported on generate_series/unnest table functions",
                );
            }
            // TABLESAMPLE passes on a plain table (the planner applies
            // it); on a table function every path to the planner here
            // rewrites the factor to a derived table and drops it.
            if args.is_some() && sample.is_some() {
                return unsupported("TABLESAMPLE on a table function in FROM is not supported yet");
            }
            Ok(())
        }
        sast::TableFactor::Function {
            name,
            with_ordinality,
            ..
        } => {
            if *with_ordinality
                && !matches!(last_name_lower(name).as_str(), "generate_series" | "unnest")
            {
                return unsupported(
                    "WITH ORDINALITY in FROM is only supported on generate_series/unnest table functions",
                );
            }
            Ok(())
        }
        sast::TableFactor::UNNEST {
            with_offset,
            with_offset_alias,
            ..
        } => {
            if *with_offset || with_offset_alias.is_some() {
                return unsupported("UNNEST WITH OFFSET in FROM is not supported yet");
            }
            Ok(())
        }
        // A derived factor's only droppable decoration is its sample;
        // the planner refuses it as a parse error (42601), so the
        // guard keeps that class for rewrite sites that replace the
        // factor (e.g. LATERAL decorrelation).
        sast::TableFactor::Derived { sample, .. } => {
            if sample.is_some() {
                return Err(Error::Parse(
                    "syntax error at or near \"TABLESAMPLE\"".to_string(),
                ));
            }
            Ok(())
        }
        _ => Ok(()),
    }
}
