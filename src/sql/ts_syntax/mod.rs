//! Pre-parser for time-series SQL extensions (SAMPLE BY, LATEST ON, ASOF-style joins) that
//! `sqlparser` cannot parse:
//!
//! * `SAMPLE BY <interval> [FILL(...)] [ALIGN TO CALENDAR|FIRST OBSERVATION]`
//! * `LATEST ON <ts> [PARTITION BY <col>[, ...]]`
//! * `ASOF JOIN` / `LT JOIN` / `SPLICE JOIN ... [ON (...)]
//!   [TOLERANCE <interval>]`
//! * `WINDOW JOIN ... [ON (...)] [TIME (l, r)] RANGE BETWEEN <bound>
//!   AND <bound> [WJ | WJ1]` (see the WINDOW-JOIN design notes)
//!
//! The SQL text is lexed respectfully — string literals (`''` escapes),
//! quoted identifiers (`""` escapes), `--` line comments and `/* */`
//! block comments are never mistaken for keywords, and parentheses
//! depth plus `SELECT` scopes are tracked so clauses are found per
//! SELECT scope (including inside subqueries, CTE bodies and derived
//! tables). Extracted clauses are removed from the text handed to
//! `sqlparser` (ASOF/LT joins are rewritten to the
//! `ASOF JOIN ... MATCH_CONDITION (...)` form sqlparser understands)
//! and carried to the planner in a [`TsCursor`], keyed by SELECT
//! scope (scope ids assigned in textual `SELECT`-token order; the
//! planner maps AST `Select` nodes to the same ids by preorder
//! traversal), so clause consumption does not depend on the order in
//! which the planner happens to visit subqueries. Unknown or
//! misplaced uses yield a clear
//! [`crate::Error::Unsupported`]/parse error — never a panic (the lexer
//! is total over arbitrary byte strings, including truncations).

use std::collections::HashMap;

use std::sync::{Arc, Mutex};

use crate::error::{Error, Result};

use super::value::{days_from_civil, parse_timestamp_ns, split_ns_pub, Value, NS_PER_DAY};
mod cursor;
mod extracts;
mod interval;
mod lexer;
mod preparse;
mod rewrite;
mod scan;
mod specs;
#[cfg(test)]
mod tests;
pub use self::cursor::lock_cursor;
pub use self::cursor::SharedTsCursor;
pub use self::cursor::TsCursor;
use self::extracts::extract_custom_alter;
use self::extracts::extract_insert_alias;
use self::extracts::move_trailing_truncate_if_exists;
use self::extracts::parse_fill;
use self::extracts::relation_end;
use self::extracts::skip_balanced;
use self::extracts::unquote_string_token;
use self::extracts::Edit;
use self::interval::parse_interval;
pub(crate) use self::interval::parse_interval_literal;
use self::interval::parse_offset_ns;
use self::interval::parse_sample_interval;
use self::interval::parse_sample_timestamp;
pub(crate) use self::interval::INTERVAL_IN_MARKER;
use self::lexer::ident_name;
use self::lexer::is_sym;
use self::lexer::is_word;
use self::lexer::lex;
use self::lexer::tok_text;
use self::lexer::Tok;
use self::lexer::TokKind;
pub use self::preparse::preparse;
use self::rewrite::bare_in_wrapped;
use self::rewrite::extract_create_matview;
use self::rewrite::parenthesize_bare_in;
use self::rewrite::rewrite_between_symmetric;
use self::rewrite::rewrite_order_by_using;
use self::scan::scan_asof;
use self::scan::scan_window_join;
pub use self::specs::AlterSpec;
pub use self::specs::AlterSpecAction;
pub use self::specs::AsOfOrWindowSpec;
pub use self::specs::AsofSpec;
pub use self::specs::BackupSpec;
pub use self::specs::CompressSpec;
pub use self::specs::FillSpec;
pub use self::specs::LatestSpec;
pub use self::specs::MatViewCreateSpec;
pub use self::specs::Preparsed;
pub use self::specs::SampleCalendar;
pub use self::specs::SampleSpec;
pub use self::specs::SealSpec;
pub use self::specs::TsExtras;
pub use self::specs::VacuumSpec;
pub use self::specs::WindowJoinSpec;
