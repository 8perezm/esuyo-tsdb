//! Randomised differential SQL correctness harness.
//!
//! For each deterministic seed this file generates small random
//! `trades`/`quotes` tables (multiple day partitions with a gap day,
//! symbols missing from some partitions, NULL symbols/prices/quantities,
//! NaN prices, duplicate timestamps, an unsealed tail after sealing on
//! the clustered layouts) and runs randomised queries on four layouts:
//! in-memory plain, on-disk plain, in-memory clustered+sealed+tail and
//! on-disk clustered+sealed+tail.  Every answer is compared against a
//! small independent reference implementation below (written from
//! PostgreSQL semantics / the documented time-series extensions, not
//! by calling the engine).
//!
//! Tie-breaking rule used by the reference where SQL leaves it open:
//! rows carry a unique `id` assigned in insertion order.  Within one
//! day partition the sealed (parted) storage order is
//! `(sym, ts, old_pos)` and the tail keeps insertion order, so among
//! rows tied on `(ts)` inside one symbol the last-stored row is the
//! last-inserted row of that partition -- i.e. the largest `id`.
//! Queries whose result would depend on cross-symbol storage order
//! under a tie (e.g. an unpartitioned `ORDER BY ts` window) are given
//! a total order (an explicit `id` tiebreak, or `PARTITION BY sym`
//! which confines ties to one symbol slice) so the expected answer is
//! layout independent.
//!
//! Float comparison: generated prices are exact halves and counts are
//! small, so sums are exact; averages are compared with a tight
//! tolerance.  Long/Float cross-comparison is numeric only.
//!
//! On failure the panic prints the seed, case, layout, query, expected
//! and actual rows, and a dump of the first failing datasets.

use std::cmp::Ordering;

use std::collections::BTreeMap;

use esuyo_tsdb::{Decimal, Engine, QueryResult, Value};
mod aggs;
mod cases;
mod gen;
mod sample_fill;
mod templates;
mod window;
use self::aggs::filter_rows;
use self::aggs::group_agg_rows;
use self::aggs::row_trade;
use self::aggs::template_global_agg;
use self::aggs::template_groupby;
use self::aggs::template_where_order;
use self::aggs::text_of;
use self::aggs::where_sql;
use self::aggs::Aggs;
use self::aggs::CmpVal;
use self::aggs::Pred;
use self::aggs::Query;
use self::gen::build_engine;
use self::gen::civil_from_days;
use self::gen::cmp_opt;
use self::gen::cmp_px;
use self::gen::day_start;
use self::gen::days_from_civil;
use self::gen::exec_ok;
use self::gen::fmt_ts;
use self::gen::gen_dataset;
use self::gen::run_query;
use self::gen::v_opt_f64;
use self::gen::v_opt_long;
use self::gen::v_sym;
use self::gen::Dataset;
use self::gen::Layout;
use self::gen::Px;
use self::gen::Rng;
use self::gen::Row;
use self::gen::NS_DAY;
use self::gen::NS_SEC;
use self::sample_fill::keys_eq;
use self::sample_fill::template_asof;
use self::sample_fill::template_latest;
use self::sample_fill::template_sample;
use self::sample_fill::template_sample_fill;
use self::sample_fill::JoinKeyedRow;
use self::sample_fill::SymQtyGroups;
use self::templates::fmt_rows;
use self::templates::queries_for;
use self::templates::rows_eq;
use self::templates::sort_rows_for_compare;
use self::templates::values_eq;
use self::templates::Failure;
use self::window::template_groupby_ext;
use self::window::template_order_limit;
use self::window::template_topk_single;
use self::window::template_window_rank_lag;
use self::window::template_window_rows;
