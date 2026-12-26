use super::*;

pub(super) struct Aggs {
    pub(super) n: usize,
    pub(super) px_vals: Vec<f64>,
    qty_vals: Vec<i64>,
}

impl Aggs {
    pub(super) fn of(rows: &[&Row]) -> Self {
        let mut a = Aggs {
            n: rows.len(),
            px_vals: Vec::new(),
            qty_vals: Vec::new(),
        };
        for r in rows {
            if let Some(v) = r.px.opt() {
                a.px_vals.push(v);
            }
            if let Some(q) = r.qty {
                a.qty_vals.push(q);
            }
        }
        a
    }
    pub(super) fn count_star(&self) -> Value {
        Value::Long(self.n as i64)
    }
    pub(super) fn count_px(&self) -> Value {
        Value::Long(self.px_vals.len() as i64)
    }
    fn count_qty(&self) -> Value {
        Value::Long(self.qty_vals.len() as i64)
    }
    pub(super) fn sum_px(&self) -> Value {
        v_opt_f64(self.px_vals.iter().copied().reduce(|a, b| a + b))
    }
    pub(super) fn avg_px(&self) -> Value {
        if self.px_vals.is_empty() {
            Value::Null
        } else {
            Value::Float(self.px_vals.iter().sum::<f64>() / self.px_vals.len() as f64)
        }
    }
    pub(super) fn sum_qty(&self) -> Value {
        // sum(bigint) is exact numeric (design §11.4).
        if self.qty_vals.is_empty() {
            Value::Null
        } else {
            Value::Numeric(Decimal::from_i128(
                self.qty_vals.iter().map(|q| i128::from(*q)).sum(),
            ))
        }
    }
    fn avg_qty(&self) -> Value {
        // avg(bigint) is exact numeric division (design §11.4).
        if self.qty_vals.is_empty() {
            Value::Null
        } else {
            Value::Numeric(
                Decimal::from_i128(self.qty_vals.iter().map(|q| i128::from(*q)).sum())
                    .div(&Decimal::from_i64(self.qty_vals.len() as i64))
                    .expect("avg division by count"),
            )
        }
    }
    pub(super) fn min_px(&self) -> Value {
        v_opt_f64(self.px_vals.iter().copied().reduce(f64::min))
    }
    pub(super) fn max_px(&self) -> Value {
        v_opt_f64(self.px_vals.iter().copied().reduce(f64::max))
    }
    fn min_qty(&self) -> Value {
        v_opt_long(self.qty_vals.iter().copied().min())
    }
    fn max_qty(&self) -> Value {
        v_opt_long(self.qty_vals.iter().copied().max())
    }
}

// /// Three-valued predicate over a row (None = UNKNOWN).
#[derive(Clone, Debug)]
pub(super) enum Pred {
    SymEq(String),
    SymIn(Vec<String>),
    SymIsNull,
    SymIsNotNull,
    PxGt(f64),
    PxIsNull,
    PxIsNotNull,
    QtyIsNull,
    QtyGe(i64),
    TsGe(i64),
    TsLt(i64),
    TsBetween(i64, i64),
    SymNe(String),
    SymNotIn(Vec<String>),
    TsNe(i64),
    PxBetween(f64, f64),
    QtyIn(Vec<i64>),
    And(Vec<Pred>),
    Or(Vec<Pred>),
    Not(Box<Pred>),
}

impl Pred {
    fn eval(&self, r: &Row) -> Option<bool> {
        match self {
            Pred::SymEq(s) => r.sym.as_ref().map(|x| x == s),
            Pred::SymIn(list) => r.sym.as_ref().map(|x| list.iter().any(|s| s == x)),
            Pred::SymIsNull => Some(r.sym.is_none()),
            Pred::SymIsNotNull => Some(r.sym.is_some()),
            Pred::PxGt(t) => r.px.opt().map(|v| v > *t),
            Pred::PxIsNull => Some(r.px.opt().is_none()),
            Pred::PxIsNotNull => Some(r.px.opt().is_some()),
            Pred::QtyIsNull => Some(r.qty.is_none()),
            Pred::QtyGe(t) => r.qty.map(|q| q >= *t),
            Pred::TsGe(t) => Some(r.ts >= *t),
            Pred::TsLt(t) => Some(r.ts < *t),
            Pred::TsBetween(lo, hi) => Some(r.ts >= *lo && r.ts <= *hi),
            Pred::SymNe(s) => r.sym.as_ref().map(|x| x != s),
            Pred::SymNotIn(list) => r.sym.as_ref().map(|x| !list.iter().any(|s| s == x)),
            Pred::TsNe(t) => Some(r.ts != *t),
            Pred::PxBetween(lo, hi) => r.px.opt().map(|v| v >= *lo && v <= *hi),
            Pred::QtyIn(list) => r.qty.map(|q| list.contains(&q)),
            Pred::And(ps) => {
                let mut saw_unknown = false;
                for p in ps {
                    match p.eval(r) {
                        Some(false) => return Some(false),
                        Some(true) => {}
                        None => saw_unknown = true,
                    }
                }
                if saw_unknown {
                    None
                } else {
                    Some(true)
                }
            }
            Pred::Or(ps) => {
                let mut saw_unknown = false;
                for p in ps {
                    match p.eval(r) {
                        Some(true) => return Some(true),
                        Some(false) => {}
                        None => saw_unknown = true,
                    }
                }
                if saw_unknown {
                    None
                } else {
                    Some(false)
                }
            }
            Pred::Not(p) => p.eval(r).map(|b| !b),
        }
    }
    fn keeps(&self, r: &Row) -> bool {
        self.eval(r) == Some(true)
    }
    pub(super) fn sql(&self) -> String {
        match self {
            Pred::SymEq(s) => format!("sym = '{s}'"),
            Pred::SymIn(list) => {
                let items: Vec<String> = list.iter().map(|s| format!("'{s}'")).collect();
                format!("sym IN ({})", items.join(", "))
            }
            Pred::SymIsNull => "sym IS NULL".to_string(),
            Pred::SymIsNotNull => "sym IS NOT NULL".to_string(),
            Pred::PxGt(t) => format!("px > {t:.1}"),
            Pred::PxIsNull => "px IS NULL".to_string(),
            Pred::PxIsNotNull => "px IS NOT NULL".to_string(),
            Pred::QtyIsNull => "qty IS NULL".to_string(),
            Pred::QtyGe(t) => format!("qty >= {t}"),
            Pred::TsGe(t) => format!("ts >= '{}'", fmt_ts(*t)),
            Pred::TsLt(t) => format!("ts < '{}'", fmt_ts(*t)),
            Pred::TsBetween(lo, hi) => {
                format!("ts BETWEEN '{}' AND '{}'", fmt_ts(*lo), fmt_ts(*hi))
            }
            Pred::SymNe(s) => format!("sym <> '{s}'"),
            Pred::SymNotIn(list) => {
                let items: Vec<String> = list.iter().map(|s| format!("'{s}'")).collect();
                format!("sym NOT IN ({})", items.join(", "))
            }
            Pred::TsNe(t) => format!("ts <> '{}'", fmt_ts(*t)),
            Pred::PxBetween(lo, hi) => format!("px BETWEEN {lo:.1} AND {hi:.1}"),
            Pred::QtyIn(list) => {
                let items: Vec<String> = list.iter().map(i64::to_string).collect();
                format!("qty IN ({})", items.join(", "))
            }
            Pred::And(ps) => ps.iter().map(Pred::sql).collect::<Vec<_>>().join(" AND "),
            Pred::Or(ps) => format!(
                "({})",
                ps.iter().map(Pred::sql).collect::<Vec<_>>().join(" OR ")
            ),
            Pred::Not(p) => format!("NOT ({})", p.sql()),
        }
    }
}

pub(super) fn filter_rows<'a>(rows: &'a [Row], pred: &Option<Pred>) -> Vec<&'a Row> {
    match pred {
        None => rows.iter().collect(),
        Some(p) => rows.iter().filter(|r| p.keeps(r)).collect(),
    }
}

pub(super) fn where_sql(pred: &Option<Pred>) -> String {
    match pred {
        None => String::new(),
        Some(p) => format!(" WHERE {}", p.sql()),
    }
}

// ---------------------------------------------------------------------
// Query templates
// ---------------------------------------------------------------------

pub(super) struct Query {
    pub(super) name: String,
    pub(super) sql: String,
    pub(super) expected: Vec<Vec<Value>>,
    /// Compare as a multiset (unordered SQL).
    pub(super) unordered: bool,
}

pub(super) fn row_trade(r: &Row) -> Vec<Value> {
    vec![
        Value::Timestamp(r.ts),
        v_sym(&r.sym),
        v_opt_f64(r.px.opt()),
        v_opt_long(r.qty),
        Value::Long(r.id),
    ]
}

fn sort_by_ts_sym_id(rows: &mut [Vec<Value>]) {
    rows.sort_by(|a, b| {
        let ord = a[0].cmp_value(&b[0]);
        if ord != Ordering::Equal {
            return ord;
        }
        let ord = cmp_opt(&text_of(&a[1]), &text_of(&b[1]), false);
        if ord != Ordering::Equal {
            return ord;
        }
        a[4].cmp_value(&b[4])
    });
}

pub(super) fn text_of(v: &Value) -> Option<String> {
    match v {
        Value::Text(s) => Some(s.clone()),
        _ => None,
    }
}

pub(super) trait CmpVal {
    fn cmp_value(&self, other: &Value) -> Ordering;
}

impl CmpVal for Value {
    fn cmp_value(&self, other: &Value) -> Ordering {
        match (self, other) {
            (Value::Timestamp(a), Value::Timestamp(b)) => a.cmp(b),
            (Value::Long(a), Value::Long(b)) => a.cmp(b),
            (Value::Float(a), Value::Float(b)) => a.partial_cmp(b).unwrap_or(Ordering::Equal),
            (Value::Long(a), Value::Float(b)) => {
                (*a as f64).partial_cmp(b).unwrap_or(Ordering::Equal)
            }
            (Value::Float(a), Value::Long(b)) => {
                a.partial_cmp(&(*b as f64)).unwrap_or(Ordering::Equal)
            }
            (Value::Text(a), Value::Text(b)) => a.cmp(b),
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Null, _) => Ordering::Greater,
            (_, Value::Null) => Ordering::Less,
            _ => Ordering::Equal,
        }
    }
}

pub(super) fn group_agg_rows(
    groups: &BTreeMap<Option<String>, Vec<&Row>>,
) -> Vec<(Option<String>, Aggs)> {
    let mut keys: Vec<Option<String>> = groups.keys().cloned().collect();
    keys.sort_by(|a, b| cmp_opt(a, b, false));
    keys.iter()
        .map(|k| (k.clone(), Aggs::of(&groups[k].to_vec())))
        .collect()
}

pub(super) fn template_groupby(ds: &Dataset, rng: &mut Rng) -> Query {
    let pred: Option<Pred> = match rng.below(5) {
        0 => None,
        1 => Some(Pred::SymEq("AAA".to_string())),
        2 => Some(Pred::PxGt(*rng.pick(&[15.0, 50.0, 100.0]))),
        3 => Some(Pred::TsBetween(day_start(0), day_start(2))),
        _ => Some(Pred::SymIn(vec!["AAA".to_string(), "CCC".to_string()])),
    };
    let having = rng.chance(30);
    let filtered = filter_rows(&ds.trades, &pred);
    let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
    for r in &filtered {
        groups.entry(r.sym.clone()).or_default().push(r);
    }
    let mut expected: Vec<Vec<Value>> = Vec::new();
    for (sym, aggs) in group_agg_rows(&groups) {
        if having && aggs.n <= 2 {
            continue;
        }
        expected.push(vec![
            v_sym(&sym),
            aggs.count_star(),
            aggs.count_px(),
            aggs.count_qty(),
            aggs.sum_qty(),
            aggs.sum_px(),
            aggs.avg_px(),
            aggs.avg_qty(),
            aggs.min_px(),
            aggs.max_px(),
            aggs.min_qty(),
            aggs.max_qty(),
        ]);
    }
    let sql = format!(
        "SELECT sym, count(*), count(px), count(qty), sum(qty), sum(px), \
         avg(px), avg(qty), min(px), max(px), min(qty), max(qty) \
         FROM trades{} GROUP BY sym{}{} ORDER BY sym",
        where_sql(&pred),
        if having { " HAVING count(*) > 2" } else { "" },
        ""
    );
    // ORDER BY sym is total over groups.
    Query {
        name: "groupby".to_string(),
        sql,
        expected,
        unordered: false,
    }
}

pub(super) fn template_global_agg(ds: &Dataset, rng: &mut Rng) -> Query {
    let pred = match rng.below(4) {
        0 => Pred::SymEq("ZZZ".to_string()),
        1 => Pred::PxGt(9999.0),
        // The gap day (offset 2) has no trades partition in most cases.
        2 => Pred::TsBetween(day_start(2), day_start(3) - NS_SEC),
        _ => Pred::And(vec![Pred::TsGe(day_start(0)), Pred::TsLt(day_start(4))]),
    };
    let filtered = filter_rows(&ds.trades, &Some(pred.clone()));
    let aggs = Aggs::of(&filtered);
    let expected = vec![vec![
        aggs.count_star(),
        aggs.count_px(),
        aggs.count_qty(),
        aggs.sum_px(),
        aggs.avg_px(),
        aggs.min_px(),
        aggs.max_px(),
        aggs.sum_qty(),
        aggs.avg_qty(),
        aggs.min_qty(),
        aggs.max_qty(),
    ]];
    let sql = format!(
        "SELECT count(*), count(px), count(qty), sum(px), avg(px), min(px), \
         max(px), sum(qty), avg(qty), min(qty), max(qty) FROM trades WHERE {}",
        pred.sql()
    );
    Query {
        name: "global_agg_empty".to_string(),
        sql,
        expected,
        unordered: false,
    }
}

pub(super) fn template_where_order(ds: &Dataset, rng: &mut Rng) -> Query {
    let pred = match rng.below(11) {
        0 => Pred::And(vec![
            Pred::SymIn(vec![
                "AAA".to_string(),
                "DDD".to_string(),
                "ZZZ".to_string(),
            ]),
            Pred::TsBetween(day_start(0) + 3600 * NS_SEC, day_start(2) - NS_SEC),
        ]),
        1 => Pred::Or(vec![Pred::SymEq("BBB".to_string()), Pred::PxGt(100.0)]),
        2 => Pred::And(vec![Pred::PxIsNull, Pred::TsGe(day_start(1))]),
        3 => Pred::And(vec![Pred::SymIsNotNull, Pred::QtyGe(5)]),
        4 => Pred::Not(Box::new(Pred::PxGt(20.0))),
        5 => Pred::And(vec![Pred::SymIsNull, Pred::QtyIsNull]),
        6 => Pred::And(vec![Pred::PxIsNotNull, Pred::QtyGe(2)]),
        7 => Pred::And(vec![
            Pred::SymNe("AAA".to_string()),
            Pred::PxBetween(15.0, 120.0),
        ]),
        8 => Pred::And(vec![
            Pred::SymNotIn(vec!["AAA".to_string(), "BBB".to_string()]),
            Pred::QtyIn(vec![1, 3, 7]),
        ]),
        9 => Pred::Or(vec![
            Pred::TsLt(day_start(0) + 3600 * NS_SEC),
            Pred::TsGe(day_start(2)),
        ]),
        _ => Pred::And(vec![
            Pred::TsNe(day_start(0)),
            Pred::SymEq("CCC".to_string()),
        ]),
    };
    let mut expected: Vec<Vec<Value>> = filter_rows(&ds.trades, &Some(pred.clone()))
        .iter()
        .map(|r| row_trade(r))
        .collect();
    sort_by_ts_sym_id(&mut expected);
    let sql = format!(
        "SELECT ts, sym, px, qty, id FROM trades WHERE {} ORDER BY ts, sym, id",
        pred.sql()
    );
    Query {
        name: "where_order".to_string(),
        sql,
        expected,
        unordered: false,
    }
}
