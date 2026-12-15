//! Clustered disk partitions: extension aggregates over reversed insert
//! order and more than one daily partition. (A separate clustered-DELETE
//! visibility quirk in the storage layer is out of scope here; this case
//! deliberately keeps all rows live.)
use esuyo_tsdb::{Engine, QueryResult};

fn rows(e: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match e.execute(sql).unwrap() {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        o => panic!("expected rows, got {o:?}"),
    }
}

#[derive(Clone, Copy)]
struct Sample {
    ts: &'static str,
    sym: &'static str,
    v: Option<i64>,
    k: Option<i64>,
    px: Option<f64>,
}

const DATA: [Sample; 12] = [
    Sample {
        ts: "2026-01-01 09:00:00",
        sym: "AAA",
        v: Some(11),
        k: Some(2),
        px: Some(101.0),
    },
    Sample {
        ts: "2026-01-01 10:00:00",
        sym: "BBB",
        v: Some(21),
        k: None,
        px: None,
    },
    Sample {
        ts: "2026-01-01 11:00:00",
        sym: "AAA",
        v: None,
        k: Some(4),
        px: Some(103.0),
    },
    Sample {
        ts: "2026-01-02 09:00:00",
        sym: "BBB",
        v: Some(41),
        k: Some(1),
        px: Some(104.0),
    },
    Sample {
        ts: "2026-01-02 10:00:00",
        sym: "AAA",
        v: Some(51),
        k: Some(3),
        px: Some(105.0),
    },
    Sample {
        ts: "2026-01-02 11:00:00",
        sym: "BBB",
        v: Some(61),
        k: None,
        px: Some(106.0),
    },
    Sample {
        ts: "2026-01-03 09:00:00",
        sym: "AAA",
        v: Some(71),
        k: Some(2),
        px: Some(107.0),
    },
    Sample {
        ts: "2026-01-03 10:00:00",
        sym: "BBB",
        v: None,
        k: Some(0),
        px: Some(108.0),
    },
    Sample {
        ts: "2026-01-03 11:00:00",
        sym: "AAA",
        v: Some(91),
        k: Some(1),
        px: Some(109.0),
    },
    Sample {
        ts: "2026-01-04 09:00:00",
        sym: "BBB",
        v: Some(101),
        k: Some(3),
        px: None,
    },
    Sample {
        ts: "2026-01-04 10:00:00",
        sym: "AAA",
        v: Some(111),
        k: None,
        px: Some(111.0),
    },
    Sample {
        ts: "2026-01-04 11:00:00",
        sym: "BBB",
        v: Some(121),
        k: Some(4),
        px: Some(112.0),
    },
];

#[test]
fn ext_clustered_disk_reversed_inserts() {
    let dir = tempfile::tempdir().unwrap();
    let e = Engine::open(dir.path()).unwrap();
    e.execute(
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, v LONG, k LONG, px DOUBLE) \
         CLUSTER BY (sym)",
    )
    .unwrap();
    let mut order: Vec<usize> = (0..DATA.len()).collect();
    order.reverse();
    for chunk in order.chunks(5) {
        let values: Vec<String> = chunk
            .iter()
            .map(|&i| {
                let r = DATA[i];
                let val = |x: Option<String>| x.unwrap_or_else(|| "NULL".into());
                format!(
                    "('{}', '{}', {}, {}, {})",
                    r.ts,
                    r.sym,
                    val(r.v.map(|x| x.to_string())),
                    val(r.k.map(|x| x.to_string())),
                    val(r.px.map(|x| x.to_string())),
                )
            })
            .collect();
        e.execute(&format!("INSERT INTO t VALUES {}", values.join(", ")))
            .unwrap();
    }

    let vs: Vec<i64> = DATA.iter().filter_map(|r| r.v).collect();
    let mut product = 1i128;
    for v in &vs {
        product *= *v as i128;
    }
    let got = rows(
        &e,
        "SELECT count_if(v > 0), product(v), bit_and(v), bit_or(v), mode(k) FROM t",
    );
    let mut bits_and = -1i64;
    let mut bits_or = 0i64;
    for v in &vs {
        bits_and &= *v;
        bits_or |= *v;
    }
    let ps = product.to_string();
    let as_ = bits_and.to_string();
    let os = bits_or.to_string();
    assert_eq!(
        got[0][0].as_deref(),
        Some("10"),
        "count_if on clustered disk"
    );
    assert_eq!(
        got[0][1].as_deref(),
        Some(ps.as_str()),
        "exact product on clustered disk"
    );
    assert_eq!(got[0][2].as_deref(), Some(as_.as_str()));
    assert_eq!(got[0][3].as_deref(), Some(os.as_str()));
    // Most frequent k: 1, 2, 3, 4 each appear twice; the smallest wins.
    assert_eq!(got[0][4].as_deref(), Some("1"), "deterministic mode tie");
}
