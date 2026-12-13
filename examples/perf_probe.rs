use esuyo_tsdb::*;
use std::time::Instant;
fn main() {
    let rows: usize = std::env::args()
        .nth(1)
        .map(|s| s.parse().unwrap())
        .unwrap_or(20_000_000);
    let dir = std::env::temp_dir().join(format!("perfprobe_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    {
        let db = Database::open(&dir).unwrap();
        let mut t = db
            .create_table(
                "trades",
                vec![
                    ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                    ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                    ColumnDef::new("px", ColumnType::Float).unwrap(),
                    ColumnDef::new("qty", ColumnType::Long).unwrap(),
                ],
            )
            .unwrap();
        let syms: Vec<u32> = (0..1000)
            .map(|i| db.intern_symbol(&format!("S{i:04}")).unwrap())
            .collect();
        let day = Date::new(2026, 12, 11).unwrap();
        let base: i64 = 1_796_947_200_000_000_000;
        let mut x: u64 = 88172645463325252;
        let chunk = 1_000_000;
        for c in 0..rows / chunk {
            let mut ts = Vec::with_capacity(chunk);
            let mut sy = Vec::with_capacity(chunk);
            let mut px = Vec::with_capacity(chunk);
            let mut q = Vec::with_capacity(chunk);
            for i in 0..chunk {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                ts.push(base + ((c * chunk + i) as i64) * 1000);
                sy.push(syms[(x % 1000) as usize]);
                px.push((x % 100000) as f64 / 100.0);
                q.push((x % 1000) as i64);
            }
            t.append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(ts),
                    ColumnData::Symbol(sy),
                    ColumnData::Float(px),
                    ColumnData::Long(q),
                ]),
            )
            .unwrap();
        }
        t.flush().unwrap();
        db.flush().unwrap();
    }
    let e = Engine::open(&dir).unwrap();
    for sql in [
        "SELECT sum(px) FROM trades",
        "SELECT avg(px), count(*) FROM trades",
        "SELECT count(*) FROM trades WHERE sym = 'S0042'",
        "SELECT sum(qty) FROM trades WHERE px > 500",
        "SELECT sym, sum(px), count(*) FROM trades GROUP BY sym",
        "SELECT qty, count(*) FROM trades GROUP BY qty",
    ] {
        let t0 = Instant::now();
        let r = e.execute(sql).unwrap();
        let dt = t0.elapsed().as_secs_f64();
        let _ = r;
        println!(
            "{:>8.1} ms  {:>7.1} Mrows/s  {sql}",
            dt * 1e3,
            rows as f64 / dt / 1e6
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}
