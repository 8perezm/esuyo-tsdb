
#[cfg(test)]
mod tz11_microbench {
    use super::*;
    use std::time::Instant;

    fn tstz_def() -> ColumnDef {
        let mut d = ColumnDef::new("ts", ColumnType::Timestamp).expect("def");
        d.typmod = crate::types::TIMESTAMPTZ_TYPMOD;
        d
    }
    fn plain_def() -> ColumnDef {
        ColumnDef::new("ts", ColumnType::Timestamp).expect("def")
    }

    fn median(mut v: Vec<u128>) -> u128 {
        v.sort_unstable();
        v[v.len() / 2]
    }

    fn bench<F: FnMut(i64) -> i64>(name: &str, mut f: F, sink: &mut i64) {
        const N: i64 = 1_000_000;
        let mut times = Vec::new();
        for _ in 0..9 {
            let t0 = Instant::now();
            let mut acc: i64 = 0;
            for i in 0..N {
                acc = acc.wrapping_add(f(i));
            }
            times.push(t0.elapsed().as_nanos() / (N as u128));
            *sink = sink.wrapping_add(acc);
        }
        println!("BENCH {} median_ns_per_iter={}", name, median(times));
    }

    #[test]
    fn tz11_microbench() {
        super::super::tz::set_current_zone("America/New_York").expect("zone");
        let tstz = tstz_def();
        let plain = plain_def();
        let base = parse_timestamp_ns("2024-06-15 12:00:00").expect("parse");
        let mut sink: i64 = 0;
        bench("convert_identity_tstz_varying", |i| {
            convert_temporal_ns(SqlType::TimestampTz, base + i * 1_000_000_000, &tstz)
        }, &mut sink);
        bench("convert_wall_const", |_i| {
            convert_temporal_ns(SqlType::Timestamp, base, &tstz)
        }, &mut sink);
        bench("convert_wall_varying", |i| {
            convert_temporal_ns(SqlType::Timestamp, base + i * 1_000_000_000, &tstz)
        }, &mut sink);
        bench("convert_identity_plain_varying", |i| {
            convert_temporal_ns(SqlType::Timestamp, base + i * 1_000_000_000, &plain)
        }, &mut sink);
        bench("date_of", |i| {
            date_of_timestamp_ns(base + i * 1_000_000_000)
                .map(|d| d.year() as i64 * 372 + d.month() as i64 * 31 + d.day() as i64)
                .unwrap_or(-1)
        }, &mut sink);
        bench("current_zone", |_i| {
            match super::super::tz::current_zone() {
                super::super::tz::Zone::Named(_) => 1,
                super::super::tz::Zone::Fixed(o) => i64::from(o),
                super::super::tz::Zone::Posix(_) => 2,
            }
        }, &mut sink);
        // push_typed benches need owned state; run inline.
        const N: i64 = 1_000_000;
        let push_bench = |name: &str, mode: u8| {
            let mut times = Vec::new();
            let mut col = ColumnData::Timestamp(Vec::with_capacity(N as usize));
            for _ in 0..9 {
                if let ColumnData::Timestamp(v) = &mut col {
                    v.clear();
                }
                let t0 = Instant::now();
                for i in 0..N {
                    let r = match mode {
                        0 => RawScalar::TimestampTz(base + i * 1_000_000_000),
                        _ => RawScalar::Timestamp(base),
                    };
                    push_typed(&mut col, &tstz, &r).expect("push");
                }
                times.push(t0.elapsed().as_nanos() / (N as u128));
            }
            println!("BENCH {} median_ns_per_iter={}", name, median(times));
        };
        push_bench("push_typed_identity_varying", 0);
        push_bench("push_typed_wall_const", 1);
        let mut times = Vec::new();
        let mut v: Vec<i64> = Vec::with_capacity(N as usize);
        for _ in 0..9 {
            v.clear();
            let t0 = Instant::now();
            for i in 0..N {
                v.push(base + i * 1_000_000_000);
            }
            times.push(t0.elapsed().as_nanos() / (N as u128));
        }
        println!("BENCH direct_vec_push median_ns_per_iter={}", median(times));
        println!("BENCH_SINK {}", sink);
    }
}
