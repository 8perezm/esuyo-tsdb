#[path = "compensated.rs"]
mod compensated;
use compensated::CompensatedSum;
use std::time::Instant;

fn ns(t: std::time::Duration, n: usize) -> f64 {
    t.as_secs_f64() * 1e9 / n as f64
}

fn main() {
    let n = 5_000_000usize;
    let xs: Vec<f64> = (0..n).map(|i| (i % 1000) as f64 + 0.123).collect();
    let t = Instant::now();
    let mut s = 0.0f64;
    for &x in &xs { s += x; }
    println!("plain_add      {:.3} ns/elem  result={}", ns(t.elapsed(), n), std::hint::black_box(s));

    let t = Instant::now();
    let mut a = CompensatedSum::default();
    for &x in &xs { a.push_finite(x); }
    println!("push_finite    {:.3} ns/elem  result={}", ns(t.elapsed(), n), std::hint::black_box(a.total()));

    let t = Instant::now();
    let mut a = CompensatedSum::default();
    for &x in &xs { a.push(x); }
    println!("push_masked    {:.3} ns/elem  result={}", ns(t.elapsed(), n), std::hint::black_box(a.total()));

    let w = 10usize;
    let t = Instant::now();
    let mut a = CompensatedSum::default();
    for i in 0..n {
        a.push(xs[i]);
        if i >= w { a.remove(xs[i - w]); }
        std::hint::black_box(a.total());
    }
    println!("slide_comp     {:.3} ns/elem", ns(t.elapsed(), n));

    let t = Instant::now();
    let mut s = 0.0f64;
    for i in 0..n {
        s += xs[i];
        if i >= w { s -= xs[i - w]; }
        std::hint::black_box(s);
    }
    println!("slide_plain    {:.3} ns/elem", ns(t.elapsed(), n));

    // num_f64 per element with escaped-NaN test (what the window kernel does)
    let t = Instant::now();
    let mut c = 0u64;
    for &x in &xs {
        let bits = x.to_bits();
        if bits & 0x7ff8_0000_0000_0000 != 0x7ff8_0000_0000_0000 { c += 1; }
        std::hint::black_box(c);
    }
    println!("nan_mask_test  {:.3} ns/elem  count={}", ns(t.elapsed(), n), std::hint::black_box(c));
}
