//! Raw fsync-latency probe for the Phase 5b group-commit work.
//!
//! Measures, on this machine and filesystem:
//! - write(8 KiB) + `sync_all` per iteration (WAL-append-shaped),
//! - write + `sync_all` + rename (`.repl_state`-persist-shaped),
//! - write only (no sync) as a control.
//!
//! Usage: `cargo run --release --example fsync_probe -- [iterations]`

use std::io::Write;
use std::time::Instant;

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn report(label: &str, samples_ms: &mut [f64]) {
    samples_ms.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = samples_ms.len();
    let mean = samples_ms.iter().sum::<f64>() / n.max(1) as f64;
    println!(
        "| {label} | {n} | {:.3} | {:.3} | {:.3} | {:.3} | {:.3} |",
        samples_ms.first().copied().unwrap_or(0.0),
        pct(samples_ms, 0.5),
        pct(samples_ms, 0.9),
        pct(samples_ms, 0.99),
        mean
    );
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let iters: usize = args
        .iter()
        .find(|a| !a.starts_with("--"))
        .map(|a| a.parse().expect("iterations must be a number"))
        .unwrap_or(200);
    let base = std::env::temp_dir().join(format!("esuyo_fsync_probe_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&base);
    std::fs::create_dir_all(&base).expect("probe dir");
    println!("# raw fsync probe (temp dir: {})", base.display());
    println!();
    println!("| operation | n | min ms | p50 ms | p90 ms | p99 ms | mean ms |");
    println!("|---|---:|---:|---:|---:|---:|---:|");

    let payload = vec![0xABu8; 8 * 1024];

    // write + sync_all, same handle (WAL-shaped)
    {
        let path = base.join("wal-like.seg");
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .expect("open");
        f.write_all(&payload).expect("warmup write");
        f.sync_all().expect("warmup sync");
        let mut samples = Vec::with_capacity(iters);
        for _ in 0..iters {
            let t0 = Instant::now();
            f.write_all(&payload).expect("write");
            f.sync_all().expect("sync");
            samples.push(t0.elapsed().as_secs_f64() * 1e3);
        }
        report("write 8KiB + sync_all (append handle)", &mut samples);
        drop(f);
    }

    // write tmp + sync_all + rename (state-file-shaped)
    {
        let tmp = base.join("state.tmp");
        let dst = base.join("state");
        let mut samples = Vec::with_capacity(iters);
        for _ in 0..iters {
            let t0 = Instant::now();
            {
                let mut f = std::fs::File::create(&tmp).expect("create tmp");
                f.write_all(b"role=leader\napplied_seq=12345\n")
                    .expect("write tmp");
                f.sync_all().expect("sync tmp");
            }
            std::fs::rename(&tmp, &dst).expect("rename");
            samples.push(t0.elapsed().as_secs_f64() * 1e3);
        }
        report("write small + sync_all + rename", &mut samples);
    }

    // write + rename without sync (control)
    {
        let tmp = base.join("state2.tmp");
        let dst = base.join("state2");
        let mut samples = Vec::with_capacity(iters);
        for _ in 0..iters {
            let t0 = Instant::now();
            {
                let mut f = std::fs::File::create(&tmp).expect("create tmp");
                f.write_all(b"role=leader\napplied_seq=12345\n")
                    .expect("write tmp");
            }
            std::fs::rename(&tmp, &dst).expect("rename");
            samples.push(t0.elapsed().as_secs_f64() * 1e3);
        }
        report("write small + rename, no sync (control)", &mut samples);
    }

    // write only (control)
    {
        let path = base.join("nosync.seg");
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .expect("open");
        let mut samples = Vec::with_capacity(iters);
        for _ in 0..iters {
            let t0 = Instant::now();
            f.write_all(&payload).expect("write");
            samples.push(t0.elapsed().as_secs_f64() * 1e3);
        }
        report("write 8KiB only (control)", &mut samples);
    }

    // Throttling hint: OS + processor string (best effort, no settings touched).
    println!();
    println!(
        "- PROCESSOR_IDENTIFIER: {}",
        std::env::var("PROCESSOR_IDENTIFIER").unwrap_or_else(|_| "unknown".to_string())
    );
    let _ = std::fs::remove_dir_all(&base);
}
