//! `cargo bench`: train, find and parse on a synthetic corpus.
//!
//! The cross-implementation comparison on real logs lives in `bench/compare/`.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use drain3::{Config, Drain, MaskingInstruction};

/// Deterministic log-like lines from a small set of shapes.
fn corpus(n: usize) -> Vec<String> {
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut next = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let users = ["alice", "bob", "carol", "dave", "erin", "frank"];
    let methods = ["GET", "POST", "PUT", "DELETE"];
    (0..n)
        .map(|_| {
            let r = next();
            let a = r % 1000;
            let b = (r >> 10) % 256;
            let u = users[(r >> 20) as usize % users.len()];
            let m = methods[(r >> 30) as usize % methods.len()];
            match r % 7 {
                0 => format!("user {u} logged in from 10.0.{b}.{a} after {a} attempts"),
                1 => format!("{m} /api/v1/items/{a} returned 200 in {b}ms"),
                2 => format!("connection to db-{b} closed by peer"),
                3 => format!("worker thread-{b} picked job {a:08x} from queue default"),
                4 => format!("cache miss for key session:{u}:{a} size={b}"),
                5 => format!("[{u}] payment {a} failed: card declined code={b}"),
                _ => format!("kernel: eth{b} link up 1000 Mbps full duplex"),
            }
        })
        .collect()
}

fn masked() -> Config {
    Config {
        masking: vec![
            MaskingInstruction::new(r"\b\d{1,3}(\.\d{1,3}){3}\b", "<IP>"),
            MaskingInstruction::new(r"\b[0-9a-f]{8,}\b", "<HEX>"),
            MaskingInstruction::new(r"\b\d+\b", "<NUM>"),
        ],
        ..Config::default()
    }
}

fn bench(c: &mut Criterion) {
    let lines = corpus(100_000);
    let mut g = c.benchmark_group("drain");
    g.throughput(Throughput::Elements(lines.len() as u64));
    g.sample_size(20);
    for (name, cfg) in [("plain", Config::default()), ("masked", masked())] {
        g.bench_with_input(BenchmarkId::new("train", name), &cfg, |b, cfg| {
            b.iter(|| {
                let mut d = Drain::new(cfg.clone()).unwrap();
                for l in &lines {
                    black_box(d.train(l));
                }
                d
            })
        });
        let mut d = Drain::new(cfg.clone()).unwrap();
        for l in &lines {
            d.train(l);
        }
        g.bench_function(BenchmarkId::new("find", name), |b| {
            b.iter(|| lines.iter().filter(|l| d.find(l).is_some()).count())
        });
        g.bench_function(BenchmarkId::new("parse", name), |b| {
            b.iter(|| {
                lines
                    .iter()
                    .filter_map(|l| d.parse(l))
                    .map(|p| p.params.len())
                    .sum::<usize>()
            })
        });
    }
    g.finish();
}

criterion_group!(benches, bench);
criterion_main!(benches);
