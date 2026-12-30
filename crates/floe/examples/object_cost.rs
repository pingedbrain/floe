//! CPU time of one CloudTrail object by stage: gunzip, parse, Parquet. No network.
//!
//! usage: object_cost FILE.json.gz [SECONDS]
use std::time::{Duration, Instant};

use floe_cloudtrail::{RowContext, gunzip, parse_cloudtrail_by_day, unzipped_size};
use parquet::arrow::ArrowWriter;

/// Median of as many runs as fit in `budget` (at least 3), in ms, and the last result.
fn median<T>(budget: Duration, mut f: impl FnMut() -> T) -> (f64, T) {
    let started = Instant::now();
    let mut ms = Vec::new();
    loop {
        let t = Instant::now();
        let out = f();
        ms.push(t.elapsed().as_secs_f64() * 1e3);
        if ms.len() >= 3 && started.elapsed() > budget {
            ms.sort_by(f64::total_cmp);
            return (ms[ms.len() / 2], out);
        }
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let path = args
        .next()
        .expect("usage: object_cost FILE.json.gz [SECONDS]");
    let secs = args.next().map_or(2.0, |s| s.parse().expect("SECONDS"));
    let budget = Duration::from_secs_f64(secs);
    let gz = std::fs::read(&path).expect("read FILE");
    let ctx = RowContext {
        source_key: "AWSLogs/123456789012/CloudTrail/us-east-2/2026/12/20/object.json.gz".into(),
        ingested_at_us: 1,
    };

    let (gunzip_ms, json) = median(budget, || gunzip(&gz, unzipped_size(&gz)).unwrap());
    let (parse_ms, parts) = median(budget, || parse_cloudtrail_by_day(&json, &ctx).unwrap());
    let rows: usize = parts.iter().map(|(_, b)| b.num_rows()).sum();
    println!(
        "gz {} B, json {} B, rows {rows}, days {}",
        gz.len(),
        json.len(),
        parts.len()
    );
    println!("gunzip {gunzip_ms:.2} ms, parse {parse_ms:.2} ms");
    let (ms, bytes) = median(budget, || {
        let write = |(_, batch): &(i32, arrow_array::RecordBatch)| {
            let props = floe::sink::writer_properties();
            let mut w = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
            w.write(batch).unwrap();
            w.into_inner().unwrap().len()
        };
        parts.iter().map(write).sum::<usize>()
    });
    println!("parquet {ms:.2} ms, {bytes} B");
}
