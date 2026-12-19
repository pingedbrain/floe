//! Requests and duration of one floe batch as the table accumulates commits. Local stack only;
//! run it with bench/commit_growth.sh, which starts the counting proxy.
//!
//! The table grows with raw `fast_append`s of fake data files (no Parquet behind them, real column
//! statistics), so only the measured batches go through floe's handler.
use std::io::Write;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use aws_lambda_events::event::sqs::SqsEvent;
use floe::Config;
use floe::handler::handle;
use floe::ledger::MemoryLedger;
use floe::process::Deps;
use iceberg::spec::{DataFile, DataFileBuilder, DataFileFormat};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::{Catalog, CatalogBuilder, TableIdent};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalogBuilder};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;

const BUCKET: &str = "floe-test-src";
const CHECKPOINTS: [usize; 4] = [10, 100, 500, 1000];
/// Batches timed per checkpoint (the median is reported).
const TIMED: usize = 7;

fn nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}

async fn deps(ns: &str, s3: &str, rest: &str) -> Deps {
    let cfg = Config::from_lookup(|k| match k {
        "FLOE_NAMESPACE" => Some(ns.into()),
        "FLOE_S3_ENDPOINT" => Some(s3.into()),
        "FLOE_REST_URI" => Some(rest.into()),
        _ => None,
    })
    .unwrap();
    Deps::new(cfg, Arc::new(MemoryLedger::default()))
        .await
        .unwrap()
}

/// Uploads `n` small CloudTrail objects and returns the SQS batch that announces them.
async fn batch(deps: &Deps, n: usize) -> SqsEvent {
    let fixture = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(fixture).unwrap();
    let body = gz.finish().unwrap();
    let mut records = Vec::new();
    for i in 0..n {
        let key = format!("AWSLogs/1/CloudTrail/r/2026/12/17/{}.json.gz", nanos());
        let put = deps.s3.put_object().bucket(BUCKET).key(&key);
        let out = put.body(body.clone().into()).send().await.unwrap();
        let etag = out.e_tag().unwrap().trim_matches('"').to_string();
        let object = serde_json::json!({"key": key, "eTag": etag});
        let s3 = serde_json::json!({"bucket": {"name": BUCKET}, "object": object});
        let body = serde_json::json!({"Records": [{"s3": s3}]}).to_string();
        records.push(serde_json::json!({"messageId": format!("m{i}"), "body": body}));
    }
    serde_json::from_value(serde_json::json!({ "Records": records })).unwrap()
}

/// Runs one batch through the handler and returns its duration in ms.
async fn ingest(deps: &Deps, event: SqsEvent) -> f64 {
    let t = Instant::now();
    let out = handle(deps, event).await;
    let ms = t.elapsed().as_secs_f64() * 1000.0;
    assert!(out.batch_item_failures.is_empty());
    ms
}

/// Counts since the last call, from the proxy.
async fn counts() -> serde_json::Value {
    let out = std::process::Command::new("curl")
        .args(["-sf", "http://127.0.0.1:9100/__counts"])
        .output()
        .unwrap();
    serde_json::from_slice(&out.stdout).expect("is bench/count_proxy.py running?")
}

/// A data file entry with the statistics of `like` under a path of its own.
fn fake_file(like: &DataFile) -> DataFile {
    DataFileBuilder::default()
        .content(like.content_type())
        .file_path(format!("{}-{}", like.file_path(), nanos()))
        .file_format(DataFileFormat::Parquet)
        .partition(like.partition().clone())
        .partition_spec_id(0)
        .record_count(like.record_count())
        .file_size_in_bytes(like.file_size_in_bytes())
        .column_sizes(like.column_sizes().clone())
        .value_counts(like.value_counts().clone())
        .null_value_counts(like.null_value_counts().clone())
        .lower_bounds(like.lower_bounds().clone())
        .upper_bounds(like.upper_bounds().clone())
        .build()
        .unwrap()
}

#[tokio::main]
async fn main() {
    let ns = format!("floe_bench_{}", nanos());
    let direct = deps(&ns, "http://127.0.0.1:9300", "http://127.0.0.1:8381").await;
    let counted = deps(&ns, "http://127.0.0.1:9100", "http://127.0.0.1:9181").await;
    let _ = direct.s3.create_bucket().bucket(BUCKET).send().await;

    let props = [
        (REST_CATALOG_PROP_URI, "http://127.0.0.1:8381"),
        ("s3.region", "us-east-1"),
        ("s3.endpoint", "http://127.0.0.1:9300"),
        ("s3.path-style-access", "true"),
        ("s3.access-key-id", "admin"),
        ("s3.secret-access-key", "password"),
    ];
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()))
        .load("rest", props.map(|(k, v)| (k.into(), v.into())).into())
        .await
        .unwrap();
    let ident = TableIdent::from_strs([&ns, "cloudtrail"]).unwrap();

    // One real commit gives the statistics the fake files copy.
    ingest(&direct, batch(&direct, 1).await).await;
    let mut table = catalog.load_table(&ident).await.unwrap();
    let snapshot = table.metadata().current_snapshot().unwrap().clone();
    let list = table.manifest_list_reader(&snapshot).load().await.unwrap();
    let manifest = table.manifest_reader().read(&list.entries()[0]).await;
    let like = manifest.unwrap().entries()[0].data_file().clone();

    for target in CHECKPOINTS {
        table = catalog.load_table(&ident).await.unwrap();
        while table.metadata().snapshots().count() < target {
            let tx = Transaction::new(&table);
            let append = tx.fast_append().with_check_duplicate(false);
            let tx = append.add_data_files([fake_file(&like)]).apply(tx).unwrap();
            table = tx.commit(&catalog).await.unwrap();
        }
        // Counted batches first, at exactly `target` and `target + 1` commits.
        let (one, ten) = (batch(&direct, 1).await, batch(&direct, 10).await);
        counts().await;
        ingest(&counted, one).await;
        let one = counts().await;
        ingest(&counted, ten).await;
        let ten = counts().await;
        let mut ms = Vec::new();
        for _ in 0..TIMED {
            let event = batch(&direct, 1).await;
            ms.push(ingest(&direct, event).await);
        }
        ms.sort_by(f64::total_cmp);
        let result = serde_json::json!({
            "commits": target, "ms_median": ms[TIMED / 2], "ms_min": ms[0], "ms_max": ms[TIMED - 1],
            "batch_of_1": one, "batch_of_10": ten,
        });
        println!("RESULT {result}");
    }
}
