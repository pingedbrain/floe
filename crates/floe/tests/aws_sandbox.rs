//! 5.5 smoke against a real AWS sandbox: S3 source + Glue catalog + DynamoDB ledger.
//! Not run by default. Needs FLOE_E2E_BUCKET (the bucket also holds the Glue warehouse) and
//! real credentials in the environment. Run:
//!   FLOE_E2E_BUCKET=... cargo test -p floe --features test-hooks --test aws_sandbox -- --ignored --nocapture

use std::io::Write;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use aws_config::BehaviorVersion;
use aws_sdk_s3::primitives::ByteStream;
use floe::Config;
use floe::ledger::{DynamoLedger, Ledger};
use floe::process::{Deps, DupReason, Outcome, process_object};

const FIXTURE: &[u8] = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(bytes).unwrap();
    enc.finish().unwrap()
}

#[tokio::test]
#[ignore]
async fn sandbox_normal_replay_and_crash_replay() {
    let bucket = std::env::var("FLOE_E2E_BUCKET").expect("FLOE_E2E_BUCKET");
    let cfg = Config::from_lookup(|k| match k {
        "FLOE_CATALOG" => Some("glue".into()),
        "FLOE_WAREHOUSE" => Some(format!("s3://{bucket}/warehouse")),
        "FLOE_NAMESPACE" => Some("floe_e2e".into()),
        "FLOE_LEDGER" => Some("dynamodb".into()),
        "FLOE_LEDGER_TABLE" => Some("floe-ledger-e2e".into()),
        _ => None,
    })
    .unwrap();
    let shared = aws_config::defaults(BehaviorVersion::latest()).load().await;
    let ledger: Arc<dyn Ledger> = Arc::new(DynamoLedger {
        client: aws_sdk_dynamodb::Client::new(&shared),
        table: cfg.ledger_table.clone(),
    });
    let mut deps = Deps::new(cfg, ledger).await.unwrap();

    let run = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    println!("E2E_AWS run prefix=incoming/run-{run}/");
    let put = |key: String| {
        let body = gzip(FIXTURE);
        let s3 = deps.s3.clone();
        let bucket = bucket.clone();
        async move {
            s3.put_object()
                .bucket(&bucket)
                .key(&key)
                .body(ByteStream::from(body))
                .send()
                .await
                .unwrap()
                .e_tag()
                .unwrap()
                .trim_matches('"')
                .to_string()
        }
    };
    let key1 = format!("incoming/run-{run}/a.json.gz");
    let key2 = format!("incoming/run-{run}/b.json.gz");
    let etag_a = put(key1.clone()).await;
    let etag_b = put(key2.clone()).await;

    // Normal object: one claim, one Parquet file, one fast_append, complete.
    assert_eq!(
        process_object(&deps, &bucket, &key1, &etag_a, "seq-a")
            .await
            .unwrap(),
        Outcome::Ingested { rows: 3 }
    );

    // Replay: object deleted, so only a ledger hit can answer Duplicate without an S3 GET.
    deps.s3
        .delete_object()
        .bucket(&bucket)
        .key(&key1)
        .send()
        .await
        .unwrap();
    assert_eq!(
        process_object(&deps, &bucket, &key1, &etag_a, "seq-a")
            .await
            .unwrap(),
        Outcome::Duplicate(DupReason::AlreadyCompleted)
    );

    // Crash after commit, then replay: retry must see AlreadyReferenced and not add a file.
    put(key2.clone()).await;
    deps.fail_after_commit = true;
    assert!(
        process_object(&deps, &bucket, &key2, &etag_b, "seq-b")
            .await
            .is_err()
    );
    deps.fail_after_commit = false;
    assert_eq!(
        process_object(&deps, &bucket, &key2, &etag_b, "seq-b")
            .await
            .unwrap(),
        Outcome::Duplicate(DupReason::AlreadyReferenced)
    );
    assert_eq!(
        process_object(&deps, &bucket, &key2, &etag_b, "seq-b")
            .await
            .unwrap(),
        Outcome::Duplicate(DupReason::AlreadyCompleted)
    );
    println!("E2E_AWS OK: 2 objects, 6 rows expected under run prefix");
}
