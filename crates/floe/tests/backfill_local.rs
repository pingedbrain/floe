//! Local backfill E2E against RustFS (:9000) and the iceberg REST catalog (:8181). Discovery and
//! sending are real; SQS is a test double that keeps the bodies. The captured notifications then
//! go through the handler, as the backfill queue would deliver them.
//! Not run by default: `cargo test -p floe --features test-hooks --test backfill_local -- --ignored`.

use std::io::Write;
use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use aws_lambda_events::event::sqs::SqsEvent;
use aws_sdk_s3::primitives::ByteStream;
use chrono::NaiveDate;
use floe::Config;
use floe::Source;
use floe::backfill::{self, BackfillArgs, Queue, Sender};
use floe::handler::handle;
use floe::ledger::MemoryLedger;
use floe::process::{Deps, s3_client};
use std::sync::Arc;

const ENDPOINT: &str = "http://localhost:9000";
const FIXTURE: &[u8] = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");

/// Keeps every body it is sent and accepts all of them.
#[derive(Default)]
struct Capture(Mutex<Vec<String>>);

#[async_trait]
impl Queue for Capture {
    async fn send(&self, bodies: &[String]) -> Result<Vec<usize>, String> {
        self.0.lock().unwrap().extend(bodies.iter().cloned());
        Ok((0..bodies.len()).collect())
    }
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(bytes).unwrap();
    enc.finish().unwrap()
}

fn nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}

async fn total_records(deps: &Deps) -> Option<String> {
    let table = deps.sink.load().await.unwrap();
    let snap = table.metadata().current_snapshot()?.clone();
    snap.summary()
        .additional_properties
        .get("total-records")
        .cloned()
}

fn sqs_event(bodies: &[String]) -> SqsEvent {
    let records: Vec<_> = bodies
        .iter()
        .enumerate()
        .map(|(i, body)| serde_json::json!({ "messageId": format!("m{i}"), "body": body }))
        .collect();
    serde_json::from_value(serde_json::json!({ "Records": records })).unwrap()
}

#[tokio::test]
#[ignore]
async fn backfill_sends_each_object_once_and_ingest_is_exact() {
    let n = nanos();
    let bucket = format!("floe-bf-{n}");
    let ns = format!("floe_bf_{n}");
    let cfg = Config::from_lookup(|k| match k {
        "FLOE_NAMESPACE" => Some(ns.clone()),
        "FLOE_LEDGER" => Some("memory".into()),
        "FLOE_S3_ENDPOINT" => Some(ENDPOINT.into()),
        _ => None,
    })
    .unwrap();
    let deps = Deps::new(cfg, Arc::new(MemoryLedger::default()))
        .await
        .unwrap();
    deps.s3
        .create_bucket()
        .bucket(&bucket)
        .send()
        .await
        .unwrap();

    let put = |key: &str, body: Vec<u8>| {
        let s3 = deps.s3.clone();
        let bucket = bucket.clone();
        let key = key.to_string();
        async move {
            s3.put_object()
                .bucket(bucket)
                .key(key)
                .body(ByteStream::from(body))
                .send()
                .await
                .unwrap();
        }
    };
    // Usual layout, with a key that needs encoding.
    put(
        "AWSLogs/123456789012/CloudTrail/us-east-1/2026/12/17/a+b%3Ac.json.gz",
        gzip(FIXTURE),
    )
    .await;
    // Organization trail layout.
    put(
        "AWSLogs/o-exampleorg/123456789012/CloudTrail/us-east-1/2026/12/17/org.json.gz",
        gzip(FIXTURE),
    )
    .await;
    // A digest and an out-of-range object: neither may be sent.
    put(
        "AWSLogs/123456789012/CloudTrail-Digest/us-east-1/2026/12/17/digest.json.gz",
        gzip(b"{}"),
    )
    .await;
    put(
        "AWSLogs/123456789012/CloudTrail/us-east-1/2026/12/19/late.json.gz",
        gzip(FIXTURE),
    )
    .await;

    // Of another source: only sent when asked for it.
    put(
        "AWSLogs/123456789012/GuardDuty/us-east-1/2026/12/17/finding.jsonl.gz",
        gzip(b""),
    )
    .await;
    // WAF has a folder per web ACL before the days.
    for acl in ["one", "two"] {
        let key = format!("AWSLogs/123456789012/WAFLogs/us-east-1/{acl}/2026/12/17/10/05/a.log.gz");
        put(&key, gzip(b"")).await;
    }
    // S3 access logs have a folder per bucket, and none that says what they are.
    for logged in ["web", "data"] {
        let key = format!(
            "AWSLogs/123456789012/us-east-1/{logged}/2026/12/17/2026-12-17-10-05-00-0A1B2C3D4E5F6789"
        );
        put(&key, b"".to_vec()).await;
    }

    let s3 = s3_client(Some(ENDPOINT)).await;
    let args = BackfillArgs {
        bucket: bucket.clone(),
        source: Default::default(),
        prefix: "AWSLogs/".into(),
        from: NaiveDate::from_ymd_opt(2026, 12, 17).unwrap(),
        to: NaiveDate::from_ymd_opt(2026, 12, 18).unwrap(),
        queue_url: Some("test-double".into()),
        yes: true,
        dry_run: false,
    };

    // A wrong prefix is an error that says what --prefix should be, not an empty run.
    let account_prefix = BackfillArgs {
        prefix: "AWSLogs/123456789012/".into(),
        ..args.clone()
    };
    let err = backfill::scan(&s3, &account_prefix).await.unwrap_err();
    assert!(err.to_string().contains("account folder"), "{err}");
    let no_trail = BackfillArgs {
        prefix: "nothing-here/".into(),
        ..args.clone()
    };
    let err = backfill::scan(&s3, &no_trail).await.unwrap_err();
    assert!(err.to_string().contains("no CloudTrail folders"), "{err}");

    let found = backfill::scan(&s3, &args).await.unwrap();
    assert_eq!(found.accounts, 2);
    assert_eq!(found.regions, 2);
    assert_eq!(found.region_folders, 2, "2 trail regions, each listed once");
    // Discovery lists only the CloudTrail/ folders, so the digest is never listed. The
    // out-of-range object is outside the day folders.
    assert_eq!(found.listed, 2);
    assert_eq!(found.to_send, 2);
    assert_eq!(found.skipped_digest, 0);

    let findings = BackfillArgs {
        source: Source::GuardDuty,
        ..args.clone()
    };
    let found = backfill::scan(&s3, &findings).await.unwrap();
    assert_eq!((found.region_folders, found.to_send), (1, 1));
    let requests = BackfillArgs {
        source: Source::Waf,
        ..args.clone()
    };
    let found = backfill::scan(&s3, &requests).await.unwrap();
    assert_eq!((found.region_folders, found.to_send), (2, 2));
    let requests = BackfillArgs {
        source: Source::S3Access,
        ..args.clone()
    };
    let found = backfill::scan(&s3, &requests).await.unwrap();
    assert_eq!((found.region_folders, found.to_send), (2, 2));

    let queue = Capture::default();
    let sender = Sender {
        queue: &queue,
        backoff: Duration::ZERO,
    };
    assert_eq!(
        backfill::send_all(&s3, &args, &sender)
            .await
            .unwrap()
            .not_sent,
        0
    );
    let bodies = queue.0.lock().unwrap().clone();
    assert_eq!(bodies.len(), 2);

    // Each body round-trips to the original key, through the same parser the handler uses.
    let mut keys: Vec<String> = bodies
        .iter()
        .map(|b| match floe::handler::plan(b).unwrap() {
            floe::handler::Plan::Objects(o) => o[0].key.clone(),
            floe::handler::Plan::Ack => panic!("unexpected ack"),
        })
        .collect();
    keys.sort();
    assert_eq!(
        keys,
        vec![
            "AWSLogs/123456789012/CloudTrail/us-east-1/2026/12/17/a+b%3Ac.json.gz".to_string(),
            "AWSLogs/o-exampleorg/123456789012/CloudTrail/us-east-1/2026/12/17/org.json.gz"
                .to_string(),
        ]
    );

    // Ingest exactly as the backfill queue would deliver them. Two objects, three records each.
    let out = handle(&deps, sqs_event(&bodies)).await;
    assert!(out.batch_item_failures.is_empty());
    assert_eq!(total_records(&deps).await, Some("6".into()));

    // A re-run sends the same notifications; the ledger makes the ingest a no-op.
    assert_eq!(
        backfill::send_all(&s3, &args, &sender)
            .await
            .unwrap()
            .not_sent,
        0
    );
    let again = queue.0.lock().unwrap().len();
    assert_eq!(again, 4);
    let all = queue.0.lock().unwrap().clone();
    let out = handle(&deps, sqs_event(&all)).await;
    assert!(out.batch_item_failures.is_empty());
    assert_eq!(total_records(&deps).await, Some("6".into()));
}
