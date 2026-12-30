//! Local reconcile E2E against RustFS (:9000) and the iceberg REST catalog (:8181). Listing is real;
//! SQS is a test double that keeps the bodies, which then go through the handler.
//! Not run by default: `cargo test -p floe --features floe/test-hooks --test reconcile_local -- --ignored`.
use std::collections::HashMap;
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use aws_lambda_events::event::sqs::SqsEvent;
use aws_sdk_s3::primitives::ByteStream;
use chrono::{DateTime, Days, Utc};
use floe::Source;
use floe::backfill::Queue;
use floe::handler::handle;
use floe::ledger::{Claim, Ledger, LedgerError, MemoryLedger};
use floe::process::{Deps, s3_client};
use floe::reconcile::{self, Counts, ReconcileError, Request};
use floe::{Config, ledger_pk};

const ENDPOINT: &str = "http://localhost:9000";
const FIXTURE: &[u8] = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");
const ACCOUNT: &str = "AWSLogs/123456789012/";

#[derive(Default)]
struct Capture {
    bodies: Mutex<Vec<String>>,
    /// Accept nothing from this many bodies on.
    reject_after: Option<usize>,
}

#[async_trait]
impl Queue for Capture {
    async fn send(&self, bodies: &[String]) -> Result<Vec<usize>, String> {
        let mut kept = self.bodies.lock().unwrap();
        if self.reject_after.is_some_and(|n| kept.len() >= n) {
            return Err("rejected".into());
        }
        kept.extend(bodies.iter().cloned());
        Ok((0..bodies.len()).collect())
    }
}

struct Bucket {
    s3: aws_sdk_s3::Client,
    name: String,
}

impl Bucket {
    async fn new() -> Self {
        let nanos = Utc::now().timestamp_nanos_opt().unwrap();
        let name = format!("floe-rc-{nanos}");
        let s3 = s3_client(Some(ENDPOINT)).await;
        s3.create_bucket().bucket(&name).send().await.unwrap();
        Self { s3, name }
    }

    /// Uploads and returns the ledger pk.
    async fn put(&self, key: &str, body: &[u8]) -> String {
        let req = self.s3.put_object().bucket(&self.name).key(key);
        let body = ByteStream::from(body.to_vec());
        let out = req.body(body).send().await.unwrap();
        ledger_pk(&self.name, key, out.e_tag().unwrap())
    }

    fn request(&self, prefix: &str) -> Request {
        Request {
            source: Default::default(),
            bucket: self.name.clone(),
            prefix: prefix.into(),
            lookback_days: 2,
            queue_url: "test-double".into(),
            retry_failed: None,
        }
    }

    async fn run(
        &self,
        prefix: &str,
        ledger: &dyn Ledger,
        queue: &Capture,
        now: DateTime<Utc>,
    ) -> Result<Counts, ReconcileError> {
        let req = self.request(prefix);
        let deadline = SystemTime::now() + Duration::from_secs(300);
        reconcile::run(&self.s3, ledger, queue, &req, now, deadline, false).await
    }
}

/// Two hours ahead, so the objects just uploaded are old enough.
fn later() -> DateTime<Utc> {
    Utc::now() + Duration::from_secs(7200)
}

/// A key delivered `days_ago` days before `now`.
fn key(now: DateTime<Utc>, days_ago: u64, name: &str) -> String {
    let day = now.date_naive() - Days::new(days_ago);
    format!(
        "{ACCOUNT}CloudTrail/us-east-1/{}/{name}.json.gz",
        day.format("%Y/%m/%d")
    )
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(bytes).unwrap();
    enc.finish().unwrap()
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
async fn missed_objects_are_sent_once_and_ingested() {
    let now = later();
    let bucket = Bucket::new().await;
    let ledger = Arc::new(MemoryLedger::default());
    for (days_ago, name) in [(0, "missed today"), (2, "missed+oldest"), (3, "too-old")] {
        bucket.put(&key(now, days_ago, name), &gzip(FIXTURE)).await;
    }
    let done = bucket.put(&key(now, 1, "done"), &gzip(FIXTURE)).await;
    ledger.claim(&done, 1, "x").await.unwrap();
    ledger.complete(&done).await.unwrap();
    let pending = bucket.put(&key(now, 1, "pending"), &gzip(FIXTURE)).await;
    ledger.claim(&pending, 1, "x").await.unwrap();
    let digest = key(now, 1, "d").replace("/CloudTrail/", "/CloudTrail-Digest/");
    bucket.put(&digest, b"{}").await;

    let queue = Capture::default();
    let counts = bucket.run("AWSLogs/", &*ledger, &queue, now).await.unwrap();
    assert_eq!((counts.listed, counts.recent), (4, 0));
    assert_eq!((counts.pending, counts.missing, counts.sent), (1, 2, 2));
    let bodies = queue.bodies.lock().unwrap().clone();

    let ns = format!("floe_rc_{}", now.timestamp_nanos_opt().unwrap());
    let cfg = Config::from_lookup(|k| match k {
        "FLOE_NAMESPACE" => Some(ns.clone()),
        "FLOE_LEDGER" => Some("memory".into()),
        "FLOE_S3_ENDPOINT" => Some(ENDPOINT.into()),
        _ => None,
    });
    let deps = Deps::new(cfg.unwrap(), ledger.clone()).await.unwrap();
    let out = handle(&deps, sqs_event(&bodies)).await;
    assert!(out.batch_item_failures.is_empty());
    let table = deps.sink.load().await.unwrap();
    let summary = table.metadata().current_snapshot().unwrap().summary();
    assert_eq!(summary.additional_properties["total-records"], "6");

    // The next run finds them in the ledger. The pending one is still only counted.
    let queue = Capture::default();
    let counts = bucket.run("AWSLogs/", &*ledger, &queue, now).await.unwrap();
    assert_eq!((counts.pending, counts.missing, counts.sent), (1, 0, 0));
    assert!(queue.bodies.lock().unwrap().is_empty());
}

#[tokio::test]
#[ignore]
async fn an_object_under_an_hour_old_waits_for_the_next_run() {
    let now = Utc::now();
    let bucket = Bucket::new().await;
    bucket.put(&key(now, 0, "fresh"), b"x").await;
    let queue = Capture::default();
    let ledger = MemoryLedger::default();
    let counts = bucket.run("AWSLogs/", &ledger, &queue, now).await.unwrap();
    assert_eq!((counts.listed, counts.recent, counts.missing), (1, 1, 0));
    assert!(queue.bodies.lock().unwrap().is_empty());
}

/// More than one LIST page (1,000 keys); the only missed object is on the second one.
#[tokio::test]
#[ignore]
async fn every_listing_page_is_checked() {
    let now = later();
    let bucket = Arc::new(Bucket::new().await);
    let mut puts = tokio::task::JoinSet::new();
    for i in 0..1001 {
        let (bucket, key) = (bucket.clone(), key(now, 1, &format!("{i:04}")));
        puts.spawn(async move { bucket.put(&key, b"x").await });
        if puts.len() == 32 {
            puts.join_next().await.unwrap().unwrap();
        }
    }
    puts.join_all().await;
    let ledger = MemoryLedger::default();
    for page in [None, Some(key(now, 1, "0999"))] {
        let req = bucket.s3.list_objects_v2().bucket(&bucket.name);
        let out = req.set_start_after(page.clone()).send().await.unwrap();
        for o in out.contents() {
            let (k, etag) = (o.key().unwrap(), o.e_tag().unwrap());
            if !k.ends_with("1000.json.gz") {
                let pk = ledger_pk(&bucket.name, k, etag);
                ledger.claim(&pk, 1, "x").await.unwrap();
                ledger.complete(&pk).await.unwrap();
            }
        }
    }
    let queue = Capture::default();
    let counts = bucket.run("AWSLogs/", &ledger, &queue, now).await.unwrap();
    assert_eq!((counts.listed, counts.missing, counts.sent), (1001, 1, 1));
    assert!(queue.bodies.lock().unwrap()[0].contains("1000.json.gz"));
}

/// `source_prefix` can be any of these in a working stack.
#[tokio::test]
#[ignore]
async fn the_prefix_can_be_the_root_an_account_a_trail_or_a_region() {
    let now = later();
    let bucket = Bucket::new().await;
    bucket.put(&key(now, 0, "a"), b"x").await;
    let ledger = MemoryLedger::default();
    for prefix in [
        "AWSLogs/".to_string(),
        "AWSLogs/1234".into(),
        ACCOUNT.into(),
        format!("{ACCOUNT}CloudTrail/"),
        format!("{ACCOUNT}CloudTrail/us-east-1/"),
    ] {
        let queue = Capture::default();
        let counts = bucket.run(&prefix, &ledger, &queue, now).await.unwrap();
        assert_eq!(counts.missing, 1, "{prefix}");
    }
    let queue = Capture::default();
    let deeper = format!("{ACCOUNT}CloudTrail/us-east-1/2026/");
    let err = bucket.run(&deeper, &ledger, &queue, now).await.unwrap_err();
    assert!(matches!(err, ReconcileError::Prefix(_)), "{err}");
}

/// A trail that has not delivered yet is fine. Folders without any CloudTrail are a wrong prefix.
#[tokio::test]
#[ignore]
async fn an_empty_bucket_is_clean_and_one_without_cloudtrail_is_an_error() {
    let now = later();
    let bucket = Bucket::new().await;
    let (ledger, queue) = (MemoryLedger::default(), Capture::default());
    let counts = bucket.run("AWSLogs/", &ledger, &queue, now).await.unwrap();
    assert_eq!(counts.listed, 0);
    bucket.put("AWSLogs/123456789012/CloudTrail/", b"").await;
    assert!(bucket.run("AWSLogs/", &ledger, &queue, now).await.is_ok());

    let other = Bucket::new().await;
    other
        .put("AWSLogs/123456789012/Config/us-east-1/x", b"x")
        .await;
    let err = other.run("AWSLogs/", &ledger, &queue, now).await;
    assert!(matches!(err, Err(ReconcileError::Prefix(_))), "{err:?}");
}

/// GuardDuty in a bucket that also has a trail: quiet until its first finding, then only its files, and
/// they end in a table of their own.
#[tokio::test]
#[ignore]
async fn guardduty_findings_are_found_next_to_a_trail_and_ingested() {
    let now = later();
    let bucket = Bucket::new().await;
    let ledger = Arc::new(MemoryLedger::default());
    bucket.put(&key(now, 0, "events"), &gzip(FIXTURE)).await;
    let mut req = bucket.request("AWSLogs/");
    req.source = Source::GuardDuty;
    let deadline = SystemTime::now() + Duration::from_secs(300);
    let queue = Capture::default();
    let run = || reconcile::run(&bucket.s3, &*ledger, &queue, &req, now, deadline, false);
    assert_eq!(run().await.unwrap().listed, 0);

    let findings = include_bytes!("../../floe-cloudtrail/tests/fixtures/guardduty_findings.jsonl");
    let finding = key(now, 0, "a").replace("/CloudTrail/", "/GuardDuty/");
    let finding = finding.replace(".json.gz", ".jsonl.gz");
    bucket.put(&finding, &gzip(findings)).await;
    let counts = run().await.unwrap();
    assert_eq!((counts.listed, counts.missing, counts.sent), (1, 1, 1));

    let ns = format!("floe_gd_{}", now.timestamp_nanos_opt().unwrap());
    let cfg = Config::from_lookup(|k| match k {
        "FLOE_SOURCE" => Some("guardduty".into()),
        "FLOE_NAMESPACE" => Some(ns.clone()),
        "FLOE_LEDGER" => Some("memory".into()),
        "FLOE_S3_ENDPOINT" => Some(ENDPOINT.into()),
        _ => None,
    });
    let deps = Deps::new(cfg.unwrap(), ledger.clone()).await.unwrap();
    let bodies = queue.bodies.lock().unwrap().clone();
    for _ in 0..2 {
        let out = handle(&deps, sqs_event(&bodies)).await;
        assert!(out.batch_item_failures.is_empty());
    }
    let table = deps.sink.load().await.unwrap();
    assert_eq!(table.identifier().name(), "guardduty");
    let summary = table.metadata().current_snapshot().unwrap().summary();
    assert_eq!(summary.additional_properties["total-records"], "2");
    assert_eq!(run().await.unwrap().missing, 0);
}

/// WAF puts the days under the name of the web ACL, one folder deeper than the others.
#[tokio::test]
#[ignore]
async fn waf_logs_are_found_under_each_web_acl() {
    let now = later();
    let bucket = Bucket::new().await;
    for acl in ["one", "two"] {
        let file = key(now, 0, "a").replace(
            "/CloudTrail/us-east-1/",
            &format!("/WAFLogs/us-east-1/{acl}/"),
        );
        bucket.put(&file.replace(".json.gz", ".log.gz"), b"x").await;
    }
    let deadline = SystemTime::now() + Duration::from_secs(300);
    for prefix in [
        "AWSLogs/".to_string(),
        format!("{ACCOUNT}WAFLogs/us-east-1/"),
    ] {
        let mut req = bucket.request(&prefix);
        req.source = Source::Waf;
        let (ledger, queue) = (MemoryLedger::default(), Capture::default());
        let run = reconcile::run(&bucket.s3, &ledger, &queue, &req, now, deadline, false);
        assert_eq!(run.await.unwrap().missing, 2, "{prefix}");
    }
}

struct DownLedger;

#[async_trait]
impl Ledger for DownLedger {
    async fn claim(&self, _: &str, _: i64, _: &str) -> Result<Claim, LedgerError> {
        unimplemented!()
    }
    async fn complete(&self, _: &str) -> Result<(), LedgerError> {
        unimplemented!()
    }
    async fn entries(&self, _: &[String]) -> Result<HashMap<String, bool>, LedgerError> {
        Err(LedgerError::Backend("down".into()))
    }
}

#[tokio::test]
#[ignore]
async fn every_failure_fails_the_run() {
    let now = later();
    let bucket = Bucket::new().await;
    for i in 0..11 {
        bucket.put(&key(now, 1, &format!("{i:02}")), b"x").await;
    }
    let ledger = MemoryLedger::default();

    // The first batch of 10 is accepted, the second is not.
    let queue = Capture {
        reject_after: Some(10),
        ..Default::default()
    };
    let err = bucket.run("AWSLogs/", &ledger, &queue, now).await;
    assert!(matches!(err, Err(ReconcileError::Send(1))), "{err:?}");

    let queue = Capture::default();
    let err = bucket.run("AWSLogs/", &DownLedger, &queue, now).await;
    assert!(matches!(err, Err(ReconcileError::Ledger(_))), "{err:?}");

    let mut gone = bucket.request("AWSLogs/");
    gone.bucket = "floe-rc-no-such-bucket".into();
    let deadline = SystemTime::now() + Duration::from_secs(300);
    let err = reconcile::run(&bucket.s3, &ledger, &queue, &gone, now, deadline, false).await;
    assert!(matches!(err, Err(ReconcileError::List(_))), "{err:?}");
    assert!(err.unwrap_err().to_string().contains("NoSuchBucket"));

    // Not enough time left: says so instead of checking part of the window in silence.
    let req = bucket.request("AWSLogs/");
    let deadline = SystemTime::now() + Duration::from_secs(5);
    let err = reconcile::run(&bucket.s3, &ledger, &queue, &req, now, deadline, false).await;
    assert!(matches!(err, Err(ReconcileError::Time(0))), "{err:?}");
    assert!(queue.bodies.lock().unwrap().is_empty());
}
