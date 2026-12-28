//! Local E2E against the docker stack (RustFS :9000, iceberg REST :8181).
//! Not run by default: `cargo test -p floe --features test-hooks --test e2e_local -- --ignored`.

use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::RecordBatch;
use floe_cloudtrail::{RowContext, parse_cloudtrail};
use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;

use aws_sdk_s3::config::retry::RetryConfig;
use aws_sdk_s3::primitives::ByteStream;
use floe::Config;
use floe::ledger::Claim;
use floe::ledger::{Ledger, MemoryLedger};
use floe::ledger_pk;
use floe::process::{Deps, DupReason, Outcome, Prepared, prepare_object, process_object};
use floe::sink::{
    CommitOutcome, FileSet, Found, Layout, Sink, SinkError, layout, write_day_partitions,
};

fn local_config(namespace: &str) -> Config {
    Config::from_lookup(|k| match k {
        "FLOE_NAMESPACE" => Some(namespace.to_string()),
        "FLOE_LEDGER" => Some("memory".into()),
        "FLOE_S3_ENDPOINT" => Some("http://localhost:9000".into()),
        _ => None,
    })
    .unwrap()
}

fn unique_namespace() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("floe_test_{nanos}")
}

fn sample_batch() -> RecordBatch {
    let json = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");
    let ctx = RowContext {
        source_key: "AWSLogs/1/CloudTrail/x.json.gz".into(),
        ingested_at_us: 1_800_000_000_000_000,
    };
    parse_cloudtrail(json, &ctx).unwrap()
}

async fn read_file(sink: &Sink, path: &str) -> Vec<u8> {
    let table = sink.load().await.unwrap();
    table
        .file_io()
        .new_input(path)
        .unwrap()
        .read()
        .await
        .unwrap()
        .to_vec()
}

#[tokio::test]
#[ignore]
async fn write_commit_then_rewrite_is_identical_and_recommit_is_already_referenced() {
    let cfg = Config {
        namespace: unique_namespace(),
        ..local_config("unused")
    };
    let sink = Sink::from_config(&cfg).await.unwrap();
    let name = "data/write-commit-test.parquet";

    // The table is day-partitioned: the three fixture records are all on 2026-12-17 (day 20804).
    let base = sink.load().await.unwrap();
    let files = write_day_partitions(&base, vec![(20804, sample_batch())], name)
        .await
        .unwrap();
    assert_eq!(files.len(), 1, "one object must produce one data file");
    let first_bytes = read_file(&sink, files[0].file_path()).await;
    let new = FileSet {
        files,
        ..Default::default()
    };
    assert_eq!(
        sink.commit(&base, new.clone()).await.unwrap(),
        CommitOutcome::Committed
    );

    let again = write_day_partitions(&base, vec![(20804, sample_batch())], name)
        .await
        .unwrap();
    assert_eq!(
        read_file(&sink, again[0].file_path()).await,
        first_bytes,
        "rewriting the same batch must give identical bytes"
    );
    assert_eq!(
        sink.commit(&base, new).await.unwrap(),
        CommitOutcome::AlreadyReferenced,
        "committing an already referenced file is not an error"
    );
}

const BUCKET: &str = "floe-test-src";
const ETAG: &str = "etag-1";

fn cloudtrail_key() -> String {
    format!(
        "AWSLogs/123456789012/CloudTrail/us-east-1/2026/12/17/{}.json.gz",
        unique_namespace()
    )
}

fn gzip(bytes: &[u8]) -> Vec<u8> {
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(bytes).unwrap();
    enc.finish().unwrap()
}

async fn deps(ledger: Arc<dyn Ledger>, namespace: &str) -> Deps {
    let deps = Deps::new(
        Config {
            namespace: namespace.into(),
            ..local_config("unused")
        },
        ledger,
    )
    .await
    .unwrap();
    // Source bucket: created once, already-exists is fine.
    let _ = deps.s3.create_bucket().bucket(BUCKET).send().await;
    deps
}

/// Uploads and returns the object's ETag as an S3 notification carries it (unquoted).
async fn put_object(deps: &Deps, key: &str, body: Vec<u8>) -> String {
    let out = deps
        .s3
        .put_object()
        .bucket(BUCKET)
        .key(key)
        .body(ByteStream::from(body))
        .send()
        .await
        .unwrap();
    out.e_tag().unwrap().trim_matches('"').to_string()
}

/// (number of snapshots, `total-data-files` of the current snapshot if any)
async fn table_state(deps: &Deps) -> (usize, Option<String>) {
    let table = deps.sink.load().await.unwrap();
    let meta = table.metadata();
    let total = meta.current_snapshot().map(|s| {
        s.summary()
            .additional_properties
            .get("total-data-files")
            .cloned()
            .unwrap_or_default()
    });
    (meta.snapshots().count(), total)
}

#[tokio::test]
#[ignore]
async fn crash_between_parquet_and_commit_adds_exactly_one_data_file() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let mut deps = deps(ledger.clone(), &ns).await;
    let key = cloudtrail_key();
    let etag = put_object(
        &deps,
        &key,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;

    deps.fail_before_commit = true;
    assert!(process_object(&deps, BUCKET, &key, &etag).await.is_err());
    assert_eq!(table_state(&deps).await, (0, None), "nothing committed yet");

    deps.fail_before_commit = false;
    let out = process_object(&deps, BUCKET, &key, &etag).await.unwrap();
    assert_eq!(out, Outcome::Ingested { rows: 3 });
    assert_eq!(table_state(&deps).await, (1, Some("1".into())));
    assert_eq!(
        process_object(&deps, BUCKET, &key, &etag).await.unwrap(),
        Outcome::Duplicate(DupReason::AlreadyCompleted)
    );
}

#[tokio::test]
#[ignore]
async fn crash_between_commit_and_complete_does_not_commit_twice() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let mut deps = deps(ledger.clone(), &ns).await;
    let key = cloudtrail_key();
    let etag = put_object(
        &deps,
        &key,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;

    deps.fail_after_commit = true;
    assert!(process_object(&deps, BUCKET, &key, &etag).await.is_err());
    assert_eq!(table_state(&deps).await, (1, Some("1".into())));

    deps.fail_after_commit = false;
    let out = process_object(&deps, BUCKET, &key, &etag).await.unwrap();
    assert_eq!(out, Outcome::Duplicate(DupReason::AlreadyReferenced));
    assert_eq!(
        table_state(&deps).await,
        (1, Some("1".into())),
        "retry must see AlreadyReferenced and add no snapshot"
    );
}

#[tokio::test]
#[ignore]
async fn replay_after_completion_does_not_read_s3() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let deps = deps(ledger.clone(), &ns).await;
    let key = cloudtrail_key();
    let etag = put_object(
        &deps,
        &key,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;
    assert!(matches!(
        process_object(&deps, BUCKET, &key, &etag).await.unwrap(),
        Outcome::Ingested { .. }
    ));

    // Object gone: any GET would fail, so Duplicate proves the replay never reads S3.
    deps.s3
        .delete_object()
        .bucket(BUCKET)
        .key(&key)
        .send()
        .await
        .unwrap();
    assert_eq!(
        process_object(&deps, BUCKET, &key, &etag).await.unwrap(),
        Outcome::Duplicate(DupReason::AlreadyCompleted)
    );
    assert_eq!(table_state(&deps).await.1, Some("1".into()));
}

#[tokio::test]
#[ignore]
async fn empty_records_completes_without_writing() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let deps = deps(ledger.clone(), &ns).await;
    let key = cloudtrail_key();
    let etag = put_object(&deps, &key, gzip(br#"{"Records":[]}"#)).await;

    assert_eq!(
        process_object(&deps, BUCKET, &key, &etag).await.unwrap(),
        Outcome::Ingested { rows: 0 }
    );
    assert_eq!(
        table_state(&deps).await,
        (0, None),
        "no snapshot for an empty object"
    );
    assert_eq!(
        process_object(&deps, BUCKET, &key, &etag).await.unwrap(),
        Outcome::Duplicate(DupReason::AlreadyCompleted)
    );
}

use aws_lambda_events::event::sqs::SqsEvent;
use floe::handler::{Count, handle, handle_counted};

fn s3_record(bucket: &str, key: &str, etag: &str) -> String {
    format!(
        r#"{{"eventSource":"aws:s3","eventName":"ObjectCreated:Put",
        "s3":{{"bucket":{{"name":"{bucket}"}},"object":{{"key":"{key}","eTag":"{etag}"}}}}}}"#
    )
}

fn s3_body(bucket: &str, key: &str, etag: &str) -> String {
    format!(r#"{{"Records":[{}]}}"#, s3_record(bucket, key, etag))
}

/// SQS event from (messageId, body) pairs.
fn sqs_event(messages: &[(&str, String)]) -> SqsEvent {
    let records: Vec<_> = messages
        .iter()
        .map(|(id, body)| serde_json::json!({ "messageId": id, "body": body }))
        .collect();
    serde_json::from_value(serde_json::json!({ "Records": records })).unwrap()
}

fn failed_ids(out: &aws_lambda_events::event::sqs::SqsBatchResponse) -> Vec<String> {
    out.batch_item_failures
        .iter()
        .map(|f| f.item_identifier.clone())
        .collect()
}

#[tokio::test]
#[ignore]
async fn empty_batch_reports_no_failures() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let out = handle(&deps, sqs_event(&[])).await;
    assert!(out.batch_item_failures.is_empty());
}

#[tokio::test]
#[ignore]
async fn test_event_digest_and_good_object_are_acked() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let key = cloudtrail_key();
    let etag = put_object(
        &deps,
        &key,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;
    let digest = "AWSLogs/1/CloudTrail-Digest/us-east-1/2026/12/17/d.json.gz";
    put_object(&deps, digest, gzip(b"{}")).await;
    let insight = "AWSLogs/1/CloudTrail-Insight/us-east-1/2026/12/17/i.json.gz";
    put_object(&deps, insight, b"not even gzip".to_vec()).await;

    let event = sqs_event(&[
        (
            "m1",
            r#"{"Event":"s3:TestEvent","Bucket":"floe-test-src"}"#.into(),
        ),
        ("m2", s3_body(BUCKET, digest, "ed")),
        ("m3", s3_body(BUCKET, insight, "ei")),
        ("m4", s3_body(BUCKET, &key, &etag)),
    ]);
    let out = handle(&deps, event).await;
    assert!(
        out.batch_item_failures.is_empty(),
        "Digest/Insight skips and TestEvent are not failures (Insight is never read)"
    );
    assert_eq!(table_state(&deps).await.1, Some("1".into()));
}

#[tokio::test]
#[ignore]
async fn corrupt_gzip_fails_only_its_message() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let bad = cloudtrail_key();
    let bad_etag = put_object(&deps, &bad, b"not gzip at all".to_vec()).await;
    let good = cloudtrail_key();
    let etag = put_object(
        &deps,
        &good,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;

    let event = sqs_event(&[
        ("bad", s3_body(BUCKET, &bad, &bad_etag)),
        ("good", s3_body(BUCKET, &good, &etag)),
    ]);
    let out = handle(&deps, event).await;
    assert_eq!(failed_ids(&out), vec!["bad"]);
    assert_eq!(table_state(&deps).await.1, Some("1".into()));
}

#[tokio::test]
#[ignore]
async fn message_with_two_records_fails_whole_message_but_both_are_attempted() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let good = cloudtrail_key();
    let etag = put_object(
        &deps,
        &good,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;
    let missing = cloudtrail_key(); // never uploaded: GET fails

    let two = format!(
        r#"{{"Records":[{},{}]}}"#,
        s3_record(BUCKET, &missing, "e-m"),
        s3_record(BUCKET, &good, &etag),
    );
    let out = handle(&deps, sqs_event(&[("two", two)])).await;
    assert_eq!(failed_ids(&out), vec!["two"]);
    assert_eq!(
        table_state(&deps).await.1,
        Some("1".into()),
        "the good record still ingested"
    );
}

#[tokio::test]
#[ignore]
async fn failure_in_the_middle_reports_only_that_message() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let keys: Vec<String> = (0..3).map(|_| cloudtrail_key()).collect();
    let fixture = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");
    let etag0 = put_object(&deps, &keys[0], gzip(fixture)).await;
    let etag2 = put_object(&deps, &keys[2], gzip(fixture)).await;
    // keys[1] is never uploaded.
    let event = sqs_event(&[
        ("first", s3_body(BUCKET, &keys[0], &etag0)),
        ("second", s3_body(BUCKET, &keys[1], "e-2")),
        ("third", s3_body(BUCKET, &keys[2], &etag2)),
    ]);
    let out = handle(&deps, event).await;
    assert_eq!(failed_ids(&out), vec!["second"]);
}

/// Known dataset for `tests/verify.py` (5.2): one object of 3 records, replayed once, plus a
/// Digest key that must not produce rows. Prints the namespace so the caller can run verify.py.
#[tokio::test]
#[ignore]
async fn dataset_for_verify_py() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let key = cloudtrail_key();
    let etag = put_object(
        &deps,
        &key,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;
    let digest = "AWSLogs/1/CloudTrail-Digest/us-east-1/2026/12/17/v.json.gz";
    put_object(&deps, digest, gzip(b"{}")).await;
    // Same records under another key: their eventIDs repeat across two files (metric, not dedup).
    let other = cloudtrail_key();
    let etag_other = put_object(
        &deps,
        &other,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;

    let event = sqs_event(&[
        ("a", s3_body(BUCKET, &key, &etag)),
        ("b", s3_body(BUCKET, &key, &etag)),
        ("c", s3_body(BUCKET, digest, "ed")),
        ("d", s3_body(BUCKET, &other, &etag_other)),
    ]);
    assert!(failed_ids(&handle(&deps, event).await).is_empty());
    println!("E2E_VERIFY namespace={ns} table=cloudtrail rows=6 data_files=2");
}

/// 5.3: an external pyiceberg append lands between floe's table load and its commit.
/// The catalog rejects floe's commit, floe loads and checks the new version and commits again: both
/// writers' rows are kept, nothing is lost or duplicated. The `Err` + redelivery path is covered by the crash tests above.
#[tokio::test]
#[ignore]
async fn external_append_between_load_and_commit_keeps_all_rows() {
    let ns = unique_namespace();
    let mut deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let fixture = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");
    // Seed a snapshot first: with an empty table both writers have no base snapshot.
    let seed = cloudtrail_key();
    let seed_etag = put_object(&deps, &seed, gzip(fixture)).await;
    assert!(matches!(
        process_object(&deps, BUCKET, &seed, &seed_etag).await,
        Ok(Outcome::Ingested { rows: 3 })
    ));

    let key = cloudtrail_key();
    let etag = put_object(&deps, &key, gzip(fixture)).await;
    let ext_ns = ns.clone();
    let fired = std::sync::atomic::AtomicBool::new(false);
    deps.sink.before_commit = Some(Arc::new(move || {
        if !fired.swap(true, std::sync::atomic::Ordering::SeqCst) {
            pyiceberg("external_append.py", &ext_ns);
        }
    }));

    assert_eq!(
        process_object(&deps, BUCKET, &key, &etag).await.unwrap(),
        Outcome::Ingested { rows: 3 }
    );
    assert_eq!(
        table_state(&deps).await.1,
        Some("3".into()),
        "seed + external file + floe file"
    );
    println!("E2E_VERIFY namespace={ns} table=cloudtrail rows=7 data_files=3");
}

/// Runs a tests/*.py script against the table: another writer, on another Iceberg implementation.
fn pyiceberg(script: &str, namespace: &str) {
    let status = std::process::Command::new("uv")
        .args(["run", "--no-project", "--with", "pyiceberg[pyarrow,s3fs]"])
        .args(["--with", "pyiceberg-core", "python", "-I"])
        .arg(format!("{}/tests/{script}", env!("CARGO_MANIFEST_DIR")))
        .args([namespace, "cloudtrail"])
        .status()
        .expect("uv must be on PATH");
    assert!(status.success(), "{script} failed");
}

/// Deps whose S3 endpoint refuses connections (retries off): any GET fails with a network error.
async fn deps_with_dead_s3(ledger: Arc<dyn Ledger>, namespace: &str) -> Deps {
    let mut deps = deps(ledger, namespace).await;
    let conf = deps
        .s3
        .config()
        .to_builder()
        .endpoint_url("http://127.0.0.1:1")
        .retry_config(RetryConfig::disabled())
        .build();
    deps.s3 = aws_sdk_s3::Client::from_conf(conf);
    deps
}

/// True when the ledger still holds the object as pending (a redelivery would resume it).
async fn still_pending(ledger: &dyn Ledger, key: &str, etag: &str) -> bool {
    matches!(
        ledger
            .claim(&ledger_pk(BUCKET, key, etag), 1, "unused")
            .await
            .unwrap(),
        Claim::Resume { .. }
    )
}

#[tokio::test]
#[ignore]
async fn transient_s3_get_error_fails_message_and_leaves_ledger_pending() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let deps = deps_with_dead_s3(ledger.clone(), &ns).await;
    let key = cloudtrail_key();

    let out = handle(&deps, sqs_event(&[("m1", s3_body(BUCKET, &key, ETAG))])).await;
    assert_eq!(failed_ids(&out), vec!["m1"]);
    assert!(still_pending(&*ledger, &key, ETAG).await);
    assert_eq!(table_state(&deps).await, (0, None));
}

/// Overwrite after the notification: the old ETag is gone, so the GET is refused (412). The
/// overwrite's own notification ingests the new content; this one adds no file.
#[tokio::test]
#[ignore]
async fn overwritten_object_old_notification_is_superseded() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let deps = deps(ledger.clone(), &ns).await;
    let key = cloudtrail_key();
    let old_etag = put_object(
        &deps,
        &key,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;
    let new_etag = put_object(&deps, &key, gzip(&fifty_record_object())).await;
    assert_ne!(old_etag, new_etag);

    assert_eq!(
        process_object(&deps, BUCKET, &key, &old_etag)
            .await
            .unwrap(),
        Outcome::Duplicate(DupReason::Superseded)
    );
    assert_eq!(
        table_state(&deps).await,
        (0, None),
        "no snapshot and no data file"
    );
    assert!(
        still_pending(&*ledger, &key, &old_etag).await,
        "superseded entry stays pending, so a later notification for the same ETag can ingest"
    );

    assert_eq!(
        process_object(&deps, BUCKET, &key, &new_etag)
            .await
            .unwrap(),
        Outcome::Ingested { rows: 50 }
    );
    assert_eq!(table_state(&deps).await.1, Some("1".into()));
}

/// Redrive case: the old message and the overwrite's message come back in one batch. The old
/// one is acked as superseded and the new content is ingested once.
#[tokio::test]
#[ignore]
async fn superseded_message_is_acked_and_counted_while_its_overwrite_ingests() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let key = cloudtrail_key();
    let old_etag = put_object(
        &deps,
        &key,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;
    let new_etag = put_object(&deps, &key, gzip(&fifty_record_object())).await;
    let new_body = format!(
        r#"{{"Records":[{{"eventSource":"aws:s3","eventName":"ObjectCreated:Put",
        "s3":{{"bucket":{{"name":"{BUCKET}"}},"object":{{"key":"{key}","eTag":"{new_etag}"}}}}}}]}}"#
    );

    let (out, counts) = handle_counted(
        &deps,
        sqs_event(&[("old", s3_body(BUCKET, &key, &old_etag)), ("new", new_body)]),
    )
    .await;
    assert!(failed_ids(&out).is_empty());
    assert_eq!(
        counts,
        vec![Count {
            name: "DuplicateObjects",
            reason: "superseded"
        }]
    );
    assert_eq!(table_state(&deps).await.1, Some("1".into()));
    assert_eq!(total_records(&deps).await, Some("50".into()));
}

/// A -> B -> A. The first A's notification is superseded while B is current, and B's own is
/// superseded while A is current. The final A carries the first A's ETag, so its notification
/// must still ingest: the superseded entry must not have been completed.
#[tokio::test]
#[ignore]
async fn content_a_b_a_still_ingests_the_final_a() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let deps = deps(ledger.clone(), &ns).await;
    let key = cloudtrail_key();
    let a = gzip(include_bytes!(
        "../../floe-cloudtrail/tests/fixtures/three_records.json"
    ));
    let etag_a = put_object(&deps, &key, a.clone()).await;
    let etag_b = put_object(&deps, &key, gzip(&fifty_record_object())).await;
    assert_eq!(
        process_object(&deps, BUCKET, &key, &etag_a).await.unwrap(),
        Outcome::Duplicate(DupReason::Superseded)
    );
    assert!(still_pending(&*ledger, &key, &etag_a).await);

    assert_eq!(
        put_object(&deps, &key, a).await,
        etag_a,
        "same content, same ETag"
    );
    assert_eq!(
        process_object(&deps, BUCKET, &key, &etag_b).await.unwrap(),
        Outcome::Duplicate(DupReason::Superseded)
    );
    assert_eq!(
        process_object(&deps, BUCKET, &key, &etag_a).await.unwrap(),
        Outcome::Ingested { rows: 3 }
    );
    assert_eq!(table_state(&deps).await.1, Some("1".into()));
    assert_eq!(total_records(&deps).await, Some("3".into()));
}

/// Only a 412 means superseded: a GET that fails (object missing, 404) still fails the message.
#[tokio::test]
#[ignore]
async fn missing_object_with_notification_etag_still_fails() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let deps = deps(ledger.clone(), &ns).await;
    let key = cloudtrail_key();

    let out = handle(
        &deps,
        sqs_event(&[(
            "m1",
            s3_body(BUCKET, &key, "0123456789abcdef0123456789abcdef"),
        )]),
    )
    .await;
    assert_eq!(failed_ids(&out), vec!["m1"]);
    assert!(still_pending(&*ledger, &key, "0123456789abcdef0123456789abcdef").await);
}

/// An empty ETag in the notification sends no If-Match condition: the object is ingested.
#[tokio::test]
#[ignore]
async fn empty_etag_sends_no_condition() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let key = cloudtrail_key();
    put_object(
        &deps,
        &key,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;
    assert_eq!(
        process_object(&deps, BUCKET, &key, "").await.unwrap(),
        Outcome::Ingested { rows: 3 }
    );
}

/// The commit never happens (injected before `fast_append`): the message must come back.
#[tokio::test]
#[ignore]
async fn commit_error_fails_message_and_leaves_ledger_pending() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let mut deps = deps(ledger.clone(), &ns).await;
    let key = cloudtrail_key();
    let etag = put_object(
        &deps,
        &key,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;

    deps.fail_before_commit = true;
    let out = handle(&deps, sqs_event(&[("m1", s3_body(BUCKET, &key, &etag))])).await;
    assert_eq!(failed_ids(&out), vec!["m1"]);
    assert!(still_pending(&*ledger, &key, &etag).await);
    assert_eq!(table_state(&deps).await, (0, None));
}

/// Digest, Insight and TestEvent never GET: with a dead S3 any GET would fail the message.
#[tokio::test]
#[ignore]
async fn skip_makes_zero_gets() {
    let ns = unique_namespace();
    let deps = deps_with_dead_s3(Arc::new(MemoryLedger::default()), &ns).await;
    let digest = "AWSLogs/1/CloudTrail-Digest/us-east-1/2026/12/17/d.json.gz";
    let insight = "AWSLogs/1/CloudTrail-Insight/us-east-1/2026/12/17/i.json.gz";
    let event = sqs_event(&[
        (
            "t",
            r#"{"Event":"s3:TestEvent","Bucket":"floe-test-src"}"#.into(),
        ),
        ("d", s3_body(BUCKET, digest, "ed")),
        ("i", s3_body(BUCKET, insight, "ei")),
    ]);
    let out = handle(&deps, event).await;
    assert!(failed_ids(&out).is_empty());
}

/// Five messages, the first one's object is missing: only it fails, the other four ingest.
#[tokio::test]
#[ignore]
async fn five_messages_first_error_is_isolated() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let fixture = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");
    let keys: Vec<String> = (0..5).map(|_| cloudtrail_key()).collect();
    // keys[0] is never uploaded: its GET fails.
    let mut etags = vec!["e-0".to_string()];
    for key in &keys[1..] {
        etags.push(put_object(&deps, key, gzip(fixture)).await);
    }
    let messages: Vec<(String, String)> = keys
        .iter()
        .enumerate()
        .map(|(i, key)| (format!("m{i}"), s3_body(BUCKET, key, &etags[i])))
        .collect();
    let refs: Vec<(&str, String)> = messages
        .iter()
        .map(|(id, body)| (id.as_str(), body.clone()))
        .collect();

    let out = handle(&deps, sqs_event(&refs)).await;
    assert_eq!(failed_ids(&out), vec!["m0"]);
    assert_eq!(table_state(&deps).await.1, Some("4".into()));
}

/// Warm Sink (same `Deps` across invocations) after the table is dropped and recreated out of
/// band: the next object must still commit to the new table, with no cold start.
#[tokio::test]
#[ignore]
async fn warm_sink_commits_after_table_dropped_and_recreated() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let fixture = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");
    let first = cloudtrail_key();
    let etag = put_object(&deps, &first, gzip(fixture)).await;
    assert!(matches!(
        process_object(&deps, BUCKET, &first, &etag).await,
        Ok(Outcome::Ingested { rows: 3 })
    ));

    deps.sink.drop_table().await.unwrap();
    Sink::from_config(&Config {
        namespace: ns.clone(),
        ..local_config("unused")
    })
    .await
    .unwrap();

    let second = cloudtrail_key();
    let etag2 = put_object(&deps, &second, gzip(fixture)).await;
    assert_eq!(
        process_object(&deps, BUCKET, &second, &etag2)
            .await
            .unwrap(),
        Outcome::Ingested { rows: 3 }
    );
    assert_eq!(table_state(&deps).await.1, Some("1".into()));
}

/// Warm Sink and the table dropped with nobody recreating it: a cold start would bootstrap it
/// again, so the warm invocation must reload, find it missing, create it and commit once.
#[tokio::test]
#[ignore]
async fn warm_sink_recreates_a_dropped_table_and_commits() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let fixture = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");
    let first = cloudtrail_key();
    let etag = put_object(&deps, &first, gzip(fixture)).await;
    assert!(matches!(
        process_object(&deps, BUCKET, &first, &etag).await,
        Ok(Outcome::Ingested { rows: 3 })
    ));

    deps.sink.drop_table().await.unwrap();
    let second = cloudtrail_key();
    let etag2 = put_object(&deps, &second, gzip(fixture)).await;
    assert_eq!(
        process_object(&deps, BUCKET, &second, &etag2)
            .await
            .unwrap(),
        Outcome::Ingested { rows: 3 }
    );
    assert_eq!(table_state(&deps).await, (1, Some("1".into())));
}

fn fifty_record_object() -> Vec<u8> {
    let fixture: serde_json::Value = serde_json::from_slice(include_bytes!(
        "../../floe-cloudtrail/tests/fixtures/three_records.json"
    ))
    .unwrap();
    let records: Vec<serde_json::Value> = (0..50)
        .map(|i| {
            let mut r = fixture["Records"][0].clone();
            r["eventID"] = format!("00000000-0000-4000-8000-{i:012}").into();
            r
        })
        .collect();
    serde_json::to_vec(&serde_json::json!({ "Records": records })).unwrap()
}

/// 8b: one object of 50 records is one snapshot with exactly one data file holding 50 rows.
#[tokio::test]
#[ignore]
async fn object_with_50_records_commits_one_data_file() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let key = cloudtrail_key();
    let etag = put_object(&deps, &key, gzip(&fifty_record_object())).await;
    assert_eq!(
        process_object(&deps, BUCKET, &key, &etag).await.unwrap(),
        Outcome::Ingested { rows: 50 }
    );
    assert_eq!(table_state(&deps).await, (1, Some("1".into())));
}

/// 8b: skip and duplicate counters carry the right reason, one per affected record.
#[tokio::test]
#[ignore]
async fn counters_are_per_reason() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let good = cloudtrail_key();
    let etag = put_object(
        &deps,
        &good,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;
    let digest1 = "AWSLogs/1/CloudTrail-Digest/us-east-1/2026/12/17/d1.json.gz";
    let digest2 = "AWSLogs/1/CloudTrail-Digest/us-east-1/2026/12/17/d2.json.gz";
    let insight = "AWSLogs/1/CloudTrail-Insight/us-east-1/2026/12/17/i.json.gz";
    let event = sqs_event(&[
        ("g", s3_body(BUCKET, &good, &etag)),
        ("d1", s3_body(BUCKET, digest1, "e1")),
        ("d2", s3_body(BUCKET, digest2, "e2")),
        ("i", s3_body(BUCKET, insight, "ei")),
    ]);
    let (out, counts) = handle_counted(&deps, event).await;
    assert!(out.batch_item_failures.is_empty());
    assert_eq!(
        counts,
        vec![
            Count {
                name: "SkippedObjects",
                reason: "digest"
            },
            Count {
                name: "SkippedObjects",
                reason: "digest"
            },
            Count {
                name: "SkippedObjects",
                reason: "insight"
            },
        ]
    );

    let (_, counts) =
        handle_counted(&deps, sqs_event(&[("r", s3_body(BUCKET, &good, &etag))])).await;
    assert_eq!(
        counts,
        vec![Count {
            name: "DuplicateObjects",
            reason: "already_completed"
        }]
    );
}

fn two_days_object() -> Vec<u8> {
    gzip(
        br#"{"Records":[{"eventID":"a","eventTime":"2026-12-17T23:59:59Z"},{"eventID":"b","eventTime":"2026-12-18T00:00:01Z"}]}"#,
    )
}

/// 10: one object straddling midnight is one snapshot with one file per UTC day. A replay through
/// a fresh ledger (lost, or written by 0.1.0) needs the full check to see AlreadyReferenced.
#[tokio::test]
#[ignore]
async fn object_straddling_midnight_is_one_commit_with_a_file_per_day() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    assert_eq!(
        layout(&deps.sink.load().await.unwrap()).unwrap(),
        Layout::Day
    );
    let key = cloudtrail_key();
    let etag = put_object(&deps, &key, two_days_object()).await;
    assert_eq!(
        process_object(&deps, BUCKET, &key, &etag).await.unwrap(),
        Outcome::Ingested { rows: 2 }
    );
    assert_eq!(table_state(&deps).await, (1, Some("2".into())));

    let fresh_ledger = deps_with_fresh_ledger(&ns).await;
    assert_eq!(
        process_object(&fresh_ledger, BUCKET, &key, &etag)
            .await
            .unwrap(),
        Outcome::Duplicate(DupReason::AlreadyReferenced)
    );
    assert_eq!(table_state(&deps).await, (1, Some("2".into())));
}

async fn deps_with_fresh_ledger(ns: &str) -> Deps {
    let cfg = Config {
        namespace: ns.into(),
        full_duplicate_check: true,
        ..local_config("unused")
    };
    Deps::new(cfg, Arc::new(MemoryLedger::default()))
        .await
        .unwrap()
}

/// Creates the table the way floe did before partitioning (no spec), through the REST catalog.
async fn create_unpartitioned_table(namespace: &str, props: &[(&str, &str)]) {
    use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation};
    use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalogBuilder};
    use iceberg_storage_opendal::OpenDalResolvingStorageFactory;

    let table_props: HashMap<String, String> = props
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect();
    let props = HashMap::from([
        (
            REST_CATALOG_PROP_URI.to_string(),
            "http://localhost:8181".to_string(),
        ),
        ("s3.region".into(), "us-east-1".into()),
        ("s3.endpoint".into(), "http://localhost:9000".into()),
        ("s3.path-style-access".into(), "true".into()),
        ("s3.access-key-id".into(), "admin".into()),
        ("s3.secret-access-key".into(), "password".into()),
    ]);
    let cat = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()))
        .load("rest", props)
        .await
        .unwrap();
    let ns = NamespaceIdent::new(namespace.into());
    cat.create_namespace(&ns, HashMap::new()).await.unwrap();
    let schema =
        iceberg::arrow::arrow_schema_to_schema(&floe_cloudtrail::cloudtrail_schema()).unwrap();
    cat.create_table(
        &ns,
        TableCreation::builder()
            .name("cloudtrail".into())
            .schema(schema)
            .properties(table_props)
            .build(),
    )
    .await
    .unwrap();
}

/// 10: a table created before partitioning (no spec) keeps ingesting, one file per object.
#[tokio::test]
#[ignore]
async fn unpartitioned_table_keeps_working() {
    let ns = unique_namespace();
    create_unpartitioned_table(&ns, &[]).await;
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    assert_eq!(
        layout(&deps.sink.load().await.unwrap()).unwrap(),
        Layout::Unpartitioned
    );
    let key = cloudtrail_key();
    let etag = put_object(
        &deps,
        &key,
        gzip(include_bytes!(
            "../../floe-cloudtrail/tests/fixtures/three_records.json"
        )),
    )
    .await;
    assert_eq!(
        process_object(&deps, BUCKET, &key, &etag).await.unwrap(),
        Outcome::Ingested { rows: 3 }
    );
    assert_eq!(table_state(&deps).await, (1, Some("1".into())));
}

/// `total-records` of the current snapshot.
async fn total_records(deps: &Deps) -> Option<String> {
    let table = deps.sink.load().await.unwrap();
    let snap = table.metadata().current_snapshot()?.clone();
    snap.summary()
        .additional_properties
        .get("total-records")
        .cloned()
}

/// `n` uploaded objects of 3 records, as SQS (messageId, body) pairs.
async fn uploaded_messages(deps: &Deps, n: usize) -> Vec<(String, String)> {
    let fixture = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");
    let mut out = Vec::new();
    for i in 0..n {
        let key = cloudtrail_key();
        let etag = put_object(deps, &key, gzip(fixture)).await;
        out.push((format!("m{i}"), s3_body(BUCKET, &key, &etag)));
    }
    out
}

fn event_of(messages: &[(String, String)]) -> SqsEvent {
    let refs: Vec<(&str, String)> = messages
        .iter()
        .map(|(id, body)| (id.as_str(), body.clone()))
        .collect();
    sqs_event(&refs)
}

/// One SQS batch = one `fast_append`: 20 objects, one snapshot, all rows.
#[tokio::test]
#[ignore]
async fn batch_of_20_objects_is_one_snapshot() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let messages = uploaded_messages(&deps, 20).await;
    let out = handle(&deps, event_of(&messages)).await;
    assert!(failed_ids(&out).is_empty());
    assert_eq!(table_state(&deps).await.0, 1, "one snapshot for the batch");
    assert_eq!(total_records(&deps).await, Some("60".into()));
    println!("E2E_VERIFY namespace={ns} table=cloudtrail rows=60 data_files=20");
}

/// A message that names a broken object fails, also when another message names the same object, and
/// the objects prepared next to it do not.
#[tokio::test]
#[ignore]
async fn a_broken_object_fails_every_message_that_names_it_and_no_other() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let mut messages = uploaded_messages(&deps, 40).await;
    let key = cloudtrail_key();
    let etag = put_object(&deps, &key, b"not gzip".to_vec()).await;
    let body = s3_body(BUCKET, &key, &etag);
    messages.insert(7, ("bad1".into(), body.clone()));
    messages.push(("bad2".into(), body));
    let out = handle(&deps, event_of(&messages)).await;
    assert_eq!(failed_ids(&out), vec!["bad1", "bad2"]);
    assert_eq!(table_state(&deps).await.0, 1, "one snapshot for the batch");
    assert_eq!(total_records(&deps).await, Some("120".into()));
}

/// Objects over the whole memory budget fail alone, before they are unzipped, and not the batch.
#[tokio::test]
#[ignore]
async fn objects_larger_than_the_memory_budget_fail_alone() {
    let ns = unique_namespace();
    let mut cfg = local_config(&ns);
    cfg.memory_mb = 1; // The smallest budget: 32 MB of JSON.
    let deps = Deps::new(cfg, Arc::new(MemoryLedger::default()))
        .await
        .unwrap();
    let mut messages = uploaded_messages(&deps, 4).await;
    let mut big: serde_json::Value = serde_json::from_slice(THREE).unwrap();
    big["Records"][0]["requestParameters"] = serde_json::json!({ "padding": "x".repeat(36 << 20) });
    for i in 0..2 {
        big["Records"][0]["eventID"] = format!("big-{i}").into();
        let key = cloudtrail_key();
        let etag = put_object(&deps, &key, gzip(big.to_string().as_bytes())).await;
        messages.insert(i, (format!("big{i}"), s3_body(BUCKET, &key, &etag)));
    }
    let out = handle(&deps, event_of(&messages)).await;
    assert_eq!(failed_ids(&out), vec!["big0", "big1"]);
    assert_eq!(total_records(&deps).await, Some("12".into()));
}

/// Half the batch was committed but the ledger never completed (crash after commit). The
/// redelivered full batch drops the already-referenced files and commits the rest: no dupes.
#[tokio::test]
#[ignore]
async fn replay_of_half_committed_batch_adds_no_duplicates() {
    let ns = unique_namespace();
    let mut deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let messages = uploaded_messages(&deps, 20).await;

    deps.fail_after_commit = true;
    let out = handle(&deps, event_of(&messages[..10])).await;
    assert_eq!(
        failed_ids(&out).len(),
        10,
        "ledger not completed: redeliver"
    );
    assert_eq!(total_records(&deps).await, Some("30".into()));

    deps.fail_after_commit = false;
    let (out, counts) = handle_counted(&deps, event_of(&messages)).await;
    assert!(failed_ids(&out).is_empty());
    assert_eq!(
        total_records(&deps).await,
        Some("60".into()),
        "no duplicates"
    );
    assert_eq!(table_state(&deps).await.0, 2);
    let referenced = counts
        .iter()
        .filter(|c| c.reason == "already_referenced")
        .count();
    assert_eq!(referenced, 10);
    println!("E2E_VERIFY namespace={ns} table=cloudtrail rows=60 data_files=20");
}

/// A retry of a committed object looks at the table before it reads or writes anything, so it cannot
/// replace a data file that the table has. Shown with the objects gone: reading them would fail.
#[tokio::test]
#[ignore]
async fn retry_of_a_committed_object_does_not_write_its_file_again() {
    let ns = unique_namespace();
    let mut deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let messages = uploaded_messages(&deps, 5).await;
    deps.fail_after_commit = true;
    assert_eq!(
        failed_ids(&handle(&deps, event_of(&messages)).await).len(),
        5
    );
    deps.fail_after_commit = false;
    for (_, body) in &messages {
        let key = object_of(body).key;
        let delete = deps.s3.delete_object().bucket(BUCKET).key(key);
        delete.send().await.unwrap();
    }

    let (out, counts) = handle_counted(&deps, event_of(&messages)).await;
    assert!(failed_ids(&out).is_empty());
    assert!(counts.iter().all(|c| c.reason == "already_referenced"));
    assert_eq!(counts.len(), 5);
    assert_eq!(total_records(&deps).await, Some("15".into()));
}

/// Several cold starts at once on a new namespace: every one starts, whoever creates the table.
#[tokio::test]
#[ignore]
async fn simultaneous_cold_starts_all_start() {
    let ns = unique_namespace();
    let starts = (0..8).map(|_| {
        let cfg = Config {
            namespace: ns.clone(),
            ..local_config("unused")
        };
        tokio::spawn(async move { Sink::from_config(&cfg).await.map(|_| ()) })
    });
    for start in starts.collect::<Vec<_>>() {
        start.await.unwrap().unwrap();
    }
}

/// New tables carry the commit retry properties that `Sink::commit_batch` reads.
#[tokio::test]
#[ignore]
async fn new_table_has_commit_retry_properties() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let table = deps.sink.load().await.unwrap();
    let props = table.metadata().properties();
    assert_eq!(
        props.get("commit.retry.num-retries"),
        Some(&"10".to_string())
    );
    assert_eq!(
        props.get("commit.retry.min-wait-ms"),
        Some(&"100".to_string())
    );
    assert_eq!(props.get("floe.schema-version"), Some(&"1".to_string()));
}

// Duplicate check against commits made after the batch started (docs/design.md 8.8).

const THREE: &[u8] = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");

/// One delivery up to its commit: the table loaded first, then claim, read and write.
async fn prepared(deps: &Deps, key: &str, etag: &str) -> (iceberg::table::Table, FileSet) {
    let base = deps.sink.load().await.unwrap();
    let out = prepare_object(deps, &base, BUCKET, key, etag, true).await;
    let Ok(Prepared::Written { set, .. }) = out else {
        panic!("expected written files");
    };
    (base, set)
}

/// Runs async code to the end from a (sync) `before_commit` hook, on a thread of its own.
fn block_in_hook<F: Future<Output = ()>>(f: impl FnOnce() -> F + Send) {
    std::thread::scope(|s| {
        let run = move || {
            let mut rt = tokio::runtime::Builder::new_current_thread();
            rt.enable_all().build().unwrap().block_on(f())
        };
        s.spawn(run).join().unwrap();
    });
}

/// Deletes every manifest of the current snapshot from S3, so reading any of them is an error.
async fn delete_current_manifests(deps: &Deps) {
    let table = deps.sink.load().await.unwrap();
    let snapshot = table.metadata().current_snapshot().unwrap();
    let list = table.manifest_list_reader(snapshot).load().await.unwrap();
    for m in list.entries() {
        table.file_io().delete(&m.manifest_path).await.unwrap();
    }
}

/// The cost fix: new objects commit without reading the manifests of earlier commits, also when the
/// batch carries the same object twice. A resumed object does read them, and fails here.
#[tokio::test]
#[ignore]
async fn new_objects_do_not_read_old_manifests() {
    let ns = unique_namespace();
    let mut deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let seed = uploaded_messages(&deps, 1).await;
    assert!(failed_ids(&handle(&deps, event_of(&seed)).await).is_empty());
    delete_current_manifests(&deps).await;

    let mut twice = uploaded_messages(&deps, 1).await;
    twice.push(("again".into(), twice[0].1.clone()));
    assert!(failed_ids(&handle(&deps, event_of(&twice)).await).is_empty());
    assert_eq!(table_state(&deps).await, (2, Some("2".into())));

    let crashed = uploaded_messages(&deps, 1).await;
    deps.fail_before_commit = true;
    handle(&deps, event_of(&crashed)).await;
    deps.fail_before_commit = false;
    let resumed = handle(&deps, event_of(&crashed)).await;
    assert_eq!(failed_ids(&resumed), vec!["m0"], "a resume checks them all");
}

/// Two deliveries of one object at once: A claims first (new), B second (resume). Whoever commits
/// second finds the file.
#[tokio::test]
#[ignore]
async fn concurrent_deliveries_commit_once_in_either_order() {
    for a_first in [true, false] {
        let ns = unique_namespace();
        let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
        let key = cloudtrail_key();
        let etag = put_object(&deps, &key, gzip(THREE)).await;
        let a = prepared(&deps, &key, &etag).await;
        let b = prepared(&deps, &key, &etag).await;
        let resumed = (a.1.resumed.is_some(), b.1.resumed.is_some());
        assert_eq!(resumed, (false, true), "A is new, B resumes");

        let (first, second) = if a_first { (a, b) } else { (b, a) };
        let out = deps.sink.commit(&first.0, first.1).await;
        assert_eq!(out.unwrap(), CommitOutcome::Committed);
        let out = deps.sink.commit(&second.0, second.1).await;
        assert_eq!(out.unwrap(), CommitOutcome::AlreadyReferenced);
        assert_eq!(table_state(&deps).await, (1, Some("1".into())));
    }
}

/// The narrowest race: B commits the same object after A checked the table and before A commits.
/// The catalog must reject A, whose second check then finds the file.
#[tokio::test]
#[ignore]
async fn duplicate_committed_between_check_and_commit_is_caught() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let mut deps = deps(ledger.clone(), &ns).await;
    // With and without a snapshot to start from: the commit requirement differs.
    for round in 1..=2 {
        let key = cloudtrail_key();
        let etag = put_object(&deps, &key, gzip(THREE)).await;
        let (base, set) = prepared(&deps, &key, &etag).await;
        let (ledger, hook_ns) = (ledger.clone(), ns.clone());
        deps.sink.before_commit = Some(Arc::new(move || {
            let (ledger, ns, key, etag) = (ledger.clone(), &hook_ns, &key, &etag);
            block_in_hook(|| async move {
                let b = crate::deps(ledger, ns).await;
                let out = process_object(&b, BUCKET, key, etag).await.unwrap();
                assert_eq!(out, Outcome::Ingested { rows: 3 });
            })
        }));
        let out = deps.sink.commit_batch(&base, false, &[set]).await;
        let out = out.unwrap();
        assert_eq!((out.attempts, out.conflicts), (1, 1));
        assert_eq!(out.found, vec![Some(Found::Own)]);
        assert_eq!(
            table_state(&deps).await,
            (round, Some(round.to_string())),
            "only B's commit"
        );
    }
}

/// A is new and slow. B commits the same object and `OPTIMIZE` then rewrites B's file, so its path is
/// no longer live when A checks. The commits in between still show it.
#[tokio::test]
#[ignore]
async fn optimize_between_base_and_commit_does_not_hide_a_duplicate() {
    let ns = unique_namespace();
    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let key = cloudtrail_key();
    let etag = put_object(&deps, &key, gzip(THREE)).await;
    let other = cloudtrail_key();
    let other_etag = put_object(&deps, &other, gzip(THREE)).await;
    let a = prepared(&deps, &key, &etag).await;
    let unrelated = prepared(&deps, &other, &other_etag).await;

    let b = process_object(&deps, BUCKET, &key, &etag).await.unwrap();
    assert_eq!(b, Outcome::Ingested { rows: 3 });
    pyiceberg("external_rewrite.py", &ns);
    // The second rewrite drops the removed entry from the current snapshot: only an older one has it.
    pyiceberg("external_rewrite.py", &ns);

    let out = deps.sink.commit(&a.0, a.1).await.unwrap();
    assert_eq!(out, CommitOutcome::AlreadyReferenced);
    assert_eq!(total_records(&deps).await, Some("3".into()));
    let (base, set) = unrelated;
    let out = deps.sink.commit(&base, set).await.unwrap();
    assert_eq!(out, CommitOutcome::Committed, "OPTIMIZE hides nothing else");
    println!("E2E_VERIFY namespace={ns} table=cloudtrail rows=6 data_files=2");
}

/// Crash after the commit, `OPTIMIZE`, more commits, then the retry: the removed entry of the old
/// path is still in the table, so the retry does not add the rows again.
#[tokio::test]
#[ignore]
async fn retry_after_crash_and_optimize_adds_no_duplicate() {
    let ns = unique_namespace();
    let mut deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let crashed = uploaded_messages(&deps, 1).await;
    deps.fail_after_commit = true;
    handle(&deps, event_of(&crashed)).await;
    deps.fail_after_commit = false;
    pyiceberg("external_rewrite.py", &ns);
    let later = uploaded_messages(&deps, 1).await;
    assert!(failed_ids(&handle(&deps, event_of(&later)).await).is_empty());

    let (out, counts) = handle_counted(&deps, event_of(&crashed)).await;
    assert!(failed_ids(&out).is_empty());
    assert_eq!(counts[0].reason, "already_referenced");
    assert_eq!(total_records(&deps).await, Some("6".into()));
}

/// The same with a second `OPTIMIZE` before the retry. It drops the removed entry from the current
/// snapshot, so only the snapshots since the crashed attempt still show the commit.
#[tokio::test]
#[ignore]
async fn retry_after_crash_and_two_optimizes_adds_no_duplicate() {
    let ns = unique_namespace();
    let mut deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let crashed = uploaded_messages(&deps, 1).await;
    deps.fail_after_commit = true;
    handle(&deps, event_of(&crashed)).await;
    deps.fail_after_commit = false;
    pyiceberg("external_rewrite.py", &ns);
    pyiceberg("external_rewrite.py", &ns);
    let later = uploaded_messages(&deps, 1).await;
    assert!(failed_ids(&handle(&deps, event_of(&later)).await).is_empty());

    let (out, counts) = handle_counted(&deps, event_of(&crashed)).await;
    assert!(failed_ids(&out).is_empty());
    assert_eq!(counts[0].reason, "already_referenced");
    assert_eq!(total_records(&deps).await, Some("6".into()));
}

/// An object in the table and not in the ledger (lost ledger, or 0.1.0), after two `OPTIMIZE`: the
/// retained snapshots still show it to reconcile's check.
#[tokio::test]
#[ignore]
async fn reconciled_object_is_found_after_two_optimizes() {
    let ns = unique_namespace();
    let first = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let messages = uploaded_messages(&first, 1).await;
    assert!(failed_ids(&handle(&first, event_of(&messages)).await).is_empty());
    pyiceberg("external_rewrite.py", &ns);
    pyiceberg("external_rewrite.py", &ns);

    let lost = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let body = marked(&messages[0].1);
    let (out, counts) = handle_counted(&lost, sqs_event(&[("m", body)])).await;
    assert!(failed_ids(&out).is_empty());
    assert_eq!(counts[0].reason, "already_referenced");
    assert_eq!(total_records(&lost).await, Some("3".into()));
}

/// The table is replaced between the batch's first load and its commit, before or after the commit
/// loads it. The files belong to the old table: the attempt fails and the retry ingests.
#[tokio::test]
#[ignore]
async fn table_recreated_during_the_batch_fails_and_the_retry_ingests() {
    for after_load in [false, true] {
        let ns = unique_namespace();
        let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
        let mut deps = deps(ledger.clone(), &ns).await;
        let seed = uploaded_messages(&deps, 1).await;
        assert!(failed_ids(&handle(&deps, event_of(&seed)).await).is_empty());
        let key = cloudtrail_key();
        let etag = put_object(&deps, &key, gzip(THREE)).await;
        let (base, set) = prepared(&deps, &key, &etag).await;
        if after_load {
            let hook_ns = ns.clone();
            deps.sink.before_commit = Some(Arc::new(move || {
                block_in_hook(|| async {
                    let other = crate::deps(Arc::new(MemoryLedger::default()), &hook_ns).await;
                    other.sink.drop_table().await.unwrap();
                    other.sink.load().await.unwrap();
                })
            }));
        } else {
            deps.sink.drop_table().await.unwrap();
        }
        let out = deps.sink.commit_batch(&base, false, &[set]).await;
        assert!(matches!(out, Err(SinkError::TableReplaced)), "{out:?}");
        assert_eq!(table_state(&deps).await, (0, None));

        deps.sink.before_commit = None;
        let out = process_object(&deps, BUCKET, &key, &etag).await.unwrap();
        assert_eq!(out, Outcome::Ingested { rows: 3 });
        assert_eq!(table_state(&deps).await, (1, Some("1".into())));
    }
}

/// Someone else commits before every attempt: floe stops after the table's configured retries and
/// the message comes back.
#[tokio::test]
#[ignore]
async fn commit_gives_up_after_the_configured_retries() {
    let ns = unique_namespace();
    create_unpartitioned_table(&ns, &[("commit.retry.num-retries", "2")]).await;
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let mut deps = deps(ledger.clone(), &ns).await;
    let key = cloudtrail_key();
    let etag = put_object(&deps, &key, gzip(THREE)).await;
    let attempts = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let (seen, hook_ns) = (attempts.clone(), ns.clone());
    deps.sink.before_commit = Some(Arc::new(move || {
        seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        block_in_hook(|| async {
            let other = crate::deps(Arc::new(MemoryLedger::default()), &hook_ns).await;
            let messages = uploaded_messages(&other, 1).await;
            handle(&other, event_of(&messages)).await;
        })
    }));
    let out = handle(&deps, sqs_event(&[("m1", s3_body(BUCKET, &key, &etag))])).await;
    assert_eq!(failed_ids(&out), vec!["m1"]);
    assert_eq!(attempts.load(std::sync::atomic::Ordering::SeqCst), 3);
    assert!(still_pending(&*ledger, &key, &etag).await);
    assert_eq!(table_state(&deps).await.1, Some("3".into()));
}

/// Four Lambdas get overlapping batches at the same time, every object twice: each lands once.
#[tokio::test]
#[ignore]
async fn overlapping_concurrent_batches_ingest_each_object_once() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let deps = deps(ledger.clone(), &ns).await;
    let messages = uploaded_messages(&deps, 12).await;
    std::thread::scope(|s| {
        for worker in 0..4 {
            let (ledger, ns, messages) = (ledger.clone(), &ns, &messages);
            s.spawn(move || {
                block_in_hook(|| async move {
                    let deps = crate::deps(ledger, ns).await;
                    // 3 batches of 2 per worker, offset so that two workers share each object.
                    for batch in 0..3 {
                        let at = (worker * 3 + batch * 2) % 12;
                        let batch = [messages[at].clone(), messages[(at + 1) % 12].clone()];
                        let out = handle(&deps, event_of(&batch)).await;
                        assert!(failed_ids(&out).is_empty());
                    }
                })
            });
        }
    });
    // Whatever the overlap left out, then a full replay.
    for _ in 0..2 {
        assert!(failed_ids(&handle(&deps, event_of(&messages)).await).is_empty());
    }
    assert_eq!(total_records(&deps).await, Some("36".into()));
    println!("E2E_VERIFY namespace={ns} table=cloudtrail rows=36 data_files=12");
}

/// The same body with the mark that reconcile adds.
fn marked(body: &str) -> String {
    let mut v: serde_json::Value = serde_json::from_str(body).unwrap();
    v[floe::handler::CHECK_TABLE] = true.into();
    v.to_string()
}

/// The ledger was lost (or the object came from 0.1.0): reconcile sends objects that are already in
/// the table. They are recognised without reading them again, also when `OPTIMIZE` has rewritten
/// their files, and the ledger learns them. A really missed object of the same batch is ingested.
#[tokio::test]
#[ignore]
async fn reconciled_object_already_in_the_table_is_not_ingested_again() {
    for optimized in [false, true] {
        let ns = unique_namespace();
        let first = deps(Arc::new(MemoryLedger::default()), &ns).await;
        let known = uploaded_messages(&first, 2).await;
        assert!(failed_ids(&handle(&first, event_of(&known)).await).is_empty());
        if optimized {
            pyiceberg("external_rewrite.py", &ns);
            let later = uploaded_messages(&first, 1).await;
            handle(&first, event_of(&later)).await;
        }
        let rows: u32 = total_records(&first).await.unwrap().parse().unwrap();

        // Without the source objects any GET fails: the known ones must be recognised before that.
        for (_, body) in &known {
            let Ok(floe::handler::Plan::Objects(o)) = floe::handler::plan(body) else {
                panic!("expected objects");
            };
            let delete = first.s3.delete_object().bucket(BUCKET).key(&o[0].key);
            delete.send().await.unwrap();
        }

        let ledger = Arc::new(MemoryLedger::default());
        let deps = deps(ledger.clone(), &ns).await;
        let missed = uploaded_messages(&deps, 1).await;
        let batch = [
            ("known0".to_string(), marked(&known[0].1)),
            ("missed".to_string(), marked(&missed[0].1)),
            ("known1".to_string(), marked(&known[1].1)),
        ];
        let (out, counts) = handle_counted(&deps, event_of(&batch)).await;
        assert!(failed_ids(&out).is_empty());
        let reasons: Vec<_> = counts.iter().map(|c| c.reason).collect();
        assert_eq!(reasons, vec!["already_referenced"; 2], "{optimized}");
        assert_eq!(total_records(&deps).await, Some((rows + 3).to_string()));

        // Completed in the new ledger: the next reconcile does not send them again.
        let pks: Vec<String> = batch
            .iter()
            .map(|(_, body)| {
                let Ok(floe::handler::Plan::Objects(o)) = floe::handler::plan(body) else {
                    panic!("expected objects");
                };
                ledger_pk(&o[0].bucket, &o[0].key, &o[0].etag)
            })
            .collect();
        let entries = ledger.entries(&pks).await.unwrap();
        assert!(pks.iter().all(|pk| entries.get(pk) == Some(&true)));
    }
}

/// The table check must fail the message, not guess, when the table cannot be read.
#[tokio::test]
#[ignore]
async fn reconciled_object_fails_when_the_table_cannot_be_checked() {
    let ns = unique_namespace();
    let first = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let known = uploaded_messages(&first, 1).await;
    handle(&first, event_of(&known)).await;
    delete_current_manifests(&first).await;

    let deps = deps(Arc::new(MemoryLedger::default()), &ns).await;
    let batch = [("m0".to_string(), marked(&known[0].1))];
    let out = handle(&deps, event_of(&batch)).await;
    assert_eq!(failed_ids(&out), vec!["m0"]);
    assert_eq!(table_state(&deps).await.0, 1, "nothing was committed");
}

// Small objects that share their Parquet files (`FLOE_MERGE_BELOW_KB`, docs/design.md 8.10).

async fn merging_deps(ledger: Arc<dyn Ledger>, namespace: &str) -> Deps {
    let mut deps = deps(ledger, namespace).await;
    deps.merge_below = 256 * 1024;
    deps
}

/// Uploads the object and returns its notification, which says the size as S3 does.
async fn put_sized(deps: &Deps, key: &str, body: Vec<u8>) -> String {
    let size = body.len();
    let etag = put_object(deps, key, body).await;
    let mut v: serde_json::Value = serde_json::from_str(&s3_body(BUCKET, key, &etag)).unwrap();
    v["Records"][0]["s3"]["object"]["size"] = size.into();
    v.to_string()
}

/// `n` small objects of 3 records each.
async fn small_messages(deps: &Deps, n: usize) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for i in 0..n {
        let body = put_sized(deps, &cloudtrail_key(), gzip(THREE)).await;
        out.push((format!("m{i}"), body));
    }
    out
}

fn object_of(body: &str) -> floe::handler::ObjectRef {
    let Ok(floe::handler::Plan::Objects(mut o)) = floe::handler::plan(body) else {
        panic!("expected objects");
    };
    o.remove(0)
}

/// Rows in the table per source key, read from the data files.
async fn rows_per_key(deps: &Deps) -> HashMap<String, usize> {
    use arrow_array::cast::AsArray;
    use futures::TryStreamExt;
    let table = deps.sink.load().await.unwrap();
    let scan = table.scan().select(["_floe_source_key"]).build().unwrap();
    let batches: Vec<_> = scan.to_arrow().await.unwrap().try_collect().await.unwrap();
    let mut out = HashMap::new();
    for key in batches.iter().flat_map(|b| b.column(0).as_string::<i32>()) {
        *out.entry(key.unwrap().to_string()).or_default() += 1;
    }
    out
}

/// Every one of these objects is in the table exactly once, and nothing else is.
async fn assert_once_each(deps: &Deps, messages: &[(String, String)]) {
    let want: HashMap<String, usize> = messages
        .iter()
        .map(|(_, body)| (object_of(body).key, 3))
        .collect();
    assert_eq!(rows_per_key(deps).await, want);
}

async fn data_files(deps: &Deps) -> String {
    table_state(deps).await.1.unwrap()
}

#[tokio::test]
#[ignore]
async fn small_objects_of_a_batch_share_one_file() {
    let ns = unique_namespace();
    let deps = merging_deps(Arc::new(MemoryLedger::default()), &ns).await;
    let messages = small_messages(&deps, 20).await;
    let (out, counts) = handle_counted(&deps, event_of(&messages)).await;
    assert!(failed_ids(&out).is_empty() && counts.is_empty());
    assert_eq!(table_state(&deps).await, (1, Some("1".into())));
    assert_once_each(&deps, &messages).await;

    let (out, counts) = handle_counted(&deps, event_of(&messages)).await;
    assert!(failed_ids(&out).is_empty());
    assert_eq!(counts.len(), 20);
    assert!(counts.iter().all(|c| c.reason == "already_completed"));
    assert_eq!(table_state(&deps).await.0, 1);
    println!("E2E_VERIFY namespace={ns} table=cloudtrail rows=60 data_files=1");
}

/// Larger objects, a single small one and objects without a size keep a file each. A shared file is
/// split by day, and an object without events is only completed.
#[tokio::test]
#[ignore]
async fn only_small_objects_share_a_file_and_there_is_one_per_day() {
    let ns = unique_namespace();
    let ledger = Arc::new(MemoryLedger::default());
    let mut deps = merging_deps(ledger.clone(), &ns).await;
    let mut messages = small_messages(&deps, 1).await;
    let limit = object_of(&messages[0].1).size.unwrap();
    deps.merge_below = limit;
    assert!(failed_ids(&handle(&deps, event_of(&messages)).await).is_empty());
    assert!(
        !still_pending(
            &*ledger,
            &object_of(&messages[0].1).key,
            &object_of(&messages[0].1).etag
        )
        .await
    );
    assert_eq!(data_files(&deps).await, "1");

    messages = small_messages(&deps, 3).await;
    let empty = put_sized(&deps, &cloudtrail_key(), gzip(br#"{"Records":[]}"#)).await;
    let days = put_sized(&deps, &cloudtrail_key(), two_days_object()).await;
    let large = put_sized(&deps, &cloudtrail_key(), gzip(&fifty_record_object())).await;
    assert!(object_of(&large).size.unwrap() > limit);
    let unsized_ = uploaded_messages(&deps, 1).await.remove(0).1;
    for (id, body) in [
        ("empty", empty),
        ("days", days),
        ("large", large),
        ("unsized", unsized_),
    ] {
        messages.push((id.into(), body));
    }
    assert!(failed_ids(&handle(&deps, event_of(&messages)).await).is_empty());
    // One before; the shared one for each of the two days; the large one; the one without a size.
    assert_eq!(table_state(&deps).await, (2, Some("5".into())));
    assert_eq!(
        total_records(&deps).await,
        Some((3 + 9 + 2 + 50 + 3).to_string())
    );
    let (_, counts) = handle_counted(&deps, event_of(&messages)).await;
    assert_eq!(counts.len(), 7);
    assert!(counts.iter().all(|c| c.reason == "already_completed"));
}

/// Crash before or after the commit of a shared file. The retry comes in other batches, and finds the
/// option on or off.
#[tokio::test]
#[ignore]
async fn a_crash_around_the_commit_of_a_shared_file_loses_and_repeats_nothing() {
    for after in [false, true] {
        for still_on in [false, true] {
            let ns = unique_namespace();
            let mut deps = merging_deps(Arc::new(MemoryLedger::default()), &ns).await;
            let mut messages = small_messages(&deps, 4).await;
            (deps.fail_before_commit, deps.fail_after_commit) = (!after, after);
            assert_eq!(
                failed_ids(&handle(&deps, event_of(&messages)).await).len(),
                4
            );
            (deps.fail_before_commit, deps.fail_after_commit) = (false, false);
            if !still_on {
                deps.merge_below = 0;
            }
            messages.extend(small_messages(&deps, 2).await);
            let mut referenced = 0;
            // Each retry comes with one new object.
            for batch in [[0, 1, 4], [2, 3, 5]] {
                let batch = batch.map(|i| messages[i].clone());
                let (out, counts) = handle_counted(&deps, event_of(&batch)).await;
                assert!(failed_ids(&out).is_empty());
                referenced += counts
                    .iter()
                    .filter(|c| c.reason == "already_referenced")
                    .count();
            }
            assert_eq!(referenced, if after { 4 } else { 0 });
            assert_once_each(&deps, &messages).await;
        }
    }
}

/// The same crash after the commit, and two `OPTIMIZE` before the retry.
#[tokio::test]
#[ignore]
async fn a_shared_file_is_found_after_two_optimizes() {
    let ns = unique_namespace();
    let mut deps = merging_deps(Arc::new(MemoryLedger::default()), &ns).await;
    let messages = small_messages(&deps, 3).await;
    deps.fail_after_commit = true;
    handle(&deps, event_of(&messages)).await;
    deps.fail_after_commit = false;
    pyiceberg("external_rewrite.py", &ns);
    pyiceberg("external_rewrite.py", &ns);
    let (out, counts) = handle_counted(&deps, event_of(&messages)).await;
    assert!(failed_ids(&out).is_empty());
    assert_eq!(counts.len(), 3);
    assert!(counts.iter().all(|c| c.reason == "already_referenced"));
    assert_once_each(&deps, &messages).await;
}

/// An object that cannot be read or was overwritten recorded the shared path in the ledger. The file
/// must not be committed without it, or its retry would take it as ingested.
#[tokio::test]
#[ignore]
async fn an_object_that_cannot_join_the_shared_file_is_not_taken_as_ingested() {
    let ns = unique_namespace();
    let deps = merging_deps(Arc::new(MemoryLedger::default()), &ns).await;
    let mut messages = small_messages(&deps, 3).await;
    let broken = put_sized(&deps, &cloudtrail_key(), b"not gzip".to_vec()).await;
    messages.push(("broken".into(), broken));
    for _ in 0..2 {
        let out = handle(&deps, event_of(&messages)).await;
        assert_eq!(failed_ids(&out), vec!["broken"]);
    }
    messages.pop();
    assert_once_each(&deps, &messages).await;

    // A -> B -> A: the notification of the first A finds B; the one of the last A ingests it.
    let key = cloudtrail_key();
    let a = put_sized(&deps, &key, gzip(THREE)).await;
    put_object(&deps, &key, gzip(&fifty_record_object())).await;
    let mut more = small_messages(&deps, 2).await;
    more.push(("a".into(), a.clone()));
    let (out, counts) = handle_counted(&deps, event_of(&more)).await;
    assert!(failed_ids(&out).is_empty());
    let reasons: Vec<_> = counts.iter().map(|c| c.reason).collect();
    assert_eq!(reasons, vec!["superseded"]);
    assert_eq!(put_sized(&deps, &key, gzip(THREE)).await, a, "same content");
    let out = handle(&deps, event_of(&[("a".into(), a)])).await;
    assert!(failed_ids(&out).is_empty());
    messages.extend(more);
    assert_once_each(&deps, &messages).await;
}

/// Another Lambda commits one of the objects by itself right before the shared file is committed.
#[tokio::test]
#[ignore]
async fn an_object_committed_by_itself_in_between_is_not_repeated() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let mut deps = merging_deps(ledger.clone(), &ns).await;
    let messages = small_messages(&deps, 4).await;
    let (hook_ns, taken) = (ns.clone(), object_of(&messages[2].1));
    deps.sink.before_commit = Some(Arc::new(move || {
        let (ledger, ns, o) = (ledger.clone(), &hook_ns, &taken);
        block_in_hook(|| async move {
            let other = crate::deps(ledger, ns).await;
            process_object(&other, BUCKET, &o.key, &o.etag)
                .await
                .unwrap();
        })
    }));
    let (out, counts) = handle_counted(&deps, event_of(&messages)).await;
    assert!(failed_ids(&out).is_empty());
    let reasons: Vec<_> = counts.iter().map(|c| c.reason).collect();
    assert_eq!(reasons, vec!["already_completed"]);
    assert_once_each(&deps, &messages).await;
    assert_eq!(data_files(&deps).await, "4", "the others went alone");
}

/// What the real ledger does when the answer to a claim is lost: the SDK sends it again and gets back
/// the entry that it has just written, or the claim ends in an error with the entry written.
struct LostAnswer {
    ledger: MemoryLedger,
    left: std::sync::atomic::AtomicUsize,
    error: bool,
}

#[async_trait::async_trait]
impl Ledger for LostAnswer {
    async fn claim(
        &self,
        pk: &str,
        at: i64,
        path: &str,
    ) -> Result<Claim, floe::ledger::LedgerError> {
        let claim = self.ledger.claim(pk, at, path).await?;
        if self.left.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) != 2 {
            return Ok(claim);
        }
        if self.error {
            return Err(floe::ledger::LedgerError::Backend("timeout".into()));
        }
        self.ledger.claim(pk, at, path).await
    }
    async fn complete(&self, pk: &str) -> Result<(), floe::ledger::LedgerError> {
        self.ledger.complete(pk).await
    }
    async fn entries(
        &self,
        pks: &[String],
    ) -> Result<HashMap<String, bool>, floe::ledger::LedgerError> {
        self.ledger.entries(pks).await
    }
}

#[tokio::test]
#[ignore]
async fn a_claim_with_a_lost_answer_does_not_lose_the_object() {
    for error in [false, true] {
        let ns = unique_namespace();
        let ledger = LostAnswer {
            ledger: MemoryLedger::default(),
            left: 1000.into(),
            error,
        };
        let ledger = Arc::new(ledger);
        let mut deps = merging_deps(ledger.clone(), &ns).await;
        let messages = small_messages(&deps, 3).await;
        // The second claim of the batch.
        ledger.left.store(3, std::sync::atomic::Ordering::SeqCst);
        // The commit gets in and the Lambda dies: the retry relies on what the ledger says.
        deps.fail_after_commit = true;
        handle(&deps, event_of(&messages)).await;
        ledger.left.store(1000, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(data_files(&deps).await, if error { "3" } else { "1" });
        deps.fail_after_commit = false;
        let out = handle(&deps, event_of(&messages)).await;
        assert!(failed_ids(&out).is_empty());
        assert_once_each(&deps, &messages).await;
    }
}

/// Without the ledger, the names of the files say nothing about the objects of a shared one: the rows
/// do, also after `OPTIMIZE`. For reconcile, and for any object under the forced check.
#[tokio::test]
#[ignore]
async fn objects_of_a_shared_file_are_recognised_without_the_ledger() {
    for forced in [false, true] {
        let ns = unique_namespace();
        let first = merging_deps(Arc::new(MemoryLedger::default()), &ns).await;
        let mut messages = small_messages(&first, 3).await;
        assert!(failed_ids(&handle(&first, event_of(&messages)).await).is_empty());
        for optimized in [false, true] {
            if optimized {
                pyiceberg("external_rewrite.py", &ns);
            }
            let mut lost = merging_deps(Arc::new(MemoryLedger::default()), &ns).await;
            lost.full_check = forced;
            messages.extend(small_messages(&lost, 2).await);
            let known = messages.len() - 2;
            let batch: Vec<_> = messages
                .iter()
                .map(|(id, body)| match forced {
                    true => (id.clone(), body.clone()),
                    false => (id.clone(), marked(body)),
                })
                .collect();
            let (out, counts) = handle_counted(&lost, event_of(&batch)).await;
            assert!(failed_ids(&out).is_empty());
            assert_eq!(counts.len(), known);
            assert!(counts.iter().all(|c| c.reason == "already_referenced"));
            assert_once_each(&lost, &messages).await;
        }
    }
}

/// The rows of an object do not hide a later content under the same key that was never notified.
#[tokio::test]
#[ignore]
async fn an_overwritten_object_is_not_taken_as_its_earlier_content() {
    let ns = unique_namespace();
    let deps = merging_deps(Arc::new(MemoryLedger::default()), &ns).await;
    let messages = small_messages(&deps, 2).await;
    assert!(failed_ids(&handle(&deps, event_of(&messages)).await).is_empty());
    // Longer than the margin between the clocks of S3 and floe.
    tokio::time::sleep(std::time::Duration::from_millis(6500)).await;
    let key = object_of(&messages[0].1).key;
    let body = put_sized(&deps, &key, gzip(&fifty_record_object())).await;
    let out = handle(&deps, sqs_event(&[("new", marked(&body))])).await;
    assert!(failed_ids(&out).is_empty());
    assert_eq!(rows_per_key(&deps).await[&key], 53);
}

/// `overlapping_concurrent_batches_ingest_each_object_once`, with shared files.
#[tokio::test]
#[ignore]
async fn overlapping_concurrent_batches_with_shared_files_ingest_each_object_once() {
    let ns = unique_namespace();
    let ledger: Arc<dyn Ledger> = Arc::new(MemoryLedger::default());
    let deps = merging_deps(ledger.clone(), &ns).await;
    let messages = small_messages(&deps, 12).await;
    std::thread::scope(|s| {
        for worker in 0..4 {
            let (ledger, ns, messages) = (ledger.clone(), &ns, &messages);
            s.spawn(move || {
                block_in_hook(|| async move {
                    let deps = merging_deps(ledger, ns).await;
                    // Batches of 5 that start 3 apart: every object is in one or two of them.
                    let batch: Vec<_> = (0..5)
                        .map(|i| messages[(worker * 3 + i) % 12].clone())
                        .collect();
                    let out = handle(&deps, event_of(&batch)).await;
                    assert!(failed_ids(&out).is_empty());
                })
            });
        }
    });
    assert!(failed_ids(&handle(&deps, event_of(&messages)).await).is_empty());
    assert_once_each(&deps, &messages).await;
}
