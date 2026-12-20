//! SQS batch handler: one Iceberg commit per batch, `ReportBatchItemFailures` with only failed
//! messageIds.
use aws_lambda_events::event::sqs::{SqsBatchResponse, SqsEvent};
use serde::Deserialize;

use crate::key::{KeyClass, classify, decode_key};
use crate::metrics;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

use futures::stream::{self, StreamExt};
use iceberg::table::Table;

use crate::process::{Deps, DupReason, Outcome, Prepared, complete_known, prepare_object};
use crate::sink::{BatchCommit, SinkError, referenced_names};
use crate::{ledger_pk, parquet_name};

#[derive(Debug, Deserialize)]
pub struct S3Record {
    pub s3: S3Entity,
}

#[derive(Debug, Deserialize)]
pub struct S3Entity {
    pub bucket: Bucket,
    pub object: Object,
}

#[derive(Debug, Deserialize)]
pub struct Bucket {
    pub name: String,
}

#[derive(Debug, Deserialize)]
pub struct Object {
    pub key: String,
    #[serde(rename = "eTag")]
    pub etag: String,
}

/// EventBridge "Object Created" detail. Unlike S3 notifications, its key is not URL-encoded.
#[derive(Debug, Deserialize)]
pub struct EventBridgeDetail {
    pub bucket: Bucket,
    pub object: EventBridgeObject,
}

#[derive(Debug, Deserialize)]
pub struct EventBridgeObject {
    pub key: String,
    pub etag: String,
}

/// Field that reconcile adds next to `Records`. S3 never sends it. It only adds a check, and any value
/// but `true` means no, so it cannot make a real notification fail or be skipped.
pub const CHECK_TABLE: &str = "floeCheckTable";

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Notification {
    #[serde(default, rename = "floeCheckTable")]
    check_table: serde_json::Value,
    #[serde(default)]
    records: Option<Vec<S3Record>>,
    #[serde(default)]
    event: Option<String>,
    #[serde(default, rename = "detail-type")]
    detail_type: Option<String>,
    #[serde(default, rename = "detail")]
    detail: Option<EventBridgeDetail>,
}

/// One object to ingest, with the key already decoded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectRef {
    pub bucket: String,
    pub key: String,
    pub etag: String,
    /// Look for the object in the table before ingesting it (reconcile).
    pub check_table: bool,
}

#[derive(Debug)]
pub enum Plan {
    /// `s3:TestEvent` from bucket notification setup: nothing to do.
    Ack,
    Objects(Vec<ObjectRef>),
}

/// What a message body asks for. Accepts an S3 notification (SQS, or SNS with raw delivery) or an
/// EventBridge "Object Created" event. Err = invalid body, the message fails.
pub fn plan(body: &str) -> Result<Plan, serde_json::Error> {
    let note: Notification = serde_json::from_str(body)?;
    if note.event.as_deref() == Some("s3:TestEvent") {
        return Ok(Plan::Ack);
    }
    if note.detail_type.as_deref() == Some("Object Created") {
        let detail = note
            .detail
            .ok_or_else(|| serde::de::Error::custom("EventBridge event has no detail"))?;
        return Ok(Plan::Objects(vec![ObjectRef {
            bucket: detail.bucket.name,
            key: detail.object.key,
            etag: detail.object.etag,
            check_table: false,
        }]));
    }
    let check_table = note.check_table == serde_json::Value::Bool(true);
    match note.records {
        Some(records) => Ok(Plan::Objects(
            records
                .into_iter()
                .map(|r| ObjectRef {
                    bucket: r.s3.bucket.name,
                    key: decode_key(&r.s3.object.key),
                    etag: r.s3.object.etag,
                    check_table,
                })
                .collect(),
        )),
        None => Err(serde::de::Error::custom("body has no Records")),
    }
}

/// One counted event: `name` under `reason`, printed by `metrics::line`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Count {
    pub name: &'static str,
    pub reason: &'static str,
}

/// One `fast_append` for the batch: what the metrics report about it.
#[derive(Debug, Clone, Copy, Default)]
pub struct CommitStats {
    pub objects: usize,
    pub commit_ms: u128,
    pub attempts: u64,
    pub conflicts: u64,
    pub failed: bool,
}

/// Processes every record of the batch and commits all written files in one snapshot.
/// Only failed messageIds are returned.
pub async fn handle(deps: &Deps, event: SqsEvent) -> SqsBatchResponse {
    let (response, counts, stats) = run(deps, event).await;
    let emit = |name: &str, reason: &str, value: f64, unit: &str| {
        println!(
            "{}",
            metrics::line(deps.custom_metrics, name, reason, value, unit)
        );
    };
    for c in counts {
        emit(c.name, c.reason, 1.0, "Count");
    }
    if let Some(s) = stats {
        emit("BatchObjects", "batch", s.objects as f64, "Count");
        emit("BatchCommitMs", "batch", s.commit_ms as f64, "Milliseconds");
        emit("CommitConflicts", "batch", s.conflicts as f64, "Count");
        let retries = s.attempts.saturating_sub(1);
        emit("CommitRetries", "batch", retries as f64, "Count");
        if s.failed {
            emit("CommitFailures", "batch", 1.0, "Count");
        }
    }
    response
}

/// `handle` without the printing: also returns the per-object counts, so tests can check them.
pub async fn handle_counted(deps: &Deps, event: SqsEvent) -> (SqsBatchResponse, Vec<Count>) {
    let (response, counts, _) = run(deps, event).await;
    (response, counts)
}

/// Objects of a batch in flight at the same time. Most of the time of a small object is waiting for
/// S3 and DynamoDB. How many are unzipped at once is limited by memory instead (`Deps::memory`).
const IN_FLIGHT: usize = 16;
/// A commit that starts this soon after the batch loaded the table goes against that same version.
/// Anyone who committed in between makes it conflict, and the retry loads the table.
const FRESH: Duration = Duration::from_secs(2);

/// An object of the batch and the messages that name it: usually one, two for a duplicate delivery.
struct Job {
    object: ObjectRef,
    messages: Vec<usize>,
}

/// An object written by this batch, waiting for the batch commit.
struct Pending {
    messages: Vec<usize>,
    pk: String,
    files: Vec<String>,
}

/// Claims, reads and writes one object, or completes it when reconcile's table check found it.
async fn prepare(
    deps: &Deps,
    table: &Table,
    known: &Result<HashSet<String>, SinkError>,
    object: &ObjectRef,
) -> Result<Prepared, String> {
    let ObjectRef {
        bucket,
        key,
        etag,
        check_table,
    } = object;
    if *check_table {
        let known = known.as_ref().map_err(|e| format!("table check: {e}"))?;
        if known.contains(&parquet_name(bucket, key, etag)) {
            let done = complete_known(deps, bucket, key, etag).await;
            let reason = done.map_err(|e| e.to_string())?;
            return Ok(Prepared::Done(Outcome::Duplicate(reason)));
        }
    }
    let out = prepare_object(deps, table, bucket, key, etag).await;
    out.map_err(|e| e.to_string())
}

async fn run(deps: &Deps, event: SqsEvent) -> (SqsBatchResponse, Vec<Count>, Option<CommitStats>) {
    let mut counts = Vec::new();
    let mut failed = vec![false; event.records.len()];
    let mut jobs: Vec<Job> = Vec::new();
    let mut seen: HashMap<String, usize> = HashMap::new();
    for (i, message) in event.records.iter().enumerate() {
        let objects = match plan(message.body.as_deref().unwrap_or_default()) {
            Ok(Plan::Ack) => continue,
            Ok(Plan::Objects(objects)) => objects,
            Err(e) => {
                eprintln!("invalid message body: {e}");
                failed[i] = true;
                continue;
            }
        };
        for object in objects {
            if let Some(reason) = skip_reason(classify(&object.key)) {
                counts.push(Count {
                    name: "SkippedObjects",
                    reason,
                });
                continue;
            }
            // The same object twice in a batch is one job: two would write the same file at once.
            match seen.entry(ledger_pk(&object.bucket, &object.key, &object.etag)) {
                Entry::Occupied(at) => {
                    let job = &mut jobs[*at.get()];
                    job.object.check_table |= object.check_table;
                    job.messages.push(i);
                }
                Entry::Vacant(at) => {
                    at.insert(jobs.len());
                    jobs.push(Job {
                        object,
                        messages: vec![i],
                    });
                }
            }
        }
    }

    let mut stats = None;
    // A batch of skips never loads the table.
    if !jobs.is_empty() {
        // Loaded once per batch, before its first ledger claim: the duplicate check depends on that
        // order.
        let loaded = Instant::now();
        match deps.sink.load().await {
            Ok(base) => {
                stats = ingest(deps, &base, loaded, jobs, &mut failed, &mut counts).await;
            }
            Err(e) => {
                eprintln!("table load failed: {e}");
                for i in jobs.into_iter().flat_map(|j| j.messages) {
                    failed[i] = true;
                }
            }
        }
    }

    let mut response = SqsBatchResponse::default();
    for (message, bad) in event.records.into_iter().zip(failed) {
        if bad && let Some(id) = message.message_id {
            response.add_failure(id);
        }
    }
    (response, counts, stats)
}

/// Prepares every object and commits the written ones together. All objects are attempted, even
/// after one fails. A message fails if any of its objects did.
async fn ingest(
    deps: &Deps,
    base: &Table,
    loaded: Instant,
    jobs: Vec<Job>,
    failed: &mut [bool],
    counts: &mut Vec<Count>,
) -> Option<CommitStats> {
    // Objects that ask for it are looked up in the whole table, in one pass for the batch. This is
    // also before the first claim and against `base`, so the commit only has to look at what was
    // committed since, as for any new object.
    let names: HashSet<String> = jobs
        .iter()
        .map(|j| &j.object)
        .filter(|o| o.check_table)
        .map(|o| parquet_name(&o.bucket, &o.key, &o.etag))
        .collect();
    let known = if names.is_empty() {
        Ok(HashSet::new())
    } else {
        referenced_names(base, &names).await
    };

    let work: Vec<_> = jobs
        .iter()
        .map(|job| prepare(deps, base, &known, &job.object))
        .collect();
    let done: Vec<_> = stream::iter(work).buffered(IN_FLIGHT).collect().await;

    let mut pending: Vec<Pending> = Vec::new();
    let mut files = Vec::new();
    let mut resumed_files = HashMap::new();
    for (job, result) in jobs.into_iter().zip(done) {
        match result {
            Ok(Prepared::Done(Outcome::Duplicate(reason))) => counts.push(Count {
                name: "DuplicateObjects",
                reason: reason.as_str(),
            }),
            Ok(Prepared::Done(Outcome::Ingested { .. })) => {}
            Ok(Prepared::Written {
                pk,
                files: f,
                resumed,
                ..
            }) => {
                let paths: Vec<String> = f.iter().map(|d| d.file_path().into()).collect();
                if let Some(claimed_ms) = resumed {
                    resumed_files.extend(paths.iter().map(|p| (p.clone(), claimed_ms)));
                }
                pending.push(Pending {
                    messages: job.messages,
                    pk,
                    files: paths,
                });
                files.extend(f);
            }
            Err(e) => {
                eprintln!("failed {}: {e}", job.object.key);
                for i in job.messages {
                    failed[i] = true;
                }
            }
        }
    }
    if pending.is_empty() {
        return None;
    }
    let fresh = loaded.elapsed() < FRESH;
    let commit = deps.sink.commit_batch(base, fresh, files, &resumed_files);
    Some(commit_pending(deps, commit, &pending, failed, counts).await)
}

/// One `fast_append` for every pending object, then `complete` each. A commit error fails
/// every message with a pending object; the ledger stays pending and the replay is idempotent.
async fn commit_pending(
    deps: &Deps,
    commit: impl Future<Output = Result<BatchCommit, SinkError>>,
    pending: &[Pending],
    failed: &mut [bool],
    counts: &mut Vec<Count>,
) -> CommitStats {
    let mut stats = CommitStats {
        objects: pending.len(),
        ..Default::default()
    };
    let started = Instant::now();
    let result = if deps.fault_before_commit() {
        Err("injected fault: before commit".to_string())
    } else {
        commit.await.map_err(|e| e.to_string())
    };
    stats.commit_ms = started.elapsed().as_millis();
    let batch = match result {
        Ok(b) => b,
        Err(e) => {
            eprintln!("batch commit failed: {e}");
            stats.failed = true;
            for &i in pending.iter().flat_map(|p| &p.messages) {
                failed[i] = true;
            }
            return stats;
        }
    };
    stats.attempts = batch.attempts;
    stats.conflicts = batch.conflicts;
    let completes: Vec<_> = pending
        .iter()
        .map(|p| async {
            if deps.fault_after_commit() {
                return Err("injected fault: after commit".to_string());
            }
            let done = deps.ledger.complete(&p.pk).await;
            done.map_err(|e| format!("ledger complete failed: {e}"))
        })
        .collect();
    let completed: Vec<_> = stream::iter(completes).buffered(IN_FLIGHT).collect().await;
    for (p, done) in pending.iter().zip(completed) {
        if let Err(e) = done {
            eprintln!("{e}");
            for &i in &p.messages {
                failed[i] = true;
            }
            continue;
        }
        if p.files.iter().all(|f| batch.already_referenced.contains(f)) {
            counts.push(Count {
                name: "DuplicateObjects",
                reason: DupReason::AlreadyReferenced.as_str(),
            });
        }
    }
    stats
}

/// Metric label for a skipped key; None for keys that are ingested.
pub fn skip_reason(class: KeyClass) -> Option<&'static str> {
    match class {
        KeyClass::Ingest => None,
        KeyClass::SkipDigest => Some("digest"),
        KeyClass::SkipInsight => Some("insight"),
        KeyClass::SkipOther => Some("other"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const RECORD_BODY: &str = r#"{"Records":[{"eventSource":"aws:s3","eventName":"ObjectCreated:Put",
        "s3":{"bucket":{"name":"logs"},"object":{"key":"AWSLogs/1/CloudTrail/x.json.gz",
        "eTag":"e1"}}}]}"#;

    #[test]
    fn test_event_is_acked_without_records() {
        let body = r#"{"Service":"Amazon S3","Event":"s3:TestEvent","Bucket":"logs"}"#;
        assert!(matches!(plan(body), Ok(Plan::Ack)));
    }

    #[test]
    fn skip_reasons_are_the_metric_labels() {
        assert_eq!(skip_reason(KeyClass::SkipDigest), Some("digest"));
        assert_eq!(skip_reason(KeyClass::SkipInsight), Some("insight"));
        assert_eq!(skip_reason(KeyClass::SkipOther), Some("other"));
        assert_eq!(skip_reason(KeyClass::Ingest), None);
    }

    #[test]
    fn invalid_json_is_a_message_failure() {
        assert!(plan("{not json").is_err());
    }

    #[test]
    fn body_without_records_is_a_message_failure() {
        assert!(plan(r#"{"foo":1}"#).is_err());
    }

    #[test]
    fn records_are_planned_with_bucket_key_and_etag_without_sequencer() {
        let Ok(Plan::Objects(objects)) = plan(RECORD_BODY) else {
            panic!("expected objects");
        };
        assert_eq!(
            objects,
            vec![ObjectRef {
                bucket: "logs".into(),
                key: "AWSLogs/1/CloudTrail/x.json.gz".into(),
                etag: "e1".into(),
                check_table: false,
            }]
        );
    }

    fn planned_key(body: &str) -> String {
        let Ok(Plan::Objects(objects)) = plan(body) else {
            panic!("expected objects");
        };
        objects[0].key.clone()
    }

    fn s3_body_with_key(key: &str) -> String {
        format!(
            r#"{{"Records":[{{"eventSource":"aws:s3","s3":{{"bucket":{{"name":"logs"}},
            "object":{{"key":"{key}","eTag":"e1"}}}}}}]}}"#
        )
    }

    fn eventbridge_body_with_key(key: &str) -> String {
        format!(
            r#"{{"version":"0","detail-type":"Object Created","source":"aws.s3",
            "detail":{{"version":"0","bucket":{{"name":"logs"}},
            "object":{{"key":"{key}","etag":"e1"}}}}}}"#
        )
    }

    #[test]
    fn s3_notification_key_is_url_decoded() {
        // S3 encodes '+' as a space and '%XX' bytes; the literal '+' and '%' come back as %2B and %25.
        assert_eq!(
            planned_key(&s3_body_with_key(
                "AWSLogs/1/CloudTrail/a+b%3Ac%252.json.gz"
            )),
            "AWSLogs/1/CloudTrail/a b:c%2.json.gz"
        );
    }

    #[test]
    fn eventbridge_key_is_not_url_decoded() {
        // EventBridge carries the key as it is: a '+' or '%' in the name is literal.
        assert_eq!(
            planned_key(&eventbridge_body_with_key(
                "AWSLogs/1/CloudTrail/a+b%3Ac.json.gz"
            )),
            "AWSLogs/1/CloudTrail/a+b%3Ac.json.gz"
        );
    }

    #[test]
    fn eventbridge_object_created_is_planned_with_bucket_and_etag() {
        let Ok(Plan::Objects(objects)) = plan(&eventbridge_body_with_key("AWSLogs/1/x.json.gz"))
        else {
            panic!("expected objects");
        };
        assert_eq!(
            objects,
            vec![ObjectRef {
                bucket: "logs".into(),
                key: "AWSLogs/1/x.json.gz".into(),
                etag: "e1".into(),
                check_table: false,
            }]
        );
    }

    #[test]
    fn only_true_asks_for_the_table_check_and_no_value_breaks_the_notification() {
        for (value, want) in [
            ("true", true),
            ("false", false),
            ("\"true\"", false),
            ("{}", false),
            ("null", false),
        ] {
            let body = RECORD_BODY.replacen('{', &format!("{{\"{CHECK_TABLE}\":{value},"), 1);
            let Ok(Plan::Objects(objects)) = plan(&body) else {
                panic!("{value} must not break the notification");
            };
            assert_eq!(objects[0].check_table, want, "{value}");
        }
    }

    #[test]
    fn eventbridge_event_without_detail_is_a_message_failure() {
        assert!(plan(r#"{"detail-type":"Object Created","source":"aws.s3"}"#).is_err());
    }

    #[test]
    fn other_eventbridge_detail_types_are_message_failures() {
        assert!(plan(r#"{"detail-type":"Object Deleted","detail":{}}"#).is_err());
    }
}
