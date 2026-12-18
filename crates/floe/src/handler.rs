//! SQS batch handler: one Iceberg commit per batch, `ReportBatchItemFailures` with only failed
//! messageIds.
use aws_lambda_events::event::sqs::{SqsBatchResponse, SqsEvent};
use serde::Deserialize;

use crate::key::{KeyClass, classify, decode_key};
use crate::metrics;
use std::time::Instant;

use crate::process::{Deps, DupReason, Outcome, Prepared, prepare_object};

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
    pub sequencer: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Notification {
    #[serde(default)]
    records: Option<Vec<S3Record>>,
    #[serde(default)]
    event: Option<String>,
}

#[derive(Debug)]
pub enum Plan {
    /// `s3:TestEvent` from bucket notification setup: nothing to do.
    Ack,
    Records(Vec<S3Record>),
}

/// What a message body asks for. Err = invalid body, the message fails.
pub fn plan(body: &str) -> Result<Plan, serde_json::Error> {
    let note: Notification = serde_json::from_str(body)?;
    if note.event.as_deref() == Some("s3:TestEvent") {
        return Ok(Plan::Ack);
    }
    match note.records {
        Some(records) => Ok(Plan::Records(records)),
        None => Err(serde::de::Error::custom("body has no Records")),
    }
}

/// One counted event: `name` under `reason`, emitted as an EMF line.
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
    for c in counts {
        metrics::count(c.name, c.reason);
    }
    if let Some(s) = stats {
        metrics::value("BatchObjects", "batch", s.objects as f64, "Count");
        metrics::value("BatchCommitMs", "batch", s.commit_ms as f64, "Milliseconds");
        metrics::value("CommitConflicts", "batch", s.conflicts as f64, "Count");
        let retries = s.attempts.saturating_sub(1);
        metrics::value("CommitRetries", "batch", retries as f64, "Count");
        if s.failed {
            metrics::count("CommitFailures", "batch");
        }
    }
    response
}

/// `handle` without the printing: also returns the per-object counts, so tests can check them.
pub async fn handle_counted(deps: &Deps, event: SqsEvent) -> (SqsBatchResponse, Vec<Count>) {
    let (response, counts, _) = run(deps, event).await;
    (response, counts)
}

/// An object written by this batch, waiting for the batch commit.
struct Pending {
    message: usize,
    pk: String,
    files: Vec<String>,
}

async fn run(deps: &Deps, event: SqsEvent) -> (SqsBatchResponse, Vec<Count>, Option<CommitStats>) {
    let mut counts = Vec::new();
    let mut failed = vec![false; event.records.len()];
    let mut pending: Vec<Pending> = Vec::new();
    let mut files = Vec::new();
    // Layout is read once per batch, lazily: a batch of skips never loads the table.
    let mut layout = None;

    // All records are attempted, even after one fails. A message fails if any record did.
    for (i, message) in event.records.iter().enumerate() {
        let body = message.body.as_deref().unwrap_or_default();
        let records = match plan(body) {
            Ok(Plan::Ack) => continue,
            Ok(Plan::Records(records)) => records,
            Err(e) => {
                eprintln!("invalid message body: {e}");
                failed[i] = true;
                continue;
            }
        };
        for record in records {
            let key = decode_key(&record.s3.object.key);
            if let Some(reason) = skip_reason(classify(&key)) {
                counts.push(Count {
                    name: "SkippedObjects",
                    reason,
                });
                continue;
            }
            let l = match layout {
                Some(l) => l,
                None => match deps.sink.layout().await {
                    Ok(l) => *layout.insert(l),
                    Err(e) => {
                        eprintln!("failed {key}: {e}");
                        failed[i] = true;
                        continue;
                    }
                },
            };
            let object = &record.s3.object;
            let bucket = &record.s3.bucket.name;
            match prepare_object(deps, l, bucket, &key, &object.etag, &object.sequencer).await {
                Ok(Prepared::Done(Outcome::Duplicate(reason))) => counts.push(Count {
                    name: "DuplicateObjects",
                    reason: reason.as_str(),
                }),
                Ok(Prepared::Done(Outcome::Ingested { .. })) => {}
                Ok(Prepared::Written { pk, files: f, .. }) => {
                    pending.push(Pending {
                        message: i,
                        pk,
                        files: f.iter().map(|d| d.file_path().to_string()).collect(),
                    });
                    files.extend(f);
                }
                Err(e) => {
                    eprintln!("failed {key}: {e}");
                    failed[i] = true;
                }
            }
        }
    }

    let stats = if pending.is_empty() {
        None
    } else {
        Some(commit_pending(deps, files, &pending, &mut failed, &mut counts).await)
    };

    let mut response = SqsBatchResponse::default();
    for (message, bad) in event.records.into_iter().zip(failed) {
        if bad && let Some(id) = message.message_id {
            response.add_failure(id);
        }
    }
    (response, counts, stats)
}

/// One `fast_append` for every pending object, then `complete` each. A commit error fails
/// every message with a pending object; the ledger stays pending and the replay is idempotent.
async fn commit_pending(
    deps: &Deps,
    files: Vec<iceberg::spec::DataFile>,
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
        deps.sink
            .commit_batch(files)
            .await
            .map_err(|e| e.to_string())
    };
    stats.commit_ms = started.elapsed().as_millis();
    let batch = match result {
        Ok(b) => b,
        Err(e) => {
            eprintln!("batch commit failed: {e}");
            stats.failed = true;
            for p in pending {
                failed[p.message] = true;
            }
            return stats;
        }
    };
    stats.attempts = batch.attempts;
    stats.conflicts = batch.conflicts;
    for p in pending {
        if deps.fault_after_commit() {
            failed[p.message] = true;
            continue;
        }
        if let Err(e) = deps.ledger.complete(&p.pk).await {
            eprintln!("ledger complete failed: {e}");
            failed[p.message] = true;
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
        "eTag":"e1","sequencer":"0055AED6DCD90"}}}]}"#;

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
    fn records_are_planned_with_bucket_key_etag_and_sequencer() {
        let Ok(Plan::Records(records)) = plan(RECORD_BODY) else {
            panic!("expected records");
        };
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].s3.bucket.name, "logs");
        assert_eq!(records[0].s3.object.key, "AWSLogs/1/CloudTrail/x.json.gz");
        assert_eq!(records[0].s3.object.etag, "e1");
        assert_eq!(records[0].s3.object.sequencer, "0055AED6DCD90");
    }
}
