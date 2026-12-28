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

use crate::process::{
    Deps, DupReason, IN_FLIGHT, Member, Outcome, Prepared, complete_known, ingested_before,
    prepare_merged, prepare_object,
};
use crate::sink::{FileSet, Found, ingested_keys, referenced_names};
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
    #[serde(default)]
    pub size: Option<u64>,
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
    #[serde(default)]
    pub size: Option<u64>,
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
    /// Bytes, compressed, when the notification says it.
    pub size: Option<u64>,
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
            size: detail.object.size,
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
                    size: r.s3.object.size,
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

/// A commit that starts this soon after the batch loaded the table goes against that same version.
/// Anyone who committed in between makes it conflict, and the retry loads the table.
const FRESH: Duration = Duration::from_secs(2);

/// An object of the batch and the messages that name it: usually one, two for a duplicate delivery.
struct Job {
    object: ObjectRef,
    messages: Vec<usize>,
}

/// Files written by this batch, waiting for the batch commit, and the jobs whose rows they hold: one,
/// or several small ones that share them.
struct Pending {
    jobs: Vec<usize>,
    set: FileSet,
    merged: bool,
}

/// Claims, reads and writes one object, or completes it when reconcile's table check found it.
async fn prepare(
    deps: &Deps,
    table: &Table,
    known: &Result<HashSet<String>, String>,
    object: &ObjectRef,
    checked: bool,
) -> Result<Prepared, String> {
    let ObjectRef {
        bucket, key, etag, ..
    } = object;
    if looked_up(deps, object) {
        let known = known.as_ref().map_err(|e| format!("table check: {e}"))?;
        if known.contains(&parquet_name(bucket, key, etag)) {
            let done = complete_known(deps, bucket, key, etag).await;
            let reason = done.map_err(|e| e.to_string())?;
            return Ok(Prepared::Done(Outcome::Duplicate(reason)));
        }
    }
    let out = prepare_object(deps, table, bucket, key, etag, checked).await;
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
            if let Some(reason) = skip_reason(classify(deps.source, &object.key)) {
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

/// Whether to look for the object in the table before ingesting it.
fn looked_up(deps: &Deps, object: &ObjectRef) -> bool {
    object.check_table || deps.full_check
}

/// Of the objects that ask for it, the ones that the table already has, as Parquet names.
///
/// Reconcile's are looked up by the name of their own data file, removed ones included. If that says
/// nothing, and for every object under the forced check, by their rows: those also tell after
/// `OPTIMIZE`, and for objects that shared a file. The rows carry the key and not the ETag, so they
/// only count when they were ingested after the object's current content was written.
async fn known_objects(deps: &Deps, base: &Table, jobs: &[Job]) -> Result<HashSet<String>, String> {
    let name = |o: &ObjectRef| parquet_name(&o.bucket, &o.key, &o.etag);
    let asked = || jobs.iter().map(|j| &j.object);
    let marked: HashSet<String> = asked().filter(|o| o.check_table).map(name).collect();
    let mut known = HashSet::new();
    if !marked.is_empty() {
        let found = referenced_names(base, &marked, i64::MIN).await;
        known = found.map_err(|e| e.to_string())?;
    }
    let left: Vec<&ObjectRef> = asked()
        .filter(|o| looked_up(deps, o) && !known.contains(&name(o)))
        .collect();
    let keys: Vec<&str> = left.iter().map(|o| o.key.as_str()).collect();
    let ingested = ingested_keys(base, &keys).await;
    let ingested = ingested.map_err(|e| e.to_string())?;
    for object in left {
        let Some(&at_us) = ingested.get(&object.key) else {
            continue;
        };
        let head = deps.s3.head_object().bucket(&object.bucket);
        let written = match head.key(&object.key).send().await {
            Ok(head) => head.last_modified().map(|t| t.secs()),
            Err(e) if e.as_service_error().is_some_and(|e| e.is_not_found()) => None,
            Err(e) => return Err(format!("head {}: {e}", object.key)),
        };
        // Gone, so there is nothing else to ingest, or not written again since those rows.
        if written.is_none_or(|s| !written_after(s, at_us)) {
            known.insert(name(object));
        }
    }
    Ok(known)
}

/// Whether S3 wrote an object (s) after rows with its key were ingested (µs), so they are of an earlier
/// content. S3 gives whole seconds, rounded, by its own clock: an object ingested right after its upload
/// can look up to a second newer than its rows (seen in AWS).
fn written_after(written_s: i64, ingested_us: i64) -> bool {
    const MARGIN_US: i64 = 5_000_000;
    written_s * 1_000_000 > ingested_us + MARGIN_US
}

/// Fills groups in order, up to `total` bytes each. `sizes` are (job, bytes).
fn groups(sizes: impl Iterator<Item = (usize, u64)>, total: u64) -> Vec<Vec<usize>> {
    let mut groups: Vec<Vec<usize>> = Vec::new();
    let mut left = 0;
    for (job, size) in sizes {
        match groups.last_mut() {
            Some(group) if size <= left => group.push(job),
            _ => {
                groups.push(vec![job]);
                left = total;
            }
        }
        left = left.saturating_sub(size);
    }
    groups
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
    // This is also before the first claim and against `base`, so the commit only has to look at what
    // was committed since, as for any new object.
    let known = known_objects(deps, base, &jobs).await;

    let small = |job: &Job| {
        let o = &job.object;
        let size = o.size.filter(|&s| s > 0 && s <= deps.merge_below)?;
        let new = match &known {
            Ok(known) => !known.contains(&parquet_name(&o.bucket, &o.key, &o.etag)),
            Err(_) => !looked_up(deps, o),
        };
        new.then_some(size)
    };
    let sizes = jobs.iter().enumerate();
    let sizes = sizes.filter_map(|(i, job)| Some((i, small(job)?)));
    let mut groups = groups(sizes, deps.merge_total());
    groups.retain(|g| g.len() > 1);
    let grouped: HashSet<usize> = groups.iter().flatten().copied().collect();
    let mut alone: Vec<usize> = (0..jobs.len()).filter(|i| !grouped.contains(i)).collect();

    let mut pending: Vec<Pending> = Vec::new();
    let work: Vec<_> = groups
        .iter()
        .map(|group| async {
            let objects: Vec<_> = group.iter().map(|&i| &jobs[i].object).collect();
            prepare_merged(deps, base, &objects).await
        })
        .collect();
    let done: Vec<_> = stream::iter(work).buffered(IN_FLIGHT).collect().await;
    for (group, result) in groups.into_iter().zip(done) {
        let (members, set) = match result {
            Ok(out) => out,
            Err(e) => {
                eprintln!("{} objects go in a file each: {e}", group.len());
                alone.extend(group);
                continue;
            }
        };
        let mut merged = Vec::new();
        for (i, member) in group.into_iter().zip(members) {
            match member {
                Member::Merged => merged.push(i),
                Member::Alone => alone.push(i),
                Member::Done(outcome) => count(outcome, counts),
            }
        }
        if !merged.is_empty() {
            pending.push(Pending {
                jobs: merged,
                set,
                merged: true,
            });
        }
    }

    // Once, and once more if an object of a shared file turns out to be in the table by itself.
    let mut stats: Option<CommitStats> = None;
    // The ones an earlier attempt claimed, once the table was seen not to have them.
    let mut checked: HashSet<usize> = HashSet::new();
    loop {
        alone.sort_unstable();
        let work: Vec<_> = alone
            .iter()
            .map(|&i| prepare(deps, base, &known, &jobs[i].object, checked.contains(&i)))
            .collect();
        let mut resumed = Vec::new();
        let done: Vec<_> = stream::iter(work).buffered(IN_FLIGHT).collect().await;
        for (i, result) in alone.drain(..).zip(done) {
            match result {
                Ok(Prepared::Done(outcome)) => count(outcome, counts),
                Ok(Prepared::Resumed(object)) => resumed.push((i, object)),
                Ok(Prepared::Written { set, .. }) => pending.push(Pending {
                    jobs: vec![i],
                    set,
                    merged: false,
                }),
                Err(e) => {
                    eprintln!("failed {}: {e}", jobs[i].object.key);
                    fail(&jobs[i], failed);
                }
            }
        }
        if !resumed.is_empty() {
            let (ids, objects): (Vec<_>, Vec<_>) = resumed.into_iter().unzip();
            match ingested_before(deps, &objects).await {
                Ok(found) => {
                    for (i, found) in ids.into_iter().zip(found) {
                        if found {
                            count(Outcome::Duplicate(DupReason::AlreadyReferenced), counts);
                        } else {
                            checked.insert(i);
                            alone.push(i);
                        }
                    }
                }
                Err(e) => {
                    eprintln!("table check of {} retried objects: {e}", ids.len());
                    ids.into_iter().for_each(|i| fail(&jobs[i], failed));
                }
            }
            // Written in one more turn, and committed together with the rest.
            if !alone.is_empty() {
                continue;
            }
        }
        if pending.is_empty() {
            return stats;
        }
        let fresh = stats.is_none() && loaded.elapsed() < FRESH;
        let stats = stats.get_or_insert_default();
        let round = std::mem::take(&mut pending);
        alone = commit_pending(deps, base, fresh, round, &jobs, failed, counts, stats).await;
        if alone.is_empty() {
            return Some(*stats);
        }
    }
}

fn count(outcome: Outcome, counts: &mut Vec<Count>) {
    if let Outcome::Duplicate(reason) = outcome {
        counts.push(Count {
            name: "DuplicateObjects",
            reason: reason.as_str(),
        });
    }
}

fn fail(job: &Job, failed: &mut [bool]) {
    for &i in &job.messages {
        failed[i] = true;
    }
}

/// One `fast_append` for everything pending, then `complete` each object. A commit error fails every
/// message with a pending object; the ledger stays pending and the replay is idempotent.
///
/// Returns the jobs to prepare again alone: the ones of a shared file that could not be added because
/// another attempt had committed one of its objects.
#[allow(clippy::too_many_arguments)]
async fn commit_pending(
    deps: &Deps,
    base: &Table,
    fresh: bool,
    pending: Vec<Pending>,
    jobs: &[Job],
    failed: &mut [bool],
    counts: &mut Vec<Count>,
    stats: &mut CommitStats,
) -> Vec<usize> {
    let (sets, owners): (Vec<FileSet>, Vec<_>) = pending
        .into_iter()
        .map(|p| (p.set, (p.jobs, p.merged)))
        .unzip();
    let started = Instant::now();
    let result = if deps.fault_before_commit() {
        Err("injected fault: before commit".to_string())
    } else {
        let commit = deps.sink.commit_batch(base, fresh, &sets).await;
        commit.map_err(|e| e.to_string())
    };
    stats.commit_ms += started.elapsed().as_millis();
    let batch = match result {
        Ok(b) => b,
        Err(e) => {
            eprintln!("batch commit failed: {e}");
            stats.failed = true;
            for i in owners.into_iter().flat_map(|(jobs, _)| jobs) {
                stats.objects += 1;
                fail(&jobs[i], failed);
            }
            return Vec::new();
        }
    };
    stats.attempts += batch.attempts;
    stats.conflicts += batch.conflicts;

    let mut again = Vec::new();
    let mut done = Vec::new();
    for ((members, merged), found) in owners.into_iter().zip(batch.found) {
        if merged && found == Some(Found::Other) {
            again.extend(members);
        } else {
            done.extend(members.into_iter().map(|i| (i, found.is_some())));
        }
    }
    stats.objects += done.len();
    let completes: Vec<_> = done
        .iter()
        .map(|&(i, _)| async move {
            if deps.fault_after_commit() {
                return Err("injected fault: after commit".to_string());
            }
            let o = &jobs[i].object;
            let pk = ledger_pk(&o.bucket, &o.key, &o.etag);
            let done = deps.ledger.complete(&pk).await;
            done.map_err(|e| format!("ledger complete failed: {e}"))
        })
        .collect();
    let completed: Vec<_> = stream::iter(completes).buffered(IN_FLIGHT).collect().await;
    for ((i, already), result) in done.into_iter().zip(completed) {
        if let Err(e) = result {
            eprintln!("{e}");
            fail(&jobs[i], failed);
        } else if already {
            count(Outcome::Duplicate(DupReason::AlreadyReferenced), counts);
        }
    }
    again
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

    /// The times of an object ingested twice in AWS: rows at 15:24:49.85, LastModified 15:24:50.
    #[test]
    fn an_object_ingested_right_after_its_upload_is_not_a_later_content() {
        let written = 1_798_039_490;
        assert!(!written_after(written, 1_798_039_489_851_901));
        assert!(!written_after(written, 1_798_039_520_000_000));
        assert!(written_after(written, 1_798_039_480_000_000));
    }

    #[test]
    fn groups_are_filled_in_order_up_to_the_total() {
        let of = |sizes: &[u64]| groups(sizes.iter().copied().enumerate(), 10);
        assert_eq!(of(&[]), Vec::<Vec<usize>>::new());
        assert_eq!(of(&[4, 6, 1]), vec![vec![0, 1], vec![2]]);
        assert_eq!(of(&[11, 1, 9]), vec![vec![0], vec![1, 2]]);
    }

    #[test]
    fn the_size_is_taken_from_both_kinds_of_notification() {
        let s3 = RECORD_BODY.replace(r#""eTag":"e1""#, r#""eTag":"e1","size":1234"#);
        let bridge = eventbridge_body_with_key("AWSLogs/1/x.json.gz")
            .replace(r#""etag":"e1""#, r#""etag":"e1","size":1234"#);
        for body in [s3, bridge] {
            let Ok(Plan::Objects(objects)) = plan(&body) else {
                panic!("expected objects");
            };
            assert_eq!(objects[0].size, Some(1234), "{body}");
        }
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
                size: None,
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
                size: None,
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
