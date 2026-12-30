//! Reconcile: find the log objects of the last days that S3 never notified, and queue them.
//!
//! S3 can miss notifications (it does right after they are configured) and does not resend them, and
//! no alarm can see a message that never existed. A schedule invokes the same Lambda with
//! `{"reconcile": {...}}`: it lists the bucket and looks every object up in the ledger. An object
//! without an entry was never processed, so it goes to the ingest queue (docs/design.md 8.9).
//!
//! The same run puts the failed files, which wait in the dead-letter queue, back in the ingest queue. SQS
//! would delete them there after 14 days, and with them the only sign that something is missing.
use std::time::{Duration, SystemTime};

use aws_lambda_events::event::sqs::SqsEvent;
use aws_sdk_s3::Client as S3;
use aws_sdk_sqs::error::DisplayErrorContext;
use aws_sdk_sqs::operation::start_message_move_task::builders::StartMessageMoveTaskFluentBuilder;
use chrono::{DateTime, Days, Utc};
use serde::{Deserialize, Serialize};

use crate::backfill::{
    BATCH, BackfillArgs, BackfillError, Disposition, Item, Queue, RegionPager, Scan, Sender,
    day_roots, disposition, list_prefixes, notification, prefix_is_account_folder,
    s3_access_folders, trail_roots_under,
};
use crate::handler::CHECK_TABLE;
use crate::ledger::{Ledger, LedgerError};
use crate::{Source, ledger_pk, metrics};

/// Younger objects may still be on their way through the queue.
const GRACE: Duration = Duration::from_secs(3600);
/// No new page starts with less than this left: a page is up to 1,000 objects.
const PAGE_BUDGET: Duration = Duration::from_secs(30);
/// Keys of missed objects written to the log, at most.
const LOGGED_KEYS: u64 = 20;

/// The schedule's payload, under `reconcile`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    /// Not in the payload: it is the function's own.
    #[serde(skip)]
    pub source: Source,
    pub bucket: String,
    pub prefix: String,
    /// Full days before today (UTC delivery-date folders). Today is always included.
    pub lookback_days: u32,
    /// The ingest queue.
    pub queue_url: String,
    /// Absent in the payload of a stack from before 0.3: failed files are not retried then.
    pub retry_failed: Option<RetryFailed>,
}

/// Move everything in the dead-letter queue back to the ingest queue.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryFailed {
    pub dlq_arn: String,
    pub queue_arn: String,
}

#[derive(Debug)]
pub enum Event {
    Sqs(SqsEvent),
    Reconcile(Request),
}

/// What an invocation asks for. Anything that is neither a reconcile request nor an SQS batch is an
/// error, as before.
pub fn event(payload: serde_json::Value) -> Result<Event, serde_json::Error> {
    match payload.get("reconcile") {
        Some(request) => Request::deserialize(request).map(Event::Reconcile),
        None => serde_json::from_value(payload).map(Event::Sqs),
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Counts {
    /// Log objects in the window.
    pub listed: u64,
    /// Under an hour old: left for the next run.
    pub recent: u64,
    /// GLACIER or DEEP_ARCHIVE: cannot be read, so not looked up.
    pub archived: u64,
    /// Claimed and never completed: failed or still in flight. Not sent from here: their message is in
    /// a queue, and `retry_failed` takes care of the ones in the DLQ.
    pub pending: u64,
    /// Without a ledger entry.
    pub missing: u64,
    /// Of those, accepted by the queue.
    pub sent: u64,
}

#[derive(Debug, thiserror::Error)]
pub enum ReconcileError {
    #[error(transparent)]
    List(#[from] BackfillError),
    #[error(transparent)]
    Ledger(#[from] LedgerError),
    #[error("{0}")]
    Prefix(String),
    #[error(
        "the ingest queue did not accept {0} notifications after retries, so the run stopped; the next one finds them again"
    )]
    Send(u64),
    #[error(
        "stopped before the Lambda timeout: {0} objects checked, window not finished. Raise lambda_timeout_s (at most 900) or lower reconcile_lookback_days"
    )]
    Time(u64),
    #[error("could not put the failed files back in the ingest queue: {0}")]
    Retry(String),
}

/// Messages per second out of the DLQ, so thousands of failed files do not delay the new ones.
const RETRY_RATE: i32 = 10;

fn retry_request(
    sqs: &aws_sdk_sqs::Client,
    retry: &RetryFailed,
) -> StartMessageMoveTaskFluentBuilder {
    sqs.start_message_move_task()
        .source_arn(&retry.dlq_arn)
        .destination_arn(&retry.queue_arn)
        .max_number_of_messages_per_second(RETRY_RATE)
}

/// SQS moves the messages on its own after this returns. Each gets five more receives and, if it fails
/// them all, 14 new days in the DLQ: a file stays there, and its alarm on, until it is ingested.
pub async fn retry_failed(
    sqs: &aws_sdk_sqs::Client,
    retry: &RetryFailed,
) -> Result<(), ReconcileError> {
    let started = retry_request(sqs, retry).send().await;
    started
        .map(|_| ())
        .map_err(|e| ReconcileError::Retry(DisplayErrorContext(e).to_string()))
}

/// Whether to look the object up in the ledger. Counts it either way.
fn candidate(source: Source, item: &Item, cutoff_s: i64, counts: &mut Counts) -> bool {
    let disposition = disposition(source, &item.key, item.archived);
    if matches!(disposition, Disposition::Skipped(_)) {
        return false;
    }
    counts.listed += 1;
    if disposition == Disposition::Archived {
        counts.archived += 1;
        return false;
    }
    if item.modified_s > cutoff_s {
        counts.recent += 1;
        return false;
    }
    true
}

/// The notification of a missed object: the usual one plus the mark that makes the handler look for
/// the object in the table first. Without a ledger entry there is no other sign that an earlier
/// version of floe ingested it, or that the ledger was lost.
pub fn notification_body(bucket: &str, item: &Item) -> String {
    let mut body = notification(bucket, &item.key, &item.etag, item.size);
    body[CHECK_TABLE] = true.into();
    body.to_string()
}

/// Region folders (`.../CloudTrail/<region>/`) at or below `prefix`, which is the stack's
/// `source_prefix`: usually `AWSLogs/`, but it can be one account, one trail or one region. For WAF, the
/// folders of the web ACLs in them.
async fn region_folders(
    s3: &S3,
    source: Source,
    bucket: &str,
    prefix: &str,
) -> Result<Vec<String>, ReconcileError> {
    let folder = source.folder();
    let own = format!("/{folder}/");
    let scan = &mut Scan::default();
    if source == Source::S3Access {
        // None yet is normal: the first file can take hours.
        return Ok(s3_access_folders(s3, bucket, prefix, scan).await?);
    }
    let mut trails = Vec::new();
    let mut is_trail_bucket = false;
    if let Some((_, below)) = prefix.split_once(&own) {
        match below.strip_suffix('/') {
            Some(region) if !region.contains('/') => {
                let region = vec![prefix.to_string()];
                return Ok(day_roots(s3, source, bucket, region, scan).await?);
            }
            None if below.is_empty() => {
                trails.push(prefix.to_string());
                is_trail_bucket = true;
            }
            _ => {
                return Err(ReconcileError::Prefix(format!(
                    "cannot list by day under source_prefix {prefix}: it must end at {folder}/<region>/ or above"
                )));
            }
        }
    } else {
        let children = list_prefixes(s3, bucket, prefix, scan).await?;
        if children.is_empty() {
            return Ok(Vec::new()); // Nothing delivered yet.
        }
        let is_trail = |p: &String| p.ends_with(&own);
        if prefix_is_account_folder(source, &children) {
            is_trail_bucket = true;
            trails.extend(children.into_iter().filter(is_trail));
        } else {
            for child in children {
                let inner = list_prefixes(s3, bucket, &child, scan).await?;
                is_trail_bucket |= inner.iter().any(is_trail);
                trails.extend(trail_roots_under(source, &child, &inner));
            }
        }
    }
    let mut regions = Vec::new();
    for trail in trails {
        regions.extend(list_prefixes(s3, bucket, &trail, scan).await?);
    }
    if regions.is_empty() && !is_trail_bucket {
        // The others make their folder with the first file. A first finding can take months, and nobody
        // may call a new load balancer.
        if source != Source::CloudTrail {
            eprintln!("no {folder} folders under s3://{bucket}/{prefix} yet");
            return Ok(regions);
        }
        return Err(ReconcileError::Prefix(format!(
            "no {folder} folders under s3://{bucket}/{prefix}: check source_prefix"
        )));
    }
    Ok(day_roots(s3, source, bucket, regions, scan).await?)
}

/// One run. The counts are logged also when it fails. Every failure is an `Err`, so the invocation
/// fails: a run that did not see the whole window must not look like a clean one.
pub async fn run(
    s3: &S3,
    ledger: &dyn Ledger,
    queue: &dyn Queue,
    req: &Request,
    now: DateTime<Utc>,
    deadline: SystemTime,
    custom_metrics: bool,
) -> Result<Counts, ReconcileError> {
    let mut counts = Counts::default();
    let result = check(s3, ledger, queue, req, now, deadline, &mut counts).await;
    for (emf, name, value) in [
        (false, "ReconcileListed", counts.listed),
        (false, "ReconcileRecent", counts.recent),
        (false, "ReconcileArchived", counts.archived),
        (custom_metrics, "ReconcilePending", counts.pending),
        (custom_metrics, "ReconcileMissing", counts.missing),
        (false, "ReconcileSent", counts.sent),
    ] {
        println!(
            "{}",
            metrics::line(emf, name, "reconcile", value as f64, "Count")
        );
    }
    result.map(|()| counts)
}

async fn check(
    s3: &S3,
    ledger: &dyn Ledger,
    queue: &dyn Queue,
    req: &Request,
    now: DateTime<Utc>,
    deadline: SystemTime,
    counts: &mut Counts,
) -> Result<(), ReconcileError> {
    let today = now.date_naive();
    let window = BackfillArgs {
        bucket: req.bucket.clone(),
        source: req.source,
        prefix: req.prefix.clone(),
        from: today - Days::new(req.lookback_days.into()),
        to: today,
        queue_url: None,
        yes: true,
        dry_run: false,
    };
    let cutoff_s = now.timestamp() - GRACE.as_secs() as i64;
    let sender = Sender {
        queue,
        backoff: Duration::from_millis(200),
    };
    for region in region_folders(s3, req.source, &req.bucket, &req.prefix).await? {
        let mut pager = RegionPager::new(&window, region);
        loop {
            if deadline
                .duration_since(SystemTime::now())
                .unwrap_or_default()
                < PAGE_BUDGET
            {
                return Err(ReconcileError::Time(counts.listed));
            }
            let Some(mut items) = pager.next_page(s3, &mut Scan::default()).await? else {
                break;
            };
            items.retain(|item| candidate(req.source, item, cutoff_s, counts));
            let pks: Vec<String> = items
                .iter()
                .map(|i| ledger_pk(&req.bucket, &i.key, &i.etag))
                .collect();
            let entries = ledger.entries(&pks).await?;
            let mut missing = Vec::new();
            for (item, pk) in items.iter().zip(&pks) {
                match entries.get(pk) {
                    Some(true) => {}
                    Some(false) => counts.pending += 1,
                    None => {
                        if counts.missing < LOGGED_KEYS {
                            eprintln!("never notified, sending: {}", item.key);
                        }
                        counts.missing += 1;
                        missing.push(notification_body(&req.bucket, item));
                    }
                }
            }
            for batch in missing.chunks(BATCH) {
                let totals = sender.send_batch(batch.to_vec()).await;
                counts.sent += totals.sent;
                if totals.not_sent > 0 {
                    return Err(ReconcileError::Send(totals.not_sent));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handler::{Plan, plan};
    use serde_json::json;

    fn item(key: &str, modified_s: i64, archived: bool) -> Item {
        Item {
            key: key.into(),
            etag: "\"e1\"".into(),
            size: 1,
            archived,
            modified_s,
        }
    }

    #[test]
    fn reconcile_payload_is_recognised() {
        let payload = json!({"reconcile": {"bucket": "b", "prefix": "AWSLogs/", "lookback_days": 2,
            "queue_url": "q"}});
        let Ok(Event::Reconcile(r)) = event(payload) else {
            panic!("expected a reconcile request");
        };
        assert_eq!((r.bucket.as_str(), r.lookback_days), ("b", 2));
        assert_eq!(
            r.retry_failed, None,
            "a payload from before 0.3 still works"
        );
    }

    #[test]
    fn failed_files_move_from_the_dlq_to_the_ingest_queue_without_a_rush() {
        let payload = json!({"reconcile": {"bucket": "b", "prefix": "", "lookback_days": 2, "queue_url": "q",
            "retry_failed": {"dlq_arn": "arn:dlq", "queue_arn": "arn:ingest"}}});
        let Ok(Event::Reconcile(r)) = event(payload) else {
            panic!("expected a reconcile request");
        };
        let config = aws_sdk_sqs::Config::builder()
            .behavior_version(aws_sdk_sqs::config::BehaviorVersion::latest())
            .region(aws_sdk_sqs::config::Region::new("us-east-1"))
            .build();
        let sqs = aws_sdk_sqs::Client::from_conf(config);
        let input = retry_request(&sqs, &r.retry_failed.unwrap());
        let input = input.as_input();
        assert_eq!(input.get_source_arn().as_deref(), Some("arn:dlq"));
        // Named, and not each message's own source queue: that may be a backfill queue that is gone.
        assert_eq!(input.get_destination_arn().as_deref(), Some("arn:ingest"));
        assert_eq!(input.get_max_number_of_messages_per_second(), &Some(10));
    }

    #[test]
    fn an_sqs_batch_is_still_an_sqs_batch() {
        let payload = json!({"Records": [{"messageId": "m0", "body": "{}"}]});
        let Ok(Event::Sqs(e)) = event(payload) else {
            panic!("expected SQS");
        };
        assert_eq!(e.records[0].message_id.as_deref(), Some("m0"));
    }

    #[test]
    fn anything_else_is_an_error() {
        for payload in [
            json!({}),
            json!({"foo": 1}),
            json!(null),
            json!({"reconcile": {}}),
            json!({"reconcile": {"bucket": "b", "prefix": "", "lookback_days": -1, "queue_url": "q"}}),
            json!({"reconcile": {"bucket": "b", "prefix": "", "lookback_days": 1, "queue_url": "q", "x": 1}}),
        ] {
            assert!(event(payload.clone()).is_err(), "{payload}");
        }
    }

    #[test]
    fn only_old_readable_cloudtrail_objects_are_looked_up() {
        let key = "AWSLogs/1/CloudTrail/us-east-1/2026/12/17/a.json.gz";
        let mut c = Counts::default();
        assert!(candidate(
            Source::CloudTrail,
            &item(key, 100, false),
            100,
            &mut c
        ));
        assert!(!candidate(
            Source::CloudTrail,
            &item(key, 101, false),
            100,
            &mut c
        ));
        assert!(!candidate(
            Source::CloudTrail,
            &item(key, 1, true),
            100,
            &mut c
        ));
        assert!(!candidate(
            Source::CloudTrail,
            &item("AWSLogs/1/CloudTrail/us-east-1/2026/12/17/a.txt", 1, false),
            100,
            &mut c
        ));
        assert_eq!((c.listed, c.recent, c.archived), (3, 1, 1));
    }

    #[test]
    fn a_missed_object_is_a_notification_that_asks_for_the_table_check() {
        let body = notification_body("logs", &item("AWSLogs/1/CloudTrail/a b.json.gz", 1, false));
        let Ok(Plan::Objects(o)) = plan(&body) else {
            panic!("expected objects");
        };
        assert_eq!(o[0].key, "AWSLogs/1/CloudTrail/a b.json.gz");
        assert_eq!(o[0].etag, "e1");
        assert!(o[0].check_table);
    }
}
