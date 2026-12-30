//! `floe backfill`: find the log objects already in a bucket and send one synthetic S3
//! notification per object to the backfill queue. The ledger makes a re-run safe: objects that
//! were committed are skipped as duplicates.
use std::collections::HashSet;
use std::io::{BufRead, IsTerminal, Write};
use std::time::Duration;

use async_trait::async_trait;
use aws_sdk_s3::Client as S3;
use aws_sdk_sqs::error::DisplayErrorContext;
use aws_sdk_sqs::types::SendMessageBatchRequestEntry;
use chrono::NaiveDate;
use clap::Args;

use crate::Source;
use crate::handler::skip_reason;
use crate::key::classify;

/// SQS batch size: the API maximum.
pub const BATCH: usize = 10;
/// First send plus this many retries of the entries that were not accepted.
const MAX_RETRIES: u32 = 3;

// Estimate inputs, all from docs/benchmark.md (one run, small synthetic objects). They are a
// guide, not a quote: the real duration depends on the objects and on commit contention.
/// Batched run, 1,000 objects, 2 Lambdas: 253 objects/min (the 5,000-object run did 323).
const OBJECTS_PER_MIN: f64 = 253.0;
/// 0.097 GB-s per object at 512 MB, times the arm64 price per GB-s.
const LAMBDA_USD_PER_OBJECT: f64 = 0.097 * 0.000_013_333_4;
/// Requests per object in batches of 100 (bench/cost_model.py: $7.05 per million objects, plus
/// $28.80 per million commits).
const REQUEST_USD_PER_OBJECT: f64 = 7.34e-6;
/// S3 LIST price per 1,000 requests (us-east-2 list price).
const S3_LIST_USD_PER_1000: f64 = 0.005;

#[derive(Debug, thiserror::Error)]
pub enum BackfillError {
    #[error("usage: {0}")]
    Usage(String),
    #[error("s3: {0}")]
    S3(String),
    #[error(
        "stdin is not a terminal: pass --yes to send without asking, or --dry-run to stop after the estimate. Nothing was sent."
    )]
    NotInteractive,
    #[error(
        "{not_sent} notifications were not sent after retries. Re-running is safe: the ledger skips objects already committed."
    )]
    Incomplete { not_sent: u64 },
    #[error(
        "the queue accepted nothing from the first batch, so the backfill stopped (error above). Nothing was sent. Does --queue-url exist? Terraform creates the backfill queue, with its consumer, only with backfill_enabled = true."
    )]
    QueueUnavailable,
}

#[derive(Args, Debug, Clone)]
pub struct BackfillArgs {
    /// Bucket that holds the logs.
    #[arg(long)]
    pub bucket: String,
    /// Which logs: cloudtrail, guardduty, vpcflow, alb, waf, dns or s3access. The same as the stack that has the queue.
    #[arg(long, default_value = "cloudtrail")]
    pub source: Source,
    /// Root of the layout: AWSLogs/ for the usual layout, or your own prefix.
    #[arg(long, default_value = "AWSLogs/")]
    pub prefix: String,
    /// First day to send, inclusive (YYYY-MM-DD, UTC). The range is the delivery-date
    /// folder in the key (.../CloudTrail/<region>/YYYY/MM/DD/), not the time inside the file.
    #[arg(long, value_parser = parse_day)]
    pub from: NaiveDate,
    /// Last day to send, inclusive (YYYY-MM-DD, UTC). Same meaning as --from.
    #[arg(long, value_parser = parse_day)]
    pub to: NaiveDate,
    /// Backfill queue URL (terraform output backfill_queue_url, which exists only with
    /// backfill_enabled = true). Not needed with --dry-run.
    #[arg(long)]
    pub queue_url: Option<String>,
    /// Send without asking.
    #[arg(long)]
    pub yes: bool,
    /// Count and estimate, then stop. Sends nothing.
    #[arg(long)]
    pub dry_run: bool,
}

fn parse_day(s: &str) -> Result<NaiveDate, String> {
    NaiveDate::parse_from_str(s, "%Y-%m-%d").map_err(|e| format!("expected YYYY-MM-DD: {e}"))
}

/// Calls made and objects seen while discovering and listing.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Scan {
    pub accounts: u64,
    pub regions: u64,
    pub region_folders: u64,
    pub list_calls: u64,
    pub listed: u64,
    pub to_send: u64,
    pub to_send_bytes: u64,
    pub skipped_digest: u64,
    pub skipped_insight: u64,
    pub skipped_other: u64,
    /// GLACIER or DEEP_ARCHIVE: cannot be read without a restore, so not sent.
    pub archived: u64,
    pub archived_bytes: u64,
}

/// What one listed object becomes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disposition {
    Send,
    Skipped(&'static str),
    Archived,
}

pub fn disposition(source: Source, key: &str, archived: bool) -> Disposition {
    match skip_reason(classify(source, key)) {
        Some(reason) => Disposition::Skipped(reason),
        None if archived => Disposition::Archived,
        None => Disposition::Send,
    }
}

/// Rough duration and cost of sending `to_send` notifications (see the constants above).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Estimate {
    pub minutes: f64,
    pub usd: f64,
}

pub fn estimate(to_send: u64, list_calls: u64) -> Estimate {
    let n = to_send as f64;
    Estimate {
        minutes: n / OBJECTS_PER_MIN,
        usd: n * (LAMBDA_USD_PER_OBJECT + REQUEST_USD_PER_OBJECT)
            + list_calls as f64 * S3_LIST_USD_PER_1000 / 1000.0,
    }
}

/// Trail roots (`.../CloudTrail/`, or the folder of another source) under one child of the prefix.
/// `inner` is the child's own folders. An account folder has `CloudTrail/` directly under it; an organization folder
/// (`AWSLogs/<org-id>/<account>/CloudTrail/`) has the account folders instead.
pub fn trail_roots_under(source: Source, child: &str, inner: &[String]) -> Vec<String> {
    let folder = source.folder();
    let own = format!("{child}{folder}/");
    if inner.contains(&own) {
        vec![own]
    } else {
        inner
            .iter()
            .map(|account| format!("{account}{folder}/"))
            .collect()
    }
}

/// Where a key sits relative to the `from..=to` range of its region folder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Position {
    Before,
    InRange,
    /// Keys sort by day, so every later key is also after the range: the listing can stop.
    After,
    /// Not under a `YYYY/MM/DD/` folder of this region.
    NotADay,
}

/// The first key the listing must return: keys sort by day, so the walk starts after the folder
/// of the day before `from`, which is the `from` folder's own prefix.
pub fn list_start(region: &str, from: NaiveDate) -> String {
    format!("{region}{}/", from.format("%Y/%m/%d"))
}

/// Compares the day folder of `key` (`<region>YYYY/MM/DD/...`) with `from..=to`, both inclusive.
pub fn day_position(region: &str, key: &str, from: NaiveDate, to: NaiveDate) -> Position {
    let Some(rest) = key.strip_prefix(region) else {
        return Position::NotADay;
    };
    if rest.as_bytes().get(10) != Some(&b'/') {
        return Position::NotADay;
    }
    let Ok(day) = NaiveDate::parse_from_str(&rest[..10].replace('/', "-"), "%Y-%m-%d") else {
        return Position::NotADay;
    };
    if day < from {
        Position::Before
    } else if day > to {
        Position::After
    } else {
        Position::InRange
    }
}

/// True when the prefix is an account folder itself (it holds `CloudTrail/` directly), so the
/// folders below it are regions, not accounts.
pub fn prefix_is_account_folder(source: Source, children: &[String]) -> bool {
    let own = format!("/{}/", source.folder());
    children.iter().any(|c| c.ends_with(&own))
}

/// Percent-encodes a key the way S3 notifications do (space as '+'), so `decode_key` gets the
/// original key back.
pub fn encode_key(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    for b in key.bytes() {
        match b {
            b' ' => out.push('+'),
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' | b'/' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// One S3 notification (`ObjectCreated:Put`) for an existing object.
pub fn notification(bucket: &str, key: &str, etag: &str, size: u64) -> serde_json::Value {
    serde_json::json!({
        "Records": [{
            "eventVersion": "2.1",
            "eventSource": "aws:s3",
            "eventName": "ObjectCreated:Put",
            "s3": {
                "bucket": { "name": bucket },
                "object": {
                    "key": encode_key(key),
                    "eTag": crate::normalize_etag(etag),
                    "size": size
                }
            }
        }]
    })
}

pub fn notification_body(bucket: &str, key: &str, etag: &str, size: u64) -> String {
    notification(bucket, key, etag, size).to_string()
}

/// The queue side of a send, so tests can stand in for SQS.
#[async_trait]
pub trait Queue: Send + Sync {
    /// Sends up to `BATCH` bodies in one call. Returns the indexes that were accepted.
    async fn send(&self, bodies: &[String]) -> Result<Vec<usize>, String>;
}

pub struct SqsQueue {
    pub client: aws_sdk_sqs::Client,
    pub url: String,
}

#[async_trait]
impl Queue for SqsQueue {
    async fn send(&self, bodies: &[String]) -> Result<Vec<usize>, String> {
        let mut req = self.client.send_message_batch().queue_url(&self.url);
        for (i, body) in bodies.iter().enumerate() {
            let entry = SendMessageBatchRequestEntry::builder()
                .id(i.to_string())
                .message_body(body)
                .build()
                .map_err(|e| e.to_string())?;
            req = req.entries(entry);
        }
        let out = req
            .send()
            .await
            .map_err(|e| DisplayErrorContext(e).to_string())?;
        Ok(out
            .successful()
            .iter()
            .filter_map(|s| s.id().parse().ok())
            .collect())
    }
}

/// What a send actually did: accepted by the queue, or still rejected after the retries.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SendTotals {
    pub sent: u64,
    pub not_sent: u64,
}

impl SendTotals {
    fn add(&mut self, other: SendTotals) {
        self.sent += other.sent;
        self.not_sent += other.not_sent;
    }
}

/// Sends batches and retries what was not accepted.
pub struct Sender<'a> {
    pub queue: &'a dyn Queue,
    /// Wait before the first retry; doubles each time.
    pub backoff: Duration,
}

impl Sender<'_> {
    /// Sends `bodies` (at most `BATCH`). Counts what the queue accepted and what is still
    /// rejected after the retries; the two add up to `bodies.len()`.
    pub async fn send_batch(&self, bodies: Vec<String>) -> SendTotals {
        let total = bodies.len() as u64;
        let mut pending = bodies;
        for attempt in 0..=MAX_RETRIES {
            if pending.is_empty() {
                break;
            }
            if attempt > 0 {
                tokio::time::sleep(self.backoff * 2u32.pow(attempt - 1)).await;
            }
            let accepted: HashSet<usize> = match self.queue.send(&pending).await {
                Ok(ids) => ids.into_iter().collect(),
                Err(e) => {
                    eprintln!("send failed (attempt {}): {e}", attempt + 1);
                    HashSet::new()
                }
            };
            pending = pending
                .into_iter()
                .enumerate()
                .filter(|(i, _)| !accepted.contains(i))
                .map(|(_, body)| body)
                .collect();
        }
        let not_sent = pending.len() as u64;
        SendTotals {
            sent: total - not_sent,
            not_sent,
        }
    }
}

pub(crate) async fn list_prefixes(
    s3: &S3,
    bucket: &str,
    prefix: &str,
    scan: &mut Scan,
) -> Result<Vec<String>, BackfillError> {
    let mut out = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let mut req = s3
            .list_objects_v2()
            .bucket(bucket)
            .prefix(prefix)
            .delimiter("/");
        if let Some(t) = &token {
            req = req.continuation_token(t);
        }
        let page = req
            .send()
            .await
            .map_err(|e| BackfillError::S3(DisplayErrorContext(e).to_string()))?;
        scan.list_calls += 1;
        out.extend(
            page.common_prefixes()
                .iter()
                .filter_map(|p| p.prefix().map(str::to_string)),
        );
        match page.next_continuation_token() {
            Some(t) => token = Some(t.to_string()),
            None => return Ok(out),
        }
    }
}

/// One listed object, reduced to what the send needs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Item {
    pub key: String,
    pub etag: String,
    pub size: u64,
    pub archived: bool,
    /// LastModified, in seconds since 1970.
    pub modified_s: i64,
}

/// Walks one region folder in key order, from the `from` day to the `to` day, one page at a time.
/// Keys sort by day, so the walk starts at `from` and stops at the first key past `to`.
pub struct RegionPager<'a> {
    bucket: &'a str,
    region: String,
    from: NaiveDate,
    to: NaiveDate,
    token: Option<String>,
    done: bool,
}

impl<'a> RegionPager<'a> {
    pub fn new(args: &'a BackfillArgs, region: String) -> Self {
        Self {
            bucket: &args.bucket,
            region,
            from: args.from,
            to: args.to,
            token: None,
            done: false,
        }
    }

    /// The in-range objects of the next page, or None when the walk is over. A page can hold
    /// no objects (only keys before `from`), so keep calling until None.
    pub async fn next_page(
        &mut self,
        s3: &S3,
        scan: &mut Scan,
    ) -> Result<Option<Vec<Item>>, BackfillError> {
        if self.done {
            return Ok(None);
        }
        let mut req = s3
            .list_objects_v2()
            .bucket(self.bucket)
            .prefix(&self.region);
        req = match &self.token {
            Some(t) => req.continuation_token(t),
            None => req.start_after(list_start(&self.region, self.from)),
        };
        let page = req
            .send()
            .await
            .map_err(|e| BackfillError::S3(DisplayErrorContext(e).to_string()))?;
        scan.list_calls += 1;
        let mut items = Vec::new();
        for obj in page.contents() {
            let Some(key) = obj.key() else { continue };
            match day_position(&self.region, key, self.from, self.to) {
                Position::After => {
                    self.done = true;
                    break;
                }
                Position::InRange => {
                    let archived = obj
                        .storage_class()
                        .is_some_and(|c| matches!(c.as_str(), "GLACIER" | "DEEP_ARCHIVE"));
                    items.push(Item {
                        key: key.to_string(),
                        etag: obj.e_tag().unwrap_or_default().to_string(),
                        size: obj.size().unwrap_or(0).max(0) as u64,
                        archived,
                        modified_s: obj.last_modified().map_or(0, |t| t.secs()),
                    });
                }
                Position::Before | Position::NotADay => {}
            }
        }
        match page.next_continuation_token() {
            Some(t) if !self.done => self.token = Some(t.to_string()),
            _ => self.done = true,
        }
        Ok(Some(items))
    }
}

/// Every region folder of every trail root under the prefix. Lists only the folders, not the
/// objects. Fails when the prefix holds no folder of the source, so a wrong --prefix is an error
/// and not an empty run.
pub async fn region_folders(
    s3: &S3,
    args: &BackfillArgs,
    scan: &mut Scan,
) -> Result<Vec<String>, BackfillError> {
    let folder = args.source.folder();
    let mut root = args.prefix.clone();
    if !root.is_empty() && !root.ends_with('/') {
        root.push('/');
    }
    if args.source == Source::S3Access {
        let folders = s3_access_folders(s3, &args.bucket, &root, scan).await?;
        if folders.is_empty() {
            return Err(BackfillError::Usage(format!(
                "no S3 access logs with a folder per day under s3://{}/{root}. --prefix is the \
                 TargetPrefix of the logging configuration (default AWSLogs/). Nothing was sent.",
                args.bucket
            )));
        }
        scan.region_folders = folders.len() as u64;
        return Ok(folders);
    }
    let children = list_prefixes(s3, &args.bucket, &root, scan).await?;
    if prefix_is_account_folder(args.source, &children) {
        return Err(BackfillError::Usage(format!(
            "--prefix {root} is an account folder (it holds {folder}/). Use the folder above it: \
             the default --prefix AWSLogs/, or the folder that holds AWSLogs/."
        )));
    }
    let mut trail_roots = Vec::new();
    for child in children {
        let inner = list_prefixes(s3, &args.bucket, &child, scan).await?;
        trail_roots.extend(trail_roots_under(args.source, &child, &inner));
    }
    if trail_roots.is_empty() {
        return Err(BackfillError::Usage(format!(
            "no {folder} folders under s3://{}/{root}. --prefix is the folder that holds \
             AWSLogs/ (default AWSLogs/): for example --prefix AWSLogs/, or --prefix logs/ when \
             the trail writes to s3://{}/logs/AWSLogs/. Nothing was sent.",
            args.bucket, args.bucket
        )));
    }
    scan.accounts = trail_roots.len() as u64;
    let mut regions = Vec::new();
    for trail in &trail_roots {
        for region in list_prefixes(s3, &args.bucket, trail, scan).await? {
            scan.regions += 1;
            regions.push(region);
        }
    }
    let folders = day_roots(s3, args.source, &args.bucket, regions, scan).await?;
    scan.region_folders = folders.len() as u64;
    Ok(folders)
}

/// `<account>/<region>/<bucket>/`. Other logs in the bucket have a name in the place of the account or the
/// region: `<account>/CloudTrail/<region>/`.
fn is_s3_access_folder(folder: &str) -> bool {
    let mut names = folder.trim_end_matches('/').rsplit('/').skip(1);
    let region = names.next().unwrap_or_default();
    let account = names.next().unwrap_or_default();
    region.contains('-')
        && region.ends_with(|c: char| c.is_ascii_digit())
        && account.len() == 12
        && account.bytes().all(|b| b.is_ascii_digit())
}

/// The folders of S3 access logs that hold the days: `<prefix><account>/<region>/<bucket>/`. The prefix can
/// also be one of these folders.
pub async fn s3_access_folders(
    s3: &S3,
    bucket: &str,
    prefix: &str,
    scan: &mut Scan,
) -> Result<Vec<String>, BackfillError> {
    let is_year = |folder: &String| {
        let name = folder.trim_end_matches('/').rsplit('/').next();
        name.is_some_and(|n| n.len() == 4 && n.bytes().all(|b| b.is_ascii_digit()))
    };
    let mut found = Vec::new();
    let mut level = vec![prefix.to_string()];
    // The prefix, the accounts, the regions and the buckets.
    for _ in 0..4 {
        let mut below = Vec::new();
        for folder in level {
            let children = list_prefixes(s3, bucket, &folder, scan).await?;
            if children.iter().any(is_year) {
                if is_s3_access_folder(&folder) {
                    found.push(folder);
                }
            } else {
                below.extend(children);
            }
        }
        level = below;
    }
    Ok(found)
}

/// The folders that hold the days: the region folders, or the ones right under them.
pub async fn day_roots(
    s3: &S3,
    source: Source,
    bucket: &str,
    regions: Vec<String>,
    scan: &mut Scan,
) -> Result<Vec<String>, BackfillError> {
    if !source.folder_per_name() {
        return Ok(regions);
    }
    let mut folders = Vec::new();
    for region in &regions {
        folders.extend(list_prefixes(s3, bucket, region, scan).await?);
    }
    Ok(folders)
}

/// Counts what would be sent, without sending. Lists each region folder once, page by page.
pub async fn scan(s3: &S3, args: &BackfillArgs) -> Result<Scan, BackfillError> {
    let mut scan = Scan::default();
    for region in region_folders(s3, args, &mut scan).await? {
        let mut pager = RegionPager::new(args, region);
        while let Some(items) = pager.next_page(s3, &mut scan).await? {
            for item in items {
                scan.listed += 1;
                match disposition(args.source, &item.key, item.archived) {
                    Disposition::Send => {
                        scan.to_send += 1;
                        scan.to_send_bytes += item.size;
                    }
                    Disposition::Skipped("digest") => scan.skipped_digest += 1,
                    Disposition::Skipped("insight") => scan.skipped_insight += 1,
                    Disposition::Skipped(_) => scan.skipped_other += 1,
                    Disposition::Archived => {
                        scan.archived += 1;
                        scan.archived_bytes += item.size;
                    }
                }
            }
        }
    }
    Ok(scan)
}

/// Lists again and sends one notification per object, as the listing goes. Returns what the
/// queue accepted and what was not sent. These are counted at send time, so a bucket that
/// changed since `scan` still gives true numbers.
pub async fn send_all(
    s3: &S3,
    args: &BackfillArgs,
    sender: &Sender<'_>,
) -> Result<SendTotals, BackfillError> {
    let mut scan_state = Scan::default();
    let mut totals = SendTotals::default();
    let mut batch: Vec<String> = Vec::with_capacity(BATCH);
    for region in region_folders(s3, args, &mut scan_state).await? {
        let mut pager = RegionPager::new(args, region);
        while let Some(items) = pager.next_page(s3, &mut scan_state).await? {
            for item in items {
                if disposition(args.source, &item.key, item.archived) != Disposition::Send {
                    continue;
                }
                batch.push(notification_body(
                    &args.bucket,
                    &item.key,
                    &item.etag,
                    item.size,
                ));
                if batch.len() == BATCH {
                    totals.add(sender.send_batch(std::mem::take(&mut batch)).await);
                    stop_if_nothing_accepted(&totals)?;
                }
            }
        }
    }
    if !batch.is_empty() {
        totals.add(sender.send_batch(batch).await);
        stop_if_nothing_accepted(&totals)?;
    }
    Ok(totals)
}

/// A queue that rejects the whole first batch, retries included, is missing or not ours: stop
/// instead of retrying every batch of the range against it.
fn stop_if_nothing_accepted(totals: &SendTotals) -> Result<(), BackfillError> {
    if totals.sent == 0 && totals.not_sent > 0 {
        return Err(BackfillError::QueueUnavailable);
    }
    Ok(())
}

/// Whether to go ahead after the report. Non-interactive without --yes is an error, not a no.
pub fn confirm_sending(
    yes: bool,
    stdin_is_terminal: bool,
    ask: impl FnOnce() -> String,
) -> Result<(), BackfillError> {
    if yes {
        return Ok(());
    }
    if !stdin_is_terminal {
        return Err(BackfillError::NotInteractive);
    }
    let answer = ask();
    match answer.trim().to_ascii_lowercase().as_str() {
        "y" | "yes" => Ok(()),
        _ => Err(BackfillError::Usage("cancelled, nothing was sent".into())),
    }
}

fn print_report(scan: &Scan, args: &BackfillArgs) {
    let est = estimate(scan.to_send, scan.list_calls);
    println!(
        "bucket {} prefix {} days {}..={} (UTC delivery-date folders)",
        args.bucket, args.prefix, args.from, args.to
    );
    println!(
        "accounts {}, regions {}, region folders {}, LIST calls {}",
        scan.accounts, scan.regions, scan.region_folders, scan.list_calls
    );
    println!("objects listed: {}", scan.listed);
    println!(
        "to send: {} objects, {} bytes compressed",
        scan.to_send, scan.to_send_bytes
    );
    println!(
        "skipped by key: {} (digest {}, insight {}, other {})",
        scan.skipped_digest + scan.skipped_insight + scan.skipped_other,
        scan.skipped_digest,
        scan.skipped_insight,
        scan.skipped_other
    );
    println!(
        "archived (GLACIER or DEEP_ARCHIVE), not sent: {} objects, {} bytes",
        scan.archived, scan.archived_bytes
    );
    println!(
        "estimate, not exact (one benchmark run, small synthetic objects, docs/benchmark.md): about {:.1} min at {} objects/min, about ${:.2}",
        est.minutes, OBJECTS_PER_MIN, est.usd
    );
}

/// The CLI: scan, report, confirm, send. `endpoint` is the local S3 endpoint (RustFS) or None.
pub async fn run(args: BackfillArgs, endpoint: Option<&str>) -> Result<(), BackfillError> {
    if args.from > args.to {
        return Err(BackfillError::Usage("--from is after --to".into()));
    }
    // An unset Terraform output reaches us as an empty string.
    if !args.dry_run && args.queue_url.as_deref().unwrap_or_default().is_empty() {
        return Err(BackfillError::Usage(
            "--queue-url is required unless --dry-run. No backfill_queue_url output? Set \
             backfill_enabled = true in Terraform and apply: it creates the queue and its consumer."
                .into(),
        ));
    }
    let s3 = crate::process::s3_client(endpoint).await;
    let found = scan(&s3, &args).await?;
    print_report(&found, &args);
    if args.dry_run {
        return Ok(());
    }
    if found.to_send == 0 {
        println!("nothing to send");
        return Ok(());
    }
    confirm_sending(args.yes, std::io::stdin().is_terminal(), || {
        print!("send {} notifications? [y/N] ", found.to_send);
        let _ = std::io::stdout().flush();
        let mut line = String::new();
        let _ = std::io::stdin().lock().read_line(&mut line);
        line
    })?;

    let shared = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .load()
        .await;
    let queue = SqsQueue {
        client: aws_sdk_sqs::Client::new(&shared),
        url: args.queue_url.clone().unwrap_or_default(),
    };
    let sender = Sender {
        queue: &queue,
        backoff: Duration::from_millis(200),
    };
    let totals = send_all(&s3, &args, &sender).await?;
    println!(
        "sent {} notifications; not sent: {}",
        totals.sent, totals.not_sent
    );
    if totals.sent + totals.not_sent != found.to_send {
        println!(
            "note: the scan counted {} objects to send, the send saw {}; the bucket changed in between",
            found.to_send,
            totals.sent + totals.not_sent
        );
    }
    if totals.not_sent > 0 {
        return Err(BackfillError::Incomplete {
            not_sent: totals.not_sent,
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::key::decode_key as decode;
    use std::sync::Mutex;

    fn day(s: &str) -> NaiveDate {
        NaiveDate::parse_from_str(s, "%Y-%m-%d").unwrap()
    }

    #[test]
    fn s3_access_folders_are_told_from_the_ones_of_other_logs() {
        for (folder, is) in [
            ("AWSLogs/123456789012/us-east-1/web/", true),
            ("123456789012/us-gov-west-1/2026/", true),
            ("AWSLogs/123456789012/CloudTrail/us-east-1/", false),
            ("AWSLogs/123456789012/CloudTrail-Digest/us-east-1/", false),
            ("AWSLogs/123456789012/WAFLogs/us-east-1/acl/", false),
            ("AWSLogs/", false),
        ] {
            assert_eq!(is_s3_access_folder(folder), is, "{folder}");
        }
    }

    #[test]
    fn range_is_inclusive_at_both_ends() {
        let r = "AWSLogs/1/CloudTrail/us-east-1/";
        let (from, to) = (day("2026-12-30"), day("2027-01-01"));
        let at = |d: &str| format!("{r}{d}/x.json.gz");
        assert_eq!(
            day_position(r, &at("2026/12/29"), from, to),
            Position::Before
        );
        assert_eq!(
            day_position(r, &at("2026/12/30"), from, to),
            Position::InRange
        );
        assert_eq!(
            day_position(r, &at("2026/12/31"), from, to),
            Position::InRange
        );
        assert_eq!(
            day_position(r, &at("2027/01/01"), from, to),
            Position::InRange
        );
        assert_eq!(
            day_position(r, &at("2027/01/02"), from, to),
            Position::After
        );
    }

    #[test]
    fn single_day_range_holds_only_that_day() {
        let r = "r/";
        let d = day("2026-12-17");
        assert_eq!(
            day_position(r, "r/2026/12/16/a.json.gz", d, d),
            Position::Before
        );
        assert_eq!(
            day_position(r, "r/2026/12/17/a.json.gz", d, d),
            Position::InRange
        );
        assert_eq!(
            day_position(r, "r/2026/12/18/a.json.gz", d, d),
            Position::After
        );
    }

    #[test]
    fn listing_starts_just_before_the_from_day() {
        assert_eq!(list_start("r/", day("2026-12-17")), "r/2026/12/17/");
        // The first key of the from day sorts after the start, and the day before sorts before it.
        assert!("r/2026/12/17/a.json.gz" > "r/2026/12/17/");
        assert!("r/2026/12/16/z.json.gz" < "r/2026/12/17/");
    }

    #[test]
    fn keys_that_are_not_day_folders_are_not_in_range() {
        assert_eq!(
            day_position("r/", "r/notes.txt", day("2026-12-01"), day("2026-12-31")),
            Position::NotADay
        );
        assert_eq!(
            day_position("r/", "r/2026/13/40/a", day("2026-12-01"), day("2026-12-31")),
            Position::NotADay
        );
    }

    #[test]
    fn account_folder_as_prefix_is_recognised() {
        let account = vec![
            "AWSLogs/123456789012/CloudTrail/".to_string(),
            "AWSLogs/123456789012/CloudTrail-Digest/".to_string(),
        ];
        assert!(prefix_is_account_folder(Source::CloudTrail, &account));
        let org = vec!["AWSLogs/o-exampleorg/111111111111/".to_string()];
        assert!(!prefix_is_account_folder(Source::CloudTrail, &org));
    }

    #[test]
    fn account_folder_is_a_trail_root() {
        let inner = vec![
            "AWSLogs/123456789012/CloudTrail/".to_string(),
            "AWSLogs/123456789012/CloudTrail-Digest/".to_string(),
        ];
        assert_eq!(
            trail_roots_under(Source::CloudTrail, "AWSLogs/123456789012/", &inner),
            vec!["AWSLogs/123456789012/CloudTrail/"]
        );
    }

    #[test]
    fn organization_folder_gives_one_trail_root_per_account() {
        let inner = vec![
            "AWSLogs/o-exampleorg/111111111111/".to_string(),
            "AWSLogs/o-exampleorg/222222222222/".to_string(),
        ];
        assert_eq!(
            trail_roots_under(Source::CloudTrail, "AWSLogs/o-exampleorg/", &inner),
            vec![
                "AWSLogs/o-exampleorg/111111111111/CloudTrail/",
                "AWSLogs/o-exampleorg/222222222222/CloudTrail/",
            ]
        );
    }

    #[test]
    fn guardduty_is_found_next_to_a_trail() {
        let inner = vec![
            "AWSLogs/123456789012/CloudTrail/".to_string(),
            "AWSLogs/123456789012/GuardDuty/".to_string(),
        ];
        assert_eq!(
            trail_roots_under(Source::GuardDuty, "AWSLogs/123456789012/", &inner),
            vec!["AWSLogs/123456789012/GuardDuty/"]
        );
        assert!(prefix_is_account_folder(Source::GuardDuty, &inner));
        assert!(!prefix_is_account_folder(Source::GuardDuty, &inner[..1]));
    }

    #[test]
    fn custom_prefix_uses_the_same_layout_below_it() {
        let inner = vec!["cloudtrail/123456789012/CloudTrail/".to_string()];
        assert_eq!(
            trail_roots_under(Source::CloudTrail, "cloudtrail/123456789012/", &inner),
            vec!["cloudtrail/123456789012/CloudTrail/"]
        );
    }

    #[test]
    fn organization_trail_objects_are_sent_and_their_digests_skipped() {
        let base = "AWSLogs/o-exampleorg/123456789012";
        assert_eq!(
            disposition(
                Source::CloudTrail,
                &format!("{base}/CloudTrail/us-east-1/2026/12/17/a.json.gz"),
                false
            ),
            Disposition::Send
        );
        assert_eq!(
            disposition(
                Source::CloudTrail,
                &format!("{base}/CloudTrail-Digest/us-east-1/2026/12/17/a.json.gz"),
                false
            ),
            Disposition::Skipped("digest")
        );
    }

    #[test]
    fn glacier_objects_are_archived_and_not_sent() {
        assert_eq!(
            disposition(
                Source::CloudTrail,
                "AWSLogs/1/CloudTrail/us-east-1/2026/12/17/a.json.gz",
                true
            ),
            Disposition::Archived
        );
    }

    #[test]
    fn key_skips_win_over_archived_status() {
        assert_eq!(
            disposition(
                Source::CloudTrail,
                "AWSLogs/1/CloudTrail-Insight/us-east-1/2026/12/17/a.json.gz",
                true
            ),
            Disposition::Skipped("insight")
        );
    }

    #[test]
    fn encoded_key_round_trips_through_decode_key() {
        for key in [
            "AWSLogs/1/CloudTrail/a+b%3Ac.json.gz",
            "AWSLogs/1/CloudTrail/with space/ñ.json.gz",
            "AWSLogs/1/CloudTrail/100%25+.json.gz",
        ] {
            assert_eq!(decode(&encode_key(key)), key);
        }
    }

    #[test]
    fn notification_body_is_a_plain_s3_notification_with_unquoted_etag() {
        let body = notification_body("logs", "AWSLogs/1/CloudTrail/a b.json.gz", "\"e1\"", 42);
        let Ok(crate::handler::Plan::Objects(objects)) = crate::handler::plan(&body) else {
            panic!("expected objects");
        };
        assert_eq!(
            objects,
            vec![crate::handler::ObjectRef {
                bucket: "logs".into(),
                key: "AWSLogs/1/CloudTrail/a b.json.gz".into(),
                etag: "e1".into(),
                size: Some(42),
                check_table: false,
            }]
        );
    }

    #[test]
    fn estimate_is_a_guide_from_the_benchmark_numbers() {
        let e = estimate(253_000, 0);
        assert!((e.minutes - 1000.0).abs() < 1e-6);
        assert!(e.usd > 0.0);
        // LIST calls add their list price.
        assert!(estimate(0, 2000).usd > estimate(0, 0).usd);
    }

    #[test]
    fn non_interactive_without_yes_is_an_error_and_asks_nothing() {
        let asked = Mutex::new(false);
        let r = confirm_sending(false, false, || {
            *asked.lock().unwrap() = true;
            "y".into()
        });
        assert!(matches!(r, Err(BackfillError::NotInteractive)));
        assert!(!*asked.lock().unwrap());
    }

    #[test]
    fn yes_skips_the_question() {
        let r = confirm_sending(true, false, || panic!("must not ask"));
        assert!(r.is_ok());
    }

    #[test]
    fn answer_other_than_yes_cancels() {
        assert!(confirm_sending(false, true, || "n".into()).is_err());
        assert!(confirm_sending(false, true, || " YES ".into()).is_ok());
    }

    #[test]
    fn bad_day_is_a_usage_error() {
        assert!(parse_day("2026-02-30").is_err());
        assert!(parse_day("17/12/2026").is_err());
        assert!(parse_day("2026-12-17").is_ok());
    }

    /// Fails the first `fail_first` calls for entry index 0, then accepts everything.
    struct FlakyQueue {
        fail_first: Mutex<u32>,
        sent: Mutex<Vec<String>>,
    }

    #[async_trait]
    impl Queue for FlakyQueue {
        async fn send(&self, bodies: &[String]) -> Result<Vec<usize>, String> {
            self.sent.lock().unwrap().extend(bodies.iter().cloned());
            let mut fail = self.fail_first.lock().unwrap();
            if *fail > 0 && !bodies.is_empty() {
                *fail -= 1;
                return Ok((1..bodies.len()).collect());
            }
            Ok((0..bodies.len()).collect())
        }
    }

    struct DownQueue;

    #[async_trait]
    impl Queue for DownQueue {
        async fn send(&self, _: &[String]) -> Result<Vec<usize>, String> {
            Err("sqs unavailable".into())
        }
    }

    #[tokio::test]
    async fn partial_failures_are_retried_until_accepted() {
        let q = FlakyQueue {
            fail_first: Mutex::new(2),
            sent: Mutex::new(vec![]),
        };
        let sender = Sender {
            queue: &q,
            backoff: Duration::ZERO,
        };
        let bodies: Vec<String> = (0..3).map(|i| format!("m{i}")).collect();
        assert_eq!(
            sender.send_batch(bodies).await,
            SendTotals {
                sent: 3,
                not_sent: 0
            }
        );
        // Batch of 3, then the one rejected entry twice more: 3 + 1 + 1 bodies.
        assert_eq!(q.sent.lock().unwrap().len(), 5);
    }

    #[tokio::test]
    async fn entries_still_rejected_after_retries_are_counted() {
        let q = FlakyQueue {
            fail_first: Mutex::new(u32::MAX),
            sent: Mutex::new(vec![]),
        };
        let sender = Sender {
            queue: &q,
            backoff: Duration::ZERO,
        };
        let bodies: Vec<String> = (0..3).map(|i| format!("m{i}")).collect();
        // Index 0 is rejected on every attempt: first send plus 3 retries.
        assert_eq!(
            sender.send_batch(bodies).await,
            SendTotals {
                sent: 2,
                not_sent: 1
            }
        );
        assert_eq!(q.sent.lock().unwrap().len(), 3 + 3);
    }

    #[test]
    fn a_rejected_first_batch_stops_the_backfill_but_later_failures_do_not() {
        let none = SendTotals {
            sent: 0,
            not_sent: 10,
        };
        assert!(matches!(
            stop_if_nothing_accepted(&none),
            Err(BackfillError::QueueUnavailable)
        ));
        let some = SendTotals {
            sent: 10,
            not_sent: 10,
        };
        assert!(stop_if_nothing_accepted(&some).is_ok());
    }

    /// What `--queue-url "$(terraform output ...)"` gives when backfill_enabled is off.
    #[tokio::test]
    async fn an_empty_queue_url_is_refused_before_any_listing() {
        let args = BackfillArgs {
            bucket: "b".into(),
            source: Source::CloudTrail,
            prefix: "AWSLogs/".into(),
            from: day("2026-12-17"),
            to: day("2026-12-17"),
            queue_url: Some(String::new()),
            yes: true,
            dry_run: false,
        };
        let err = run(args, None).await.unwrap_err().to_string();
        assert!(err.contains("backfill_enabled = true"), "{err}");
    }

    #[tokio::test]
    async fn a_failed_call_counts_every_entry_as_not_sent() {
        let sender = Sender {
            queue: &DownQueue,
            backoff: Duration::ZERO,
        };
        let bodies: Vec<String> = (0..4).map(|i| format!("m{i}")).collect();
        assert_eq!(
            sender.send_batch(bodies).await,
            SendTotals {
                sent: 0,
                not_sent: 4
            }
        );
    }
}
