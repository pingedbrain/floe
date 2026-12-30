//! One S3 object = one claim and its Parquet files. The handler commits a whole SQS batch in
//! one `fast_append`, then completes each object; `process_object` does one object alone. With
//! `FLOE_MERGE_BELOW_KB`, small objects of a batch share their Parquet files.
use std::borrow::Cow;
use std::ops::Deref;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::RecordBatch;
use aws_config::BehaviorVersion;
use aws_sdk_s3::config::{Credentials, Region};
use futures::stream::{self, StreamExt};
use uuid::Uuid;

use floe_cloudtrail::{RowContext, Source, gunzip, unzipped_size};
use tokio::sync::Semaphore;

use crate::handler::ObjectRef;
use crate::ledger::{Claim, Ledger, LedgerError};
use iceberg::spec::DataFile;
use iceberg::table::Table;

use crate::sink::{
    CLOCK_SKEW_MS, CommitOutcome, FileSet, Layout, Sink, SinkError, layout, referenced_names,
    write_day_partitions, write_parquet,
};
use crate::{Config, ledger_pk, parquet_name};

/// Objects of a batch in flight at the same time. Most of the time of a small object is waiting for
/// S3 and DynamoDB. How many are unzipped at once is limited by memory instead (`Deps::memory`).
pub(crate) const IN_FLIGHT: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DupReason {
    /// Ledger already had this object completed: no S3 read, no write.
    AlreadyCompleted,
    /// An earlier attempt committed the file but crashed before marking the ledger.
    AlreadyReferenced,
    /// The object was overwritten after its notification: the notified ETag is gone (412). The
    /// overwrite has its own notification, which ingests the new content.
    Superseded,
}

impl DupReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AlreadyCompleted => "already_completed",
            Self::AlreadyReferenced => "already_referenced",
            Self::Superseded => "superseded",
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    /// Object read and committed by this attempt. 0 rows = no snapshot.
    Ingested { rows: usize },
    /// Not ingested again; no snapshot or data file added by this call.
    Duplicate(DupReason),
}

#[derive(Debug, thiserror::Error)]
pub enum ProcessError {
    #[error("s3 get: {0}")]
    S3(String),
    #[error(transparent)]
    Core(#[from] floe_cloudtrail::CoreError),
    #[error(transparent)]
    Sink(#[from] SinkError),
    #[error(transparent)]
    Ledger(#[from] LedgerError),
    #[error(
        "too large for this function: {0} MB of JSON, and it can take {1}. Raise lambda_memory_mb and redrive"
    )]
    TooLarge(u64, u64),
    /// The objects cannot share a file; each one goes alone.
    #[error("{0}")]
    NotMerged(&'static str),
    #[error("injected fault: {0}")]
    Injected(&'static str),
}

pub struct Deps {
    pub source: Source,
    pub s3: aws_sdk_s3::Client,
    pub ledger: Arc<dyn Ledger>,
    pub sink: Sink,
    /// `FLOE_CUSTOM_METRICS`: print counters as EMF lines.
    pub custom_metrics: bool,
    /// `FLOE_FULL_DUPLICATE_CHECK`: look every object up in the table before its claim.
    pub full_check: bool,
    /// Objects up to this many bytes share their Parquet files (`FLOE_MERGE_BELOW_KB`). 0: none do.
    pub merge_below: u64,
    /// Memory to unzip and parse objects, as KB of JSON (`memory_permits`).
    memory: Semaphore,
    memory_permits: u32,
    /// Test-only fault injection, compiled only with the `test-hooks` feature.
    #[cfg(feature = "test-hooks")]
    pub fail_before_commit: bool,
    #[cfg(feature = "test-hooks")]
    pub fail_after_commit: bool,
}

impl Deps {
    pub async fn new(cfg: Config, ledger: Arc<dyn Ledger>) -> Result<Self, ProcessError> {
        let s3 = s3_client(cfg.s3_endpoint.as_deref()).await;
        let sink = Sink::from_config(&cfg).await?;
        let memory_permits = memory_permits(cfg.memory_mb);
        Ok(Self {
            source: cfg.source,
            memory: Semaphore::new(memory_permits as usize),
            memory_permits,
            s3,
            ledger,
            sink,
            custom_metrics: cfg.custom_metrics,
            full_check: cfg.full_duplicate_check,
            merge_below: cfg.merge_below_kb.saturating_mul(1024),
            #[cfg(feature = "test-hooks")]
            fail_before_commit: false,
            #[cfg(feature = "test-hooks")]
            fail_after_commit: false,
        })
    }

    /// Bytes of objects that share a file, at most: what fits in the memory budget if they unzip to 25
    /// times their size. CloudTrail files usually unzip to 10 to 15 times.
    pub fn merge_total(&self) -> u64 {
        self.memory_permits as u64 * 1024 / 25
    }

    /// Fault points. Always false unless built with `test-hooks`.
    #[cfg(feature = "test-hooks")]
    pub fn fault_before_commit(&self) -> bool {
        self.fail_before_commit
    }
    #[cfg(not(feature = "test-hooks"))]
    pub fn fault_before_commit(&self) -> bool {
        false
    }
    #[cfg(feature = "test-hooks")]
    pub fn fault_after_commit(&self) -> bool {
        self.fail_after_commit
    }
    #[cfg(not(feature = "test-hooks"))]
    pub fn fault_after_commit(&self) -> bool {
        false
    }
}

/// KB of JSON that fit in memory at once, for a function of `memory_mb`. Parsing and writing an object
/// takes up to 3 times its JSON (measured with `examples/object_cost.rs`); 160 MB stay for the
/// process, the table metadata and the objects still compressed.
fn memory_permits(memory_mb: u32) -> u32 {
    memory_mb.saturating_sub(160).max(96) * 1024 / 3
}

/// Default AWS chain. With `FLOE_S3_ENDPOINT` (local RustFS): endpoint, path-style, dev creds.
pub async fn s3_client(endpoint: Option<&str>) -> aws_sdk_s3::Client {
    let shared = aws_config::defaults(BehaviorVersion::latest()).load().await;
    let mut b = aws_sdk_s3::config::Builder::from(&shared);
    if let Some(endpoint) = endpoint {
        let key = std::env::var("AWS_ACCESS_KEY_ID").unwrap_or_else(|_| "admin".into());
        let secret = std::env::var("AWS_SECRET_ACCESS_KEY").unwrap_or_else(|_| "password".into());
        b = b
            .endpoint_url(endpoint)
            .force_path_style(true)
            .region(Region::new(
                std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into()),
            ))
            .credentials_provider(Credentials::new(key, secret, None, None, "floe-local"));
    }
    aws_sdk_s3::Client::from_conf(b.build())
}

fn now_us() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock before 1970")
        .as_micros() as i64
}

/// An object after claim, read and write, before the commit.
pub enum Prepared {
    /// Nothing to commit: completed earlier, or 0 rows (already marked complete).
    Done(Outcome),
    /// An earlier attempt claimed it, and nothing was read or written now: see `ingested_before`.
    Resumed(Resumed),
    /// Files written at deterministic paths; commit them, then `complete(pk)`.
    Written {
        pk: String,
        rows: usize,
        set: FileSet,
    },
}

/// An object that an earlier attempt claimed, and the names of the files where that attempt, or one
/// after it, may have put its rows.
pub struct Resumed {
    pk: String,
    claimed_ms: i64,
    names: Vec<String>,
}

/// Which of these objects are in the table: completes them in the ledger and says so. The others can
/// be written.
///
/// Before the write and not only at the commit, because a retry writes to the same path. If the first
/// attempt was by another version of floe, the bytes may differ, and the table records the size of the
/// file it has. One read of the table, in its latest version, for all the objects of a batch.
pub async fn ingested_before(deps: &Deps, objects: &[Resumed]) -> Result<Vec<bool>, ProcessError> {
    let Some(since) = objects.iter().map(|o| o.claimed_ms).min() else {
        return Ok(Vec::new());
    };
    let names = objects.iter().flat_map(|o| o.names.clone()).collect();
    let table = deps.sink.load().await?;
    let found = referenced_names(&table, &names, since - CLOCK_SKEW_MS).await?;
    let mut out = Vec::with_capacity(objects.len());
    for o in objects {
        let known = o.names.iter().any(|n| found.contains(n));
        if known {
            deps.ledger.complete(&o.pk).await?;
        }
        out.push(known);
    }
    Ok(out)
}

/// Claim, GET, parse and write one object (design §4). Any error leaves the ledger pending, so
/// a redelivery resumes with the same `ingested_at` and Parquet path.
///
/// `table` must be loaded before this call: the duplicate check of a new claim relies on it being
/// older than the claim (`Sink::commit_batch`).
///
/// `checked`: `ingested_before` said that the table does not have it. Without that, an object that an
/// earlier attempt claimed comes back as `Resumed`.
pub async fn prepare_object(
    deps: &Deps,
    table: &Table,
    bucket: &str,
    key: &str,
    etag: &str,
    checked: bool,
) -> Result<Prepared, ProcessError> {
    let layout = layout(table)?;
    let pk = ledger_pk(bucket, key, etag);
    let path = data_path(&parquet_name(bucket, key, etag));
    let mut set = FileSet::default();
    let ingested_at_us = match deps.ledger.claim(&pk, now_us(), &path).await? {
        Claim::AlreadyCompleted => {
            let reason = DupReason::AlreadyCompleted;
            return Ok(Prepared::Done(Outcome::Duplicate(reason)));
        }
        Claim::New { ingested_at_us, .. } => ingested_at_us,
        Claim::Resume {
            ingested_at_us,
            parquet_path,
        } => {
            set.resumed = Some(ingested_at_us / 1000);
            // The first attempt put it in a file with other objects, which may be in the table. This
            // one is alone, at its own path, like every attempt after the first.
            if parquet_path != path {
                let name = parquet_path.rsplit('/').next().unwrap_or_default();
                set.others.push(name.to_string());
            }
            if !checked {
                let mut names = set.others;
                names.push(parquet_name(bucket, key, etag));
                return Ok(Prepared::Resumed(Resumed {
                    pk,
                    claimed_ms: ingested_at_us / 1000,
                    names,
                }));
            }
            ingested_at_us
        }
    };

    let Some((body, size)) = fetch(deps, bucket, key, etag).await? else {
        // The entry stays pending: content that goes back to this ETag (A -> B -> A) has its own
        // notification, and completing this one here would make that notification a duplicate and
        // drop the final A.
        return Ok(Prepared::Done(Outcome::Duplicate(DupReason::Superseded)));
    };

    let permits = deps.memory.acquire_many(kb(size));
    let _permit = permits.await.expect("the semaphore is never closed");
    let parts = parse(deps.source, layout, &body, size, key, ingested_at_us)?;
    let rows = row_count(&parts);
    if rows == 0 {
        deps.ledger.complete(&pk).await?;
        return Ok(Prepared::Done(Outcome::Ingested { rows }));
    }
    set.files = write(table, layout, parts, &path).await?;
    Ok(Prepared::Written { pk, rows, set })
}

/// What became of an object that was to share a file with others.
pub enum Member {
    /// Its rows are in the shared file.
    Merged,
    /// An earlier attempt claimed it: it goes alone (`prepare_object`).
    Alone,
    /// Nothing to commit, as in `Prepared::Done`.
    Done(Outcome),
}

/// Claim, GET, parse and write several small objects into one Parquet per day.
///
/// The claim records the path of the shared file, so a later attempt of an object that finds that
/// file in the table takes the object as ingested. That is only true if every object that recorded
/// the path is in the file, so any problem with any of them is an error for all, and the caller
/// prepares each one alone. The path is used by this call and by no other (docs/design.md 8.10).
pub async fn prepare_merged(
    deps: &Deps,
    table: &Table,
    objects: &[&ObjectRef],
) -> Result<(Vec<Member>, FileSet), ProcessError> {
    let layout = layout(table)?;
    let path = data_path(&format!("merged-{}.parquet", Uuid::new_v4().simple()));
    let pk = |o: &ObjectRef| ledger_pk(&o.bucket, &o.key, &o.etag);
    let claims = objects.iter().map(|o| {
        let (pk, path) = (pk(o), &path);
        async move { deps.ledger.claim(&pk, now_us(), path).await }
    });
    // All of them finish before an error is looked at: the caller claims the same objects again.
    let claims: Vec<_> = stream::iter(claims.collect::<Vec<_>>())
        .buffered(IN_FLIGHT)
        .collect()
        .await;

    let mut members = Vec::with_capacity(objects.len());
    let mut merged = Vec::new();
    for (i, claim) in claims.into_iter().enumerate() {
        members.push(match claim? {
            Claim::AlreadyCompleted => {
                Member::Done(Outcome::Duplicate(DupReason::AlreadyCompleted))
            }
            Claim::New { ingested_at_us, .. } => {
                merged.push((i, ingested_at_us));
                Member::Merged
            }
            // This same claim, sent twice by the SDK because the first answer was lost. As `Alone`
            // it would be missing from a file that its ledger entry names.
            Claim::Resume {
                ingested_at_us,
                parquet_path,
            } if parquet_path == path => {
                merged.push((i, ingested_at_us));
                Member::Merged
            }
            Claim::Resume { .. } => Member::Alone,
        });
    }

    let gets = merged.iter().map(|&(i, _)| {
        let o = objects[i];
        fetch(deps, &o.bucket, &o.key, &o.etag)
    });
    let bodies: Vec<_> = stream::iter(gets.collect::<Vec<_>>())
        .buffered(IN_FLIGHT)
        .collect()
        .await;
    let mut read = Vec::with_capacity(merged.len());
    for ((i, ingested_at_us), body) in merged.into_iter().zip(bodies) {
        let superseded = ProcessError::NotMerged("an object was overwritten");
        let (body, size) = body?.ok_or(superseded)?;
        read.push((i, ingested_at_us, body, size));
    }

    let total: u64 = read.iter().map(|(.., size)| kb(*size) as u64).sum();
    if total > deps.memory_permits as u64 {
        return Err(ProcessError::NotMerged(
            "together they do not fit in memory",
        ));
    }
    let permits = deps.memory.acquire_many(total as u32);
    let _permit = permits.await.expect("the semaphore is never closed");
    let mut set = FileSet::default();
    let mut all = Vec::new();
    for (i, ingested_at_us, body, size) in read {
        let o = objects[i];
        let parts = parse(deps.source, layout, &body, size, &o.key, ingested_at_us)?;
        if row_count(&parts) == 0 {
            deps.ledger.complete(&pk(o)).await?;
            members[i] = Member::Done(Outcome::Ingested { rows: 0 });
            continue;
        }
        all.extend(parts);
        // Where another attempt of this object puts it.
        set.others.push(parquet_name(&o.bucket, &o.key, &o.etag));
    }
    if !all.is_empty() {
        set.files = write(table, layout, all, &path).await?;
    }
    Ok((members, set))
}

fn data_path(name: &str) -> String {
    format!("data/{name}")
}

/// The object's bytes and their size unzipped, or None when the notified version was overwritten (412). One that does not fit
/// in the memory budget is an error: running out of memory would fail its whole batch with it.
async fn fetch(
    deps: &Deps,
    bucket: &str,
    key: &str,
    etag: &str,
) -> Result<Option<(impl Deref<Target = [u8]>, usize)>, ProcessError> {
    let mut get = deps.s3.get_object().bucket(bucket).key(key);
    // Notifications carry the ETag unquoted; If-Match needs the quoted form. Empty: no condition.
    if !etag.is_empty() {
        get = get.if_match(format!("\"{etag}\""));
    }
    let object = match get.send().await {
        Ok(object) => object,
        Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 412) => return Ok(None),
        Err(e) => return Err(ProcessError::S3(e.to_string())),
    };
    let max_kb = deps.memory_permits as u64;
    let fits = |kb: u64| match kb > max_kb {
        true => Err(ProcessError::TooLarge(kb / 1024, max_kb / 1024)),
        false => Ok(()),
    };
    fits(object.content_length().unwrap_or(0).max(0) as u64 / 1024)?;
    let body = object.body.collect().await;
    let body = body.map_err(|e| ProcessError::S3(e.to_string()))?;
    let body = body.into_bytes();
    let size = match deps.source.is_gzip() {
        true => unzipped_size(&body),
        false => body.len(),
    };
    fits(kb(size) as u64)?;
    Ok(Some((body, size)))
}

fn kb(size: usize) -> u32 {
    (size / 1024).max(1) as u32
}

/// The rows of an object by day. An unpartitioned table has one part.
fn parse(
    source: Source,
    layout: Layout,
    body: &[u8],
    size: usize,
    key: &str,
    ingested_at_us: i64,
) -> Result<Vec<(i32, RecordBatch)>, floe_cloudtrail::CoreError> {
    let file = match source.is_gzip() {
        true => Cow::Owned(gunzip(body, size)?),
        false => Cow::Borrowed(body),
    };
    let ctx = RowContext {
        source_key: key.to_string(),
        ingested_at_us,
    };
    match layout {
        Layout::Unpartitioned => Ok(vec![(0, source.parse(&file, &ctx)?)]),
        Layout::Day => source.parse_by_day(&file, &ctx),
    }
}

fn row_count(parts: &[(i32, RecordBatch)]) -> usize {
    parts.iter().map(|(_, b)| b.num_rows()).sum()
}

async fn write(
    table: &Table,
    layout: Layout,
    parts: Vec<(i32, RecordBatch)>,
    path: &str,
) -> Result<Vec<DataFile>, SinkError> {
    match layout {
        Layout::Unpartitioned => {
            let batches = parts.into_iter().map(|(_, b)| b).collect();
            write_parquet(table, batches, path).await
        }
        Layout::Day => write_day_partitions(table, parts, path).await,
    }
}

/// An object without a ledger entry whose data file the table already has (reconcile): record it as
/// completed. Nothing is read or written, so the file in the table stays as it is.
pub async fn complete_known(
    deps: &Deps,
    bucket: &str,
    key: &str,
    etag: &str,
) -> Result<DupReason, LedgerError> {
    let pk = ledger_pk(bucket, key, etag);
    let path = data_path(&parquet_name(bucket, key, etag));
    if deps.ledger.claim(&pk, now_us(), &path).await? == Claim::AlreadyCompleted {
        return Ok(DupReason::AlreadyCompleted);
    }
    deps.ledger.complete(&pk).await?;
    Ok(DupReason::AlreadyReferenced)
}

/// One object on its own: prepare, one `fast_append`, complete.
pub async fn process_object(
    deps: &Deps,
    bucket: &str,
    key: &str,
    etag: &str,
) -> Result<Outcome, ProcessError> {
    let base = deps.sink.load().await?;
    let mut checked = false;
    let (pk, rows, set) = loop {
        match prepare_object(deps, &base, bucket, key, etag, checked).await? {
            Prepared::Done(out) => return Ok(out),
            Prepared::Written { pk, rows, set } => break (pk, rows, set),
            Prepared::Resumed(object) => {
                if ingested_before(deps, &[object]).await?[0] {
                    return Ok(Outcome::Duplicate(DupReason::AlreadyReferenced));
                }
                checked = true;
            }
        }
    };
    if deps.fault_before_commit() {
        return Err(ProcessError::Injected("before commit"));
    }
    let committed = deps.sink.commit(&base, set).await?;
    if deps.fault_after_commit() {
        return Err(ProcessError::Injected("after commit"));
    }
    deps.ledger.complete(&pk).await?;
    Ok(match committed {
        CommitOutcome::Committed => Outcome::Ingested { rows },
        CommitOutcome::AlreadyReferenced => Outcome::Duplicate(DupReason::AlreadyReferenced),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_budget_grows_with_the_function_and_is_never_empty() {
        assert_eq!(memory_permits(512), 352 * 1024 / 3);
        assert_eq!(memory_permits(1769), 1609 * 1024 / 3);
        assert_eq!(memory_permits(128), 32 * 1024);
        assert_eq!(memory_permits(0), 32 * 1024);
    }
}
