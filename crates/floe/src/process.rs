//! One S3 object = one claim and its Parquet files. The handler commits a whole SQS batch in
//! one `fast_append`, then completes each object; `process_object` does one object alone.
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use aws_config::BehaviorVersion;
use aws_sdk_s3::config::{Credentials, Region};

use floe_cloudtrail::{RowContext, gunzip, parse_cloudtrail, parse_cloudtrail_by_day};

use crate::ledger::{Claim, Ledger, LedgerError};
use iceberg::spec::DataFile;

use crate::sink::{CommitOutcome, Layout, Sink, SinkError};
use crate::{Config, ledger_pk, parquet_name};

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
    #[error("injected fault: {0}")]
    Injected(&'static str),
}

pub struct Deps {
    pub s3: aws_sdk_s3::Client,
    pub ledger: Arc<dyn Ledger>,
    pub sink: Sink,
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
        Ok(Self {
            s3,
            ledger,
            sink,
            #[cfg(feature = "test-hooks")]
            fail_before_commit: false,
            #[cfg(feature = "test-hooks")]
            fail_after_commit: false,
        })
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
    /// Files written at deterministic paths; commit them, then `complete(pk)`.
    Written {
        pk: String,
        files: Vec<DataFile>,
        rows: usize,
    },
}

/// Claim, GET, parse and write one object (design §4). Any error leaves the ledger pending, so
/// a redelivery resumes with the same `ingested_at` and Parquet path.
pub async fn prepare_object(
    deps: &Deps,
    layout: Layout,
    bucket: &str,
    key: &str,
    etag: &str,
) -> Result<Prepared, ProcessError> {
    let pk = ledger_pk(bucket, key, etag);
    let path = format!("data/{}", parquet_name(bucket, key, etag));
    let (ingested_at_us, parquet_path) = match deps.ledger.claim(&pk, now_us(), &path).await? {
        Claim::AlreadyCompleted => {
            return Ok(Prepared::Done(Outcome::Duplicate(
                DupReason::AlreadyCompleted,
            )));
        }
        Claim::New {
            ingested_at_us,
            parquet_path,
        }
        | Claim::Resume {
            ingested_at_us,
            parquet_path,
        } => (ingested_at_us, parquet_path),
    };

    let mut get = deps.s3.get_object().bucket(bucket).key(key);
    // Notifications carry the ETag unquoted; If-Match needs the quoted form. Empty: no condition.
    if !etag.is_empty() {
        get = get.if_match(format!("\"{etag}\""));
    }
    let object = match get.send().await {
        Ok(object) => object,
        // 412: the notified version was overwritten. The entry stays pending: content that goes
        // back to this ETag (A -> B -> A) has its own notification, and completing this one here
        // would make that notification a duplicate and drop the final A.
        Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 412) => {
            return Ok(Prepared::Done(Outcome::Duplicate(DupReason::Superseded)));
        }
        Err(e) => return Err(ProcessError::S3(e.to_string())),
    };
    let body = object
        .body
        .collect()
        .await
        .map_err(|e| ProcessError::S3(e.to_string()))?
        .into_bytes();

    let json = gunzip(&body)?;
    let ctx = RowContext {
        source_key: key.to_string(),
        ingested_at_us,
    };
    let mut parts = match layout {
        Layout::Unpartitioned => vec![(0, parse_cloudtrail(&json, &ctx)?)],
        Layout::Day => parse_cloudtrail_by_day(&json, &ctx)?,
    };
    let rows: usize = parts.iter().map(|(_, b)| b.num_rows()).sum();
    if rows == 0 {
        deps.ledger.complete(&pk).await?;
        return Ok(Prepared::Done(Outcome::Ingested { rows }));
    }

    let files = match layout {
        Layout::Unpartitioned => {
            deps.sink
                .write_parquet(parts.remove(0).1, &parquet_path)
                .await?
        }
        Layout::Day => deps.sink.write_day_partitions(parts, &parquet_path).await?,
    };
    Ok(Prepared::Written { pk, files, rows })
}

/// One object on its own: prepare, one `fast_append`, complete.
pub async fn process_object(
    deps: &Deps,
    bucket: &str,
    key: &str,
    etag: &str,
) -> Result<Outcome, ProcessError> {
    let layout = deps.sink.layout().await?;
    let (pk, files, rows) = match prepare_object(deps, layout, bucket, key, etag).await? {
        Prepared::Done(out) => return Ok(out),
        Prepared::Written { pk, files, rows } => (pk, files, rows),
    };
    if deps.fault_before_commit() {
        return Err(ProcessError::Injected("before commit"));
    }
    let committed = deps.sink.commit(files).await?;
    if deps.fault_after_commit() {
        return Err(ProcessError::Injected("after commit"));
    }
    deps.ledger.complete(&pk).await?;
    Ok(match committed {
        CommitOutcome::Committed => Outcome::Ingested { rows },
        CommitOutcome::AlreadyReferenced => Outcome::Duplicate(DupReason::AlreadyReferenced),
    })
}
