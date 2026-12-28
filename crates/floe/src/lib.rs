//! Lambda handler, ledger and Iceberg sink.
pub use floe_cloudtrail::Source;
use sha2::{Digest, Sha256};

pub mod backfill;
pub mod handler;
pub mod key;
pub mod ledger;
pub mod metrics;
pub mod process;
pub mod reconcile;
pub mod sink;

fn sha256_hex(input: &str) -> String {
    hex::encode(Sha256::digest(input.as_bytes()))
}

/// ETag without the surrounding quotes. ListObjectsV2 returns it quoted, S3 notifications do not:
/// every ETag-derived name goes through here so a live event and a backfill of one object agree.
pub fn normalize_etag(etag: &str) -> &str {
    etag.trim_matches('"')
}

/// Ledger PK: the object's content identity, not the event. A live notification and a backfill
/// of the same object share one entry.
pub fn ledger_pk(bucket: &str, key: &str, etag: &str) -> String {
    sha256_hex(&format!("{bucket}|{key}|{}", normalize_etag(etag)))
}

/// Deterministic data file name: same bucket, key and etag always give the same name.
pub fn parquet_name(bucket: &str, key: &str, etag: &str) -> String {
    format!(
        "{}.parquet",
        sha256_hex(&format!("{bucket}/{key}/{}", normalize_etag(etag)))
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogKind {
    Glue,
    Rest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LedgerKind {
    DynamoDb,
    Memory,
}

/// Runtime settings from env vars (design §6). Defaults are local-friendly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Config {
    /// Which logs this function ingests. One table each, so one function each.
    pub source: Source,
    pub catalog: CatalogKind,
    pub rest_uri: String,
    pub warehouse: Option<String>,
    pub namespace: String,
    pub table: String,
    pub ledger: LedgerKind,
    pub ledger_table: String,
    pub s3_endpoint: Option<String>,
    /// Look for every new file in the whole table on each commit (`Sink::commit_batch`).
    pub full_duplicate_check: bool,
    /// Emit counters as CloudWatch custom metrics (EMF) and not only as JSON log lines.
    pub custom_metrics: bool,
    /// Objects up to this size (KB, compressed) share one Parquet per batch and day. 0: none do.
    pub merge_below_kb: u64,
    /// Memory of the function, set by Lambda. Limits how many objects are unzipped at once.
    pub memory_mb: u32,
}

impl Config {
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    /// Same as `from_env` with an injected lookup, so tests don't touch process env.
    pub fn from_lookup(get: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let catalog = match get("FLOE_CATALOG").as_deref().unwrap_or("rest") {
            "rest" => CatalogKind::Rest,
            "glue" => CatalogKind::Glue,
            other => return Err(format!("FLOE_CATALOG must be glue or rest, got {other}")),
        };
        let warehouse = get("FLOE_WAREHOUSE").map(|w| w.trim_end_matches('/').to_string());
        if catalog == CatalogKind::Glue && warehouse.is_none() {
            return Err("FLOE_WAREHOUSE is required when FLOE_CATALOG=glue".into());
        }
        let ledger = match get("FLOE_LEDGER").as_deref().unwrap_or("dynamodb") {
            "dynamodb" => LedgerKind::DynamoDb,
            "memory" => LedgerKind::Memory,
            other => {
                return Err(format!(
                    "FLOE_LEDGER must be dynamodb or memory, got {other}"
                ));
            }
        };
        let flag = |name: &str| match get(name).as_deref().unwrap_or("false") {
            "true" => Ok(true),
            "false" => Ok(false),
            other => Err(format!("{name} must be true or false, got {other}")),
        };
        let source = match get("FLOE_SOURCE") {
            None => Source::default(),
            Some(name) => name.parse().map_err(|e| format!("FLOE_SOURCE {e}"))?,
        };
        let memory_mb = get("AWS_LAMBDA_FUNCTION_MEMORY_SIZE").and_then(|m| m.parse().ok());
        Ok(Config {
            source,
            memory_mb: memory_mb.unwrap_or(512),
            catalog,
            rest_uri: get("FLOE_REST_URI").unwrap_or_else(|| "http://localhost:8181".into()),
            warehouse,
            namespace: get("FLOE_NAMESPACE").unwrap_or_else(|| "floe".into()),
            table: get("FLOE_TABLE").unwrap_or_else(|| source.default_table().into()),
            ledger,
            ledger_table: get("FLOE_LEDGER_TABLE").unwrap_or_else(|| "floe-ledger".into()),
            s3_endpoint: get("FLOE_S3_ENDPOINT"),
            full_duplicate_check: flag("FLOE_FULL_DUPLICATE_CHECK")?,
            custom_metrics: flag("FLOE_CUSTOM_METRICS")?,
            merge_below_kb: match get("FLOE_MERGE_BELOW_KB") {
                None => 0,
                Some(kb) => kb.parse().map_err(|_| {
                    format!("FLOE_MERGE_BELOW_KB must be a whole number of KB, got {kb}")
                })?,
            },
        })
    }
}

#[cfg(test)]
mod naming_tests {
    use super::*;

    #[test]
    fn ledger_pk_is_sha256_of_bucket_key_etag() {
        assert_eq!(
            ledger_pk("b", "k", "s"),
            "0776a79adb38090e55c376501330151b0cb5d2c5b9f2f0c6d5ab23c838d22fa2"
        );
    }

    #[test]
    fn ledger_pk_is_stable_for_duplicate_notifications() {
        let first = ledger_pk(
            "my-bucket",
            "AWSLogs/1/CloudTrail/x.json.gz",
            "0055AED6DCD90",
        );
        let again = ledger_pk(
            "my-bucket",
            "AWSLogs/1/CloudTrail/x.json.gz",
            "0055AED6DCD90",
        );
        assert_eq!(first, again);
        assert_eq!(
            first,
            "bc6316372c3904d99a7cf7e5ca9465b8340d21472524cdfc8567bbb827fffd86"
        );
    }

    #[test]
    fn quoted_and_unquoted_etag_share_one_ledger_entry() {
        assert_eq!(
            ledger_pk("b", "k", "\"etag-1\""),
            ledger_pk("b", "k", "etag-1")
        );
    }

    #[test]
    fn quoted_and_unquoted_etag_give_the_same_parquet_name() {
        assert_eq!(
            parquet_name("b", "k", "\"etag-1\""),
            parquet_name("b", "k", "etag-1")
        );
    }

    #[test]
    fn normalize_etag_strips_only_surrounding_quotes() {
        assert_eq!(normalize_etag("\"abc\""), "abc");
        assert_eq!(normalize_etag("abc"), "abc");
        assert_eq!(normalize_etag("\"a\"b\""), "a\"b");
    }

    #[test]
    fn parquet_name_is_sha256_of_bucket_key_etag_with_extension() {
        assert_eq!(
            parquet_name("my-bucket", "AWSLogs/1/CloudTrail/x.json.gz", "etag-1"),
            "eef923b64716d49dd0495f28ca804a3d9c5c26bab44e87af3390a2f9b03f6f1d.parquet"
        );
    }

    #[test]
    fn parquet_name_changes_with_etag() {
        assert_ne!(
            parquet_name("b", "k", "etag-1"),
            parquet_name("b", "k", "etag-2")
        );
    }
}

#[cfg(test)]
mod config_tests {
    use super::*;
    use std::collections::HashMap;

    fn cfg(pairs: &[(&str, &str)]) -> Result<Config, String> {
        let env: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Config::from_lookup(|k| env.get(k).cloned())
    }

    #[test]
    fn empty_env_gives_design_defaults() {
        let c = cfg(&[]).unwrap();
        assert_eq!(c.catalog, CatalogKind::Rest);
        assert_eq!(c.rest_uri, "http://localhost:8181");
        assert_eq!(c.warehouse, None);
        assert_eq!(
            (c.namespace.as_str(), c.table.as_str()),
            ("floe", "cloudtrail")
        );
        assert_eq!(c.ledger, LedgerKind::DynamoDb);
        assert_eq!(c.ledger_table, "floe-ledger");
        assert_eq!(c.s3_endpoint, None);
        assert!(!c.full_duplicate_check && !c.custom_metrics);
        assert_eq!(c.merge_below_kb, 0);
    }

    #[test]
    fn glue_requires_warehouse() {
        assert!(cfg(&[("FLOE_CATALOG", "glue")]).is_err());
        let c = cfg(&[
            ("FLOE_CATALOG", "glue"),
            ("FLOE_WAREHOUSE", "s3://bucket/wh"),
        ])
        .unwrap();
        assert_eq!(c.catalog, CatalogKind::Glue);
        assert_eq!(c.warehouse.as_deref(), Some("s3://bucket/wh"));
    }

    #[test]
    fn overrides_are_read() {
        let c = cfg(&[
            ("FLOE_REST_URI", "http://rest:8181"),
            ("FLOE_NAMESPACE", "ct"),
            ("FLOE_TABLE", "events"),
            ("FLOE_LEDGER", "memory"),
            ("FLOE_LEDGER_TABLE", "ledger2"),
            ("FLOE_S3_ENDPOINT", "http://rustfs:9000"),
            ("FLOE_FULL_DUPLICATE_CHECK", "true"),
            ("FLOE_CUSTOM_METRICS", "true"),
            ("FLOE_MERGE_BELOW_KB", "512"),
        ])
        .unwrap();
        assert_eq!(c.rest_uri, "http://rest:8181");
        assert_eq!((c.namespace.as_str(), c.table.as_str()), ("ct", "events"));
        assert_eq!(c.ledger, LedgerKind::Memory);
        assert_eq!(c.ledger_table, "ledger2");
        assert_eq!(c.s3_endpoint.as_deref(), Some("http://rustfs:9000"));
        assert!(c.full_duplicate_check && c.custom_metrics);
        assert_eq!(c.merge_below_kb, 512);
    }

    #[test]
    fn guardduty_has_a_table_of_its_own() {
        let c = cfg(&[("FLOE_SOURCE", "guardduty")]).unwrap();
        assert_eq!(
            (c.source, c.table.as_str()),
            (Source::GuardDuty, "guardduty")
        );
        let c = cfg(&[("FLOE_SOURCE", "guardduty"), ("FLOE_TABLE", "findings")]).unwrap();
        assert_eq!(c.table, "findings");
        assert_eq!(cfg(&[]).unwrap().source, Source::CloudTrail);
    }

    #[test]
    fn invalid_values_are_errors() {
        assert!(cfg(&[("FLOE_SOURCE", "vpcflow")]).is_err());
        assert!(cfg(&[("FLOE_CATALOG", "hive")]).is_err());
        assert!(cfg(&[("FLOE_LEDGER", "redis")]).is_err());
        assert!(cfg(&[("FLOE_FULL_DUPLICATE_CHECK", "yes")]).is_err());
        assert!(cfg(&[("FLOE_MERGE_BELOW_KB", "-1")]).is_err());
        assert!(cfg(&[("FLOE_MERGE_BELOW_KB", "1MB")]).is_err());
    }
}

#[cfg(test)]
mod warehouse_tests {
    use super::*;

    #[test]
    fn warehouse_loses_trailing_slashes() {
        let c = Config::from_lookup(|k| match k {
            "FLOE_CATALOG" => Some("glue".into()),
            "FLOE_WAREHOUSE" => Some("s3://bucket/wh//".into()),
            _ => None,
        })
        .unwrap();
        assert_eq!(c.warehouse.as_deref(), Some("s3://bucket/wh"));
    }
}
