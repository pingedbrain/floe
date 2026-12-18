//! Idempotency ledger: claim before writing, complete after committing.
use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::operation::update_item::builders::UpdateItemFluentBuilder;
use aws_sdk_dynamodb::types::{AttributeValue, ReturnValue};

#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    #[error("ledger backend: {0}")]
    Backend(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Claim {
    /// No entry existed: the values below were just recorded.
    New {
        ingested_at_us: i64,
        parquet_path: String,
    },
    /// Pending entry from a crashed attempt: reuse its values so the bytes are identical.
    Resume {
        ingested_at_us: i64,
        parquet_path: String,
    },
    /// Already committed: ack without reading S3.
    AlreadyCompleted,
}

#[async_trait]
pub trait Ledger: Send + Sync {
    async fn claim(
        &self,
        pk: &str,
        ingested_at_us: i64,
        parquet_path: &str,
    ) -> Result<Claim, LedgerError>;
    async fn complete(&self, pk: &str) -> Result<(), LedgerError>;
}

#[derive(Debug, Clone)]
struct Entry {
    ingested_at_us: i64,
    parquet_path: String,
    completed: bool,
}

#[derive(Debug, Default)]
pub struct MemoryLedger(Mutex<HashMap<String, Entry>>);

#[async_trait]
impl Ledger for MemoryLedger {
    async fn claim(
        &self,
        pk: &str,
        ingested_at_us: i64,
        parquet_path: &str,
    ) -> Result<Claim, LedgerError> {
        let mut map = self.0.lock().unwrap();
        if let Some(e) = map.get(pk) {
            return Ok(if e.completed {
                Claim::AlreadyCompleted
            } else {
                Claim::Resume {
                    ingested_at_us: e.ingested_at_us,
                    parquet_path: e.parquet_path.clone(),
                }
            });
        }
        map.insert(
            pk.to_string(),
            Entry {
                ingested_at_us,
                parquet_path: parquet_path.to_string(),
                completed: false,
            },
        );
        Ok(Claim::New {
            ingested_at_us,
            parquet_path: parquet_path.to_string(),
        })
    }

    async fn complete(&self, pk: &str) -> Result<(), LedgerError> {
        if let Some(e) = self.0.lock().unwrap().get_mut(pk) {
            e.completed = true;
        }
        Ok(())
    }
}

const TTL_DAY_SECS: i64 = 86_400;

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn n(v: i64) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

/// Conditional claim (design §5). ReturnValues ALL_OLD: empty => New, populated => Resume.
fn claim_request(
    client: &Client,
    table: &str,
    pk: &str,
    now_us: i64,
    parquet_path: &str,
    ttl_days: i64,
) -> UpdateItemFluentBuilder {
    client
        .update_item()
        .table_name(table)
        .key("pk", s(pk))
        .update_expression(
            "SET ingested_at = if_not_exists(ingested_at, :now), \
             parquet_path = if_not_exists(parquet_path, :path), \
             completed = if_not_exists(completed, :false), #ttl = :ttl",
        )
        .condition_expression("attribute_not_exists(pk) OR completed = :false")
        .expression_attribute_names("#ttl", "ttl")
        .expression_attribute_values(":now", n(now_us))
        .expression_attribute_values(":path", s(parquet_path))
        .expression_attribute_values(":false", AttributeValue::Bool(false))
        .expression_attribute_values(":ttl", n(now_us / 1_000_000 + ttl_days * TTL_DAY_SECS))
        .return_values(ReturnValue::AllOld)
}

fn complete_request(client: &Client, table: &str, pk: &str) -> UpdateItemFluentBuilder {
    client
        .update_item()
        .table_name(table)
        .key("pk", s(pk))
        .update_expression("SET completed = :true")
        .expression_attribute_values(":true", AttributeValue::Bool(true))
}

#[derive(Debug, Clone)]
pub struct DynamoLedger {
    pub client: Client,
    pub table: String,
    pub ttl_days: i64,
}

#[async_trait]
impl Ledger for DynamoLedger {
    async fn claim(
        &self,
        pk: &str,
        ingested_at_us: i64,
        parquet_path: &str,
    ) -> Result<Claim, LedgerError> {
        let req = claim_request(
            &self.client,
            &self.table,
            pk,
            ingested_at_us,
            parquet_path,
            self.ttl_days,
        );
        match req.send().await {
            Ok(out) => match out.attributes() {
                Some(old) if !old.is_empty() => {
                    let ingested = old
                        .get("ingested_at")
                        .and_then(|v| v.as_n().ok())
                        .and_then(|v| v.parse().ok());
                    let path = old.get("parquet_path").and_then(|v| v.as_s().ok()).cloned();
                    match (ingested, path) {
                        (Some(ingested_at_us), Some(parquet_path)) => Ok(Claim::Resume {
                            ingested_at_us,
                            parquet_path,
                        }),
                        _ => Err(LedgerError::Backend(
                            "pending entry without ingested_at/parquet_path".into(),
                        )),
                    }
                }
                _ => Ok(Claim::New {
                    ingested_at_us,
                    parquet_path: parquet_path.to_string(),
                }),
            },
            Err(err) => match err.as_service_error() {
                Some(e) if e.is_conditional_check_failed_exception() => Ok(Claim::AlreadyCompleted),
                _ => Err(LedgerError::Backend(err.to_string())),
            },
        }
    }

    async fn complete(&self, pk: &str) -> Result<(), LedgerError> {
        complete_request(&self.client, &self.table, pk)
            .send()
            .await
            .map(|_| ())
            .map_err(|e| LedgerError::Backend(e.to_string()))
    }
}

#[cfg(test)]
mod dynamo_request_tests {
    use super::*;
    use aws_sdk_dynamodb::config::{BehaviorVersion, Region};
    use aws_sdk_dynamodb::operation::update_item::UpdateItemInput;

    const NOW_US: i64 = 1_800_000_000_000_000; // 2027-01-15T08:00:00Z
    const NOW_S: i64 = 1_800_000_000;

    fn test_client() -> Client {
        // Never sends: only used to build requests.
        Client::from_conf(
            aws_sdk_dynamodb::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .build(),
        )
    }

    fn built(req: UpdateItemFluentBuilder) -> UpdateItemInput {
        req.as_input().clone().build().unwrap()
    }

    fn value<'a>(input: &'a UpdateItemInput, name: &str) -> &'a AttributeValue {
        input
            .expression_attribute_values()
            .unwrap()
            .get(name)
            .unwrap()
    }

    #[test]
    fn claim_is_conditional_on_absent_or_pending_and_returns_all_old() {
        let input = built(claim_request(
            &test_client(),
            "floe-ledger",
            "pk1",
            NOW_US,
            "data/a.parquet",
            7,
        ));
        assert_eq!(input.table_name(), Some("floe-ledger"));
        assert_eq!(
            input.key().unwrap().get("pk").unwrap().as_s().unwrap(),
            "pk1"
        );
        assert_eq!(
            input.condition_expression(),
            Some("attribute_not_exists(pk) OR completed = :false")
        );
        assert_eq!(input.return_values(), Some(&ReturnValue::AllOld));
    }

    #[test]
    fn claim_sets_now_path_ttl_and_defaults() {
        let input = built(claim_request(
            &test_client(),
            "floe-ledger",
            "pk1",
            NOW_US,
            "data/a.parquet",
            7,
        ));
        assert_eq!(value(&input, ":now").as_n().unwrap(), &NOW_US.to_string());
        assert_eq!(value(&input, ":path").as_s().unwrap(), "data/a.parquet");
        assert_eq!(value(&input, ":false").as_bool().unwrap(), &false);
        // 7 days after the claim, in epoch seconds.
        assert_eq!(
            value(&input, ":ttl").as_n().unwrap(),
            &(NOW_S + 7 * 86_400).to_string()
        );
        let update = input.update_expression().unwrap();
        assert!(update.contains("if_not_exists(ingested_at, :now)"));
        assert!(update.contains("if_not_exists(parquet_path, :path)"));
        assert!(update.contains("if_not_exists(completed, :false)"));
        assert!(update.contains("#ttl = :ttl"));
        assert_eq!(
            input
                .expression_attribute_names()
                .unwrap()
                .get("#ttl")
                .unwrap(),
            "ttl"
        );
    }

    #[test]
    fn complete_marks_completed_true_on_the_same_key() {
        let input = built(complete_request(&test_client(), "floe-ledger", "pk1"));
        assert_eq!(input.table_name(), Some("floe-ledger"));
        assert_eq!(
            input.key().unwrap().get("pk").unwrap().as_s().unwrap(),
            "pk1"
        );
        assert_eq!(input.update_expression(), Some("SET completed = :true"));
        assert_eq!(value(&input, ":true").as_bool().unwrap(), &true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn new_claim_records_ingested_at_and_parquet_path() {
        let ledger = MemoryLedger::default();
        let claim = ledger.claim("pk1", 1_000, "data/a.parquet").await.unwrap();
        assert_eq!(
            claim,
            Claim::New {
                ingested_at_us: 1_000,
                parquet_path: "data/a.parquet".into()
            }
        );
    }

    #[tokio::test]
    async fn other_key_is_new_while_another_is_pending() {
        let ledger = MemoryLedger::default();
        ledger.claim("pk1", 1_000, "data/a.parquet").await.unwrap();
        let claim = ledger.claim("pk2", 2_000, "data/b.parquet").await.unwrap();
        assert_eq!(
            claim,
            Claim::New {
                ingested_at_us: 2_000,
                parquet_path: "data/b.parquet".into()
            }
        );
    }

    #[tokio::test]
    async fn completed_entry_is_already_completed() {
        let ledger = MemoryLedger::default();
        ledger.claim("pk1", 1_000, "data/a.parquet").await.unwrap();
        ledger.complete("pk1").await.unwrap();
        let claim = ledger.claim("pk1", 2_000, "data/b.parquet").await.unwrap();
        assert_eq!(claim, Claim::AlreadyCompleted);
    }

    #[tokio::test]
    async fn reclaim_before_complete_resumes_saved_values() {
        let ledger = MemoryLedger::default();
        ledger.claim("pk1", 1_000, "data/a.parquet").await.unwrap();
        let claim = ledger.claim("pk1", 2_000, "data/b.parquet").await.unwrap();
        assert_eq!(
            claim,
            Claim::Resume {
                ingested_at_us: 1_000,
                parquet_path: "data/a.parquet".into()
            }
        );
    }
}
