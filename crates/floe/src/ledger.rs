//! Idempotency ledger: claim before writing, complete after committing.
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::error::DisplayErrorContext;
use aws_sdk_dynamodb::operation::update_item::builders::UpdateItemFluentBuilder;
use aws_sdk_dynamodb::types::{AttributeValue, KeysAndAttributes, ReturnValue};

/// BatchGetItem: the API maximum of keys.
const BATCH_GET: usize = 100;
/// Calls in a row that answer no key at all before giving up, with a doubling wait in between.
const BATCH_GET_STALLS: u32 = 5;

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
    /// The entries that exist among `pks` (no repeats), as pk to completed. Read only.
    async fn entries(&self, pks: &[String]) -> Result<HashMap<String, bool>, LedgerError>;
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

    async fn entries(&self, pks: &[String]) -> Result<HashMap<String, bool>, LedgerError> {
        let map = self.0.lock().unwrap();
        Ok(pks
            .iter()
            .filter_map(|pk| Some((pk.clone(), map.get(pk)?.completed)))
            .collect())
    }
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_string())
}

fn n(v: i64) -> AttributeValue {
    AttributeValue::N(v.to_string())
}

/// Conditional claim (design §5). ReturnValues ALL_OLD: empty => New, populated => Resume.
/// No TTL: entries stay, so a replay after `OPTIMIZE` still finds its ledger entry.
fn claim_request(
    client: &Client,
    table: &str,
    pk: &str,
    now_us: i64,
    parquet_path: &str,
) -> UpdateItemFluentBuilder {
    client
        .update_item()
        .table_name(table)
        .key("pk", s(pk))
        .update_expression(
            "SET ingested_at = if_not_exists(ingested_at, :now), \
             parquet_path = if_not_exists(parquet_path, :path), \
             completed = if_not_exists(completed, :false)",
        )
        .condition_expression("attribute_not_exists(pk) OR completed = :false")
        .expression_attribute_values(":now", n(now_us))
        .expression_attribute_values(":path", s(parquet_path))
        .expression_attribute_values(":false", AttributeValue::Bool(false))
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
}

#[async_trait]
impl Ledger for DynamoLedger {
    async fn claim(
        &self,
        pk: &str,
        ingested_at_us: i64,
        parquet_path: &str,
    ) -> Result<Claim, LedgerError> {
        let req = claim_request(&self.client, &self.table, pk, ingested_at_us, parquet_path);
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

    async fn entries(&self, pks: &[String]) -> Result<HashMap<String, bool>, LedgerError> {
        let backend = |e: String| LedgerError::Backend(e);
        let mut found = HashMap::new();
        for chunk in pks.chunks(BATCH_GET) {
            let mut keys: Vec<HashMap<String, AttributeValue>> = chunk
                .iter()
                .map(|pk| HashMap::from([("pk".to_string(), s(pk))]))
                .collect();
            let mut stalls = 0;
            while !keys.is_empty() {
                let asked = keys.len();
                let request = KeysAndAttributes::builder()
                    .set_keys(Some(keys))
                    .projection_expression("pk, completed")
                    .build()
                    .map_err(|e| backend(e.to_string()))?;
                let out = self
                    .client
                    .batch_get_item()
                    .request_items(&self.table, request)
                    .send()
                    .await
                    .map_err(|e| backend(DisplayErrorContext(e).to_string()))?;
                for item in out.responses.unwrap_or_default().into_values().flatten() {
                    let pk = item.get("pk").and_then(|v| v.as_s().ok());
                    let pk = pk.ok_or_else(|| backend("entry without pk".into()))?;
                    let completed = item.get("completed").and_then(|v| v.as_bool().ok());
                    found.insert(pk.clone(), completed == Some(&true));
                }
                // Throttled, or over 16 MB: ask again for what was not answered.
                keys = out
                    .unprocessed_keys
                    .unwrap_or_default()
                    .remove(&self.table)
                    .map(|k| k.keys)
                    .unwrap_or_default();
                if keys.len() == asked {
                    stalls += 1;
                    if stalls == BATCH_GET_STALLS {
                        return Err(backend(format!("{asked} keys left unprocessed")));
                    }
                    tokio::time::sleep(Duration::from_millis(50 << stalls)).await;
                }
            }
        }
        Ok(found)
    }
}

#[cfg(test)]
mod dynamo_request_tests {
    use super::*;
    use aws_sdk_dynamodb::config::{BehaviorVersion, Region};
    use aws_sdk_dynamodb::operation::update_item::UpdateItemInput;

    const NOW_US: i64 = 1_800_000_000_000_000; // 2027-01-15T08:00:00Z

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
    fn claim_sets_now_and_path_and_never_expires() {
        let input = built(claim_request(
            &test_client(),
            "floe-ledger",
            "pk1",
            NOW_US,
            "data/a.parquet",
        ));
        assert_eq!(value(&input, ":now").as_n().unwrap(), &NOW_US.to_string());
        assert_eq!(value(&input, ":path").as_s().unwrap(), "data/a.parquet");
        assert_eq!(value(&input, ":false").as_bool().unwrap(), &false);
        let update = input.update_expression().unwrap();
        assert!(update.contains("if_not_exists(ingested_at, :now)"));
        assert!(update.contains("if_not_exists(parquet_path, :path)"));
        assert!(update.contains("if_not_exists(completed, :false)"));
        // Entries never expire: the claim writes no TTL attribute.
        assert!(!update.contains("ttl"));
        assert!(input.expression_attribute_names().is_none());
        assert!(
            input
                .expression_attribute_values()
                .unwrap()
                .get(":ttl")
                .is_none()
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

/// `entries` against a stand-in HTTP server: the real client, request and response formats.
#[cfg(test)]
mod dynamo_batch_get_tests {
    use super::*;
    use aws_sdk_dynamodb::config::{BehaviorVersion, Credentials, Region};
    use serde_json::{Value, json};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::sync::{Arc, Mutex as StdMutex};

    /// Answers each request with `answer(requested pks)`; returns the ledger and the pks per call.
    fn ledger_with(
        answer: impl Fn(&[String]) -> Value + Send + 'static,
    ) -> (DynamoLedger, Arc<StdMutex<Vec<Vec<String>>>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let calls = Arc::new(StdMutex::new(Vec::new()));
        let seen = calls.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let (mut line, mut length) = (String::new(), 0);
                while reader.read_line(&mut line).unwrap() > 2 {
                    if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = v.trim().parse().unwrap();
                    }
                    line.clear();
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let body: Value = serde_json::from_slice(&body).unwrap();
                let pks: Vec<String> = body["RequestItems"]["t"]["Keys"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|k| k["pk"]["S"].as_str().unwrap().to_string())
                    .collect();
                let out = answer(&pks).to_string();
                seen.lock().unwrap().push(pks);
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\ncontent-type: application/x-amz-json-1.0\r\n\
                     content-length: {}\r\nconnection: close\r\n\r\n{out}",
                    out.len()
                )
                .unwrap();
            }
        });
        let client = Client::from_conf(
            aws_sdk_dynamodb::Config::builder()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .endpoint_url(url)
                .credentials_provider(Credentials::new("k", "s", None, None, "test"))
                .build(),
        );
        let table = "t".into();
        (DynamoLedger { client, table }, calls)
    }

    fn unprocessed(pks: &[String]) -> Value {
        if pks.is_empty() {
            return json!({});
        }
        let keys: Vec<Value> = pks.iter().map(|p| json!({"pk": {"S": p}})).collect();
        json!({"t": {"Keys": keys, "ProjectionExpression": "pk, completed"}})
    }

    /// pk "0" is completed, "1" pending, "2" absent, "3" completed and so on.
    fn items(pks: &[String]) -> Vec<Value> {
        pks.iter()
            .filter_map(|p| match p.parse::<u32>().unwrap() % 3 {
                0 => Some(json!({"pk": {"S": p}, "completed": {"BOOL": true}})),
                1 => Some(json!({"pk": {"S": p}, "completed": {"BOOL": false}})),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn every_key_is_answered_across_pages_and_unprocessed_keys() {
        // At most 60 keys answered per call, as when DynamoDB throttles or hits 16 MB.
        let (ledger, calls) = ledger_with(|pks| {
            let (now, later) = pks.split_at(pks.len().min(60));
            json!({"Responses": {"t": items(now)}, "UnprocessedKeys": unprocessed(later)})
        });
        let pks: Vec<String> = (0..250).map(|i| i.to_string()).collect();
        let found = ledger.entries(&pks).await.unwrap();
        for pk in &pks {
            let want = match pk.parse::<u32>().unwrap() % 3 {
                0 => Some(&true),
                1 => Some(&false),
                _ => None,
            };
            assert_eq!(found.get(pk), want, "{pk}");
        }
        let calls = calls.lock().unwrap();
        assert!(calls.iter().all(|c| c.len() <= 100), "the API limit");
        assert!(calls.len() > 3);
    }

    /// A key that was never answered must not look like an absent entry.
    #[tokio::test]
    async fn keys_left_unprocessed_are_an_error() {
        let (ledger, _) =
            ledger_with(|pks| json!({"Responses": {"t": []}, "UnprocessedKeys": unprocessed(pks)}));
        assert!(ledger.entries(&["0".to_string()]).await.is_err());
    }

    #[tokio::test]
    async fn no_keys_make_no_call() {
        let (ledger, calls) = ledger_with(|_| json!({}));
        assert!(ledger.entries(&[]).await.unwrap().is_empty());
        assert!(calls.lock().unwrap().is_empty());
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

    #[tokio::test]
    async fn entries_tells_completed_pending_and_absent_apart() {
        let ledger = MemoryLedger::default();
        ledger.claim("done", 1, "a").await.unwrap();
        ledger.complete("done").await.unwrap();
        ledger.claim("pending", 1, "b").await.unwrap();
        let pks = ["done", "pending", "absent"].map(String::from);
        let found = ledger.entries(&pks).await.unwrap();
        let want = [("done".to_string(), true), ("pending".to_string(), false)];
        assert_eq!(found, HashMap::from(want));
    }
}
