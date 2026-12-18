//! Lambda entrypoint: SQS batches in, `ReportBatchItemFailures` out. `Deps` is built once per cold start.
use std::sync::Arc;

use aws_config::BehaviorVersion;
use aws_lambda_events::event::sqs::{SqsBatchResponse, SqsEvent};
use floe::handler::handle;
use floe::ledger::{DynamoLedger, Ledger, MemoryLedger};
use floe::process::Deps;
use floe::{Config, LedgerKind};
use lambda_runtime::{Error, LambdaEvent, run, service_fn};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let cfg = Config::from_env()?;
    let ledger: Arc<dyn Ledger> = match cfg.ledger {
        LedgerKind::DynamoDb => {
            let shared = aws_config::defaults(BehaviorVersion::latest()).load().await;
            Arc::new(DynamoLedger {
                client: aws_sdk_dynamodb::Client::new(&shared),
                table: cfg.ledger_table.clone(),
                ttl_days: cfg.ledger_ttl_days,
            })
        }
        LedgerKind::Memory => Arc::new(MemoryLedger::default()),
    };
    let deps = Arc::new(Deps::new(cfg, ledger).await?);

    run(service_fn(move |event: LambdaEvent<SqsEvent>| {
        let deps = deps.clone();
        async move { Ok::<SqsBatchResponse, Error>(handle(&deps, event.payload).await) }
    }))
    .await
}
