//! Lambda entrypoint: SQS batches in, `ReportBatchItemFailures` out; or the scheduled reconcile.
//! `Deps` is built once per cold start.
use std::sync::Arc;

use aws_config::BehaviorVersion;
use chrono::Utc;
use clap::{Parser, Subcommand};
use floe::backfill::{self, BackfillArgs, SqsQueue};
use floe::handler::handle;
use floe::ledger::{DynamoLedger, Ledger, MemoryLedger};
use floe::process::Deps;
use floe::reconcile::{self, Event};
use floe::{Config, LedgerKind};
use lambda_runtime::{Error, LambdaEvent, run, service_fn};

#[derive(Parser)]
#[command(
    name = "floe",
    version,
    about = "floe: AWS logs in S3 to an Iceberg table"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Send the log objects already in a bucket to the backfill queue (one notification per
    /// object). The range is the UTC delivery-date folder in the key, not the time in the file.
    Backfill(BackfillArgs),
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    // The Lambda runtime passes no arguments. With any, this is the CLI, same binary.
    if std::env::args_os().len() > 1 {
        let Command::Backfill(args) = Cli::parse().command;
        let endpoint = std::env::var("FLOE_S3_ENDPOINT").ok();
        if let Err(e) = backfill::run(args, endpoint.as_deref()).await {
            eprintln!("floe backfill: {e}");
            std::process::exit(1);
        }
        return Ok(());
    }
    let cfg = Config::from_env()?;
    let ledger: Arc<dyn Ledger> = match cfg.ledger {
        LedgerKind::DynamoDb => {
            let shared = aws_config::defaults(BehaviorVersion::latest()).load().await;
            Arc::new(DynamoLedger {
                client: aws_sdk_dynamodb::Client::new(&shared),
                table: cfg.ledger_table.clone(),
            })
        }
        LedgerKind::Memory => Arc::new(MemoryLedger::default()),
    };
    let deps = Arc::new(Deps::new(cfg, ledger).await?);

    run(service_fn(move |event: LambdaEvent<serde_json::Value>| {
        let deps = deps.clone();
        async move { invoke(&deps, event).await }
    }))
    .await
}

async fn invoke(
    deps: &Deps,
    event: LambdaEvent<serde_json::Value>,
) -> Result<serde_json::Value, Error> {
    let mut req = match reconcile::event(event.payload)? {
        Event::Sqs(batch) => return Ok(serde_json::to_value(handle(deps, batch).await)?),
        Event::Reconcile(req) => req,
    };
    req.source = deps.source;
    let shared = aws_config::defaults(BehaviorVersion::latest()).load().await;
    let queue = SqsQueue {
        client: aws_sdk_sqs::Client::new(&shared),
        url: req.queue_url.clone(),
    };
    // First, and whatever happens to it the check still runs: neither may hide the other.
    let retried = match &req.retry_failed {
        Some(retry) => reconcile::retry_failed(&queue.client, retry).await,
        None => Ok(()),
    };
    if let Err(e) = &retried {
        eprintln!("reconcile: {e}");
    }
    let counts = reconcile::run(
        &deps.s3,
        deps.ledger.as_ref(),
        &queue,
        &req,
        Utc::now(),
        event.context.deadline(),
        deps.custom_metrics,
    )
    .await
    .inspect_err(|e| eprintln!("reconcile failed: {e}"))?;
    retried?;
    Ok(serde_json::to_value(counts)?)
}
