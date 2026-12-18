//! Lambda entrypoint: SQS batches in, `ReportBatchItemFailures` out. `Deps` is built once per cold start.
use std::sync::Arc;

use aws_config::BehaviorVersion;
use aws_lambda_events::event::sqs::{SqsBatchResponse, SqsEvent};
use clap::{Parser, Subcommand};
use floe::backfill::{self, BackfillArgs};
use floe::handler::handle;
use floe::ledger::{DynamoLedger, Ledger, MemoryLedger};
use floe::process::Deps;
use floe::{Config, LedgerKind};
use lambda_runtime::{Error, LambdaEvent, run, service_fn};

#[derive(Parser)]
#[command(
    name = "floe",
    about = "floe: CloudTrail logs in S3 to an Iceberg table"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Send the CloudTrail objects already in a bucket to the backfill queue (one notification per
    /// object). The range is the UTC delivery-date folder in the key, not the eventTime in the file.
    Backfill(BackfillArgs),
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    // The Lambda runtime passes no arguments. `floe backfill ...` is the CLI, same binary.
    if std::env::args().nth(1).as_deref() == Some("backfill") {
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

    run(service_fn(move |event: LambdaEvent<SqsEvent>| {
        let deps = deps.clone();
        async move { Ok::<SqsBatchResponse, Error>(handle(&deps, event.payload).await) }
    }))
    .await
}
