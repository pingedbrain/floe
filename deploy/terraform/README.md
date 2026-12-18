# floe: deploy/terraform

Plain Terraform (no terraspace). Creates the ingest path for CloudTrail:

S3 (CloudTrail logs) → S3 notification (`AWSLogs/`) → SQS (+ DLQ, maxReceiveCount 5) → Lambda `floe-ingest` (arm64, `provided.al2023`, `ReportBatchItemFailures`) → DynamoDB ledger (no TTL) + Glue Iceberg table in the warehouse bucket.

Status: validated (`terraform fmt`, `terraform validate`) and applied only in ephemeral AWS runs, where the DLQ alarm and the redrive procedure were exercised. The ledger TTL change (TTL explicitly disabled, `ledger_ttl_days` removed) is validated, not applied in AWS.

Resource names use the `name_prefix` variable (default `floe-e2e-`). The Glue database is `floe_e2e` (Glue does not accept dashes). Every resource carries `purpose=<purpose_tag>` (default `floe-e2e`). The Glue database name is the `glue_database` variable (default `floe_e2e`).

## Prerequisites

- Lambda bootstrap zip: `cargo lambda build --release --arm64 -p floe --output-format zip` (writes `target/lambda/floe/bootstrap.zip`, the default `lambda_zip_path`). Cross-linking needs `zig` on PATH.
- AWS credentials for the target account (for example an SSO profile named `my-profile`).

## Apply

```bash
cd deploy/terraform
eval "$(aws configure export-credentials --profile my-profile --format env)"
terraform init
terraform apply -var create_trail=true   # create_trail=false: no CloudTrail trail, bucket and queue only
```

The state is local (`terraform.tfstate`, gitignored). Do not commit it.

## Alarm on the DLQ

`aws_cloudwatch_metric_alarm.dlq_not_empty` fires when the DLQ holds one or more messages (`ApproximateNumberOfMessagesVisible > 0`, one 5-minute period). Each DLQ message is an S3 object that failed five receives. Set `alarm_sns_topic_arn` to an SNS topic to get a notification; leave it null and the alarm only changes state.

## Redrive (after the cause is fixed)

Move the failed messages back to the ingest queue:

```bash
DLQ_ARN=$(aws sqs get-queue-attributes --queue-url "$(terraform output -raw dlq_url)" --attribute-names QueueArn --query Attributes.QueueArn --output text)
INGEST_ARN=$(aws sqs get-queue-attributes --queue-url "$(terraform output -raw queue_url)" --attribute-names QueueArn --query Attributes.QueueArn --output text)
aws sqs start-message-move-task --source-arn "$DLQ_ARN" --destination-arn "$INGEST_ARN"
aws sqs list-message-move-tasks --source-arn "$DLQ_ARN"   # check status
```

Redriven objects go through the same ledger, so objects already committed are skipped as duplicates.

**Overwrite then redrive: fixed, tested locally, not re-run in AWS.** Found in the ephemeral run: the ledger key was built from the S3 sequencer, so the old message and the overwrite had different entries, and the Parquet name includes the notified ETag. Before the fix, overwriting a failed key with a valid object and then redriving the original message ingested the content twice, because the GET read the new content. Now the object GET is conditional: `If-Match` with the notified ETag (quoted, as HTTP requires; no condition when the ETag is empty). If the key was overwritten, the GET returns 412, the old message is acked as `superseded` (no data file, no commit, counted under `DuplicateObjects` with reason `superseded`), and the overwrite's own notification ingests the new content. Other GET errors still fail and are retried as before. Details in the Limits section of the root README.

Verified in the ephemeral run: an invalid `.json.gz` fails with `gzip: invalid gzip header`, lands in the DLQ after `maxReceiveCount` receives, the alarm goes to `ALARM` (datapoint `Maximum > 0`), and returns to `OK` about 5 minutes after the DLQ is empty.

## Maintenance (optional, `maintenance_enabled = true`)

Off by default. When on, EventBridge Scheduler runs Athena statements through an Athena workgroup (engine v3, results under `athena-results/` in the warehouse bucket):

| Job | Default schedule (UTC) | Statement |
|---|---|---|
| `retention` | daily 03:00 | `ALTER TABLE floe_e2e.cloudtrail SET TBLPROPERTIES ('vacuum_max_snapshot_age_seconds'='<snapshot_retention_s>')` |
| `vacuum` | daily 03:30 | `VACUUM floe_e2e.cloudtrail` (expires snapshots older than the retention, removes orphan files) |
| `optimize` | Sunday 04:00 | `OPTIMIZE floe_e2e.cloudtrail REWRITE DATA USING BIN_PACK` |

Variables: `snapshot_retention_s` (default 432000 = 5 days), `retention_schedule`, `vacuum_schedule`, `optimize_schedule`. The scheduler role can only start queries on the maintenance workgroup and touch the table, the warehouse prefix and `athena-results/`.

Caveat: after `VACUUM` or `OPTIMIZE`, time travel to expired snapshots is gone, and a file rewritten by `OPTIMIZE` is no longer referenced by the table (see `docs/compaction.md`).

Status: applied and exercised in an ephemeral AWS run (2026-12-18, `floe-ops-` prefix, destroyed afterwards). Verified: the EventBridge Scheduler path starts Athena (`ALTER`, `VACUUM`, `OPTIMIZE`) on the workgroup; `VACUUM` expired 36 snapshots to 1 with rows unchanged; `OPTIMIZE` rewrote 36 data files into 1. Numbers and the replay findings are in [`docs/compaction.md`](../../docs/compaction.md).

## Destroy

```bash
cd deploy/terraform
eval "$(aws configure export-credentials --profile my-profile --format env)"
# The Iceberg table is created by the Lambda, not by Terraform: drop it first so the warehouse prefix is empty.
aws glue delete-table --database-name floe_e2e --name cloudtrail || true
terraform destroy -var create_trail=true
```

Buckets use `force_destroy = true`, so `destroy` empties them. Verify nothing is left:

```bash
aws resourcegroupstaggingapi get-resources --tag-filters Key=purpose,Values=floe-e2e --query 'ResourceTagMappingList[].ResourceARN'
```

Glue databases do not take tags: check `aws glue get-database --name floe_e2e` separately.

## Notes

- Visibility timeout is `6 × (lambda_timeout_s + batch_window_s)` (AWS guidance for SQS event sources).
- `max_concurrency` is the event source mapping `MaximumConcurrency`. AWS documents a minimum of 2 and a maximum of 1000 ([API_ScalingConfig](https://docs.aws.amazon.com/lambda/latest/api/API_ScalingConfig.html)); the variable enforces the same range.
- Snapshot expiration is not managed by Terraform: floe creates the Glue table at runtime, so a `aws_glue_catalog_table_optimizer` cannot reference it. The command is in [`docs/compaction.md`](../../docs/compaction.md).
- Lambda reads `FLOE_*` env vars that match `Config::from_env` in `crates/floe/src/lib.rs`.
- The Glue database `location_uri` must NOT end with `/`. A trailing slash makes Iceberg write the table location as `warehouse//cloudtrail`, and Athena then cannot find the metadata (found in the e2e run).
