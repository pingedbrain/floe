# floe: deploy/terraform

Plain Terraform (no terraspace). Creates the ingest path for one source, CloudTrail or, with `log_source`, [GuardDuty findings](../../docs/guide.md#guardduty-findings), [VPC Flow Logs](../../docs/guide.md#vpc-flow-logs), [load balancer access logs](../../docs/guide.md#load-balancer-access-logs), [AWS WAF logs](../../docs/guide.md#aws-waf-logs), [DNS query logs](../../docs/guide.md#dns-query-logs) or [S3 access logs](../../docs/guide.md#s3-access-logs):

Source bucket (created, or yours: see below) → object events (S3 notification, SNS or EventBridge) → SQS (+ DLQ, maxReceiveCount 5) → Lambda `floe-ingest` (arm64, `provided.al2023`, `ReportBatchItemFailures`) → DynamoDB ledger (no TTL) + Glue Iceberg table in the warehouse bucket.

Status: validated (`terraform fmt`, `terraform validate`) and applied only in ephemeral AWS runs. The 2026-12-19 run applied `eventbridge` and `sns` modes to an existing bucket with KMS, switched between them, and exercised the redrive procedure; the numbers are in the CHANGELOG. The DLQ alarm was exercised in an earlier run. The `moved` block (upgrade from the `logs` notification name) is not exercised in AWS: the run created the stack fresh.

Resource names use the `name_prefix` variable (default `floe-`). The Glue database name is the `glue_database` variable (default `floe`). Every resource carries `purpose=<purpose_tag>` (default `floe`). Changing these defaults recreates resources: set the old values explicitly if you rely on them.

## Prerequisites

- Lambda bootstrap zip: `cargo lambda build --release --arm64 -p floe --output-format zip` (writes `target/lambda/floe/bootstrap.zip`, the default `lambda_zip_path`). Cross-linking needs `zig` on PATH.
- AWS credentials for the target account (for example an SSO profile named `my-profile`).

## Apply

```bash
cd deploy/terraform
eval "$(aws configure export-credentials --profile my-profile --format env)"
echo 'create_trail = true' >> terraform.tfvars   # without it: no CloudTrail trail, bucket and queue only
# echo 'trail_multi_region = true' >> terraform.tfvars   # every region and the global services (IAM)
terraform init
terraform apply
```

Keep every setting in `terraform.tfvars` (gitignored). One passed with `-var` and left out of the next `apply` goes back to its default, and for `create_trail` that means deleting the trail.

The state is local (`terraform.tfstate`, gitignored). Do not commit it.

A new notification can take about five minutes to start working, and S3 does not resend what it missed. The daily reconcile picks those objects up (below). With `reconcile_enabled = false`, run `floe backfill` for today's date about ten minutes after the first apply or after changing `source_events`.

## Existing source bucket

Set `source_bucket` to read CloudTrail logs from a bucket you already have. floe then never creates, changes or destroys that bucket. Choose how its object events reach the queue with `source_events` (required with `source_bucket`, rejected without it):

| `source_events` | What Terraform does to the bucket | Requirements |
|---|---|---|
| `sns` | Nothing. Subscribes the queue to `source_sns_topic_arn` with raw message delivery. | The bucket's notifications already go to that topic. The topic policy must let the queue's account subscribe. |
| `eventbridge` | Nothing to the notifications. Adds an EventBridge rule on the bucket and `source_prefix`. | Same account. EventBridge must be enabled on the bucket (below). |
| `s3` | **Replaces every notification on the bucket** with the one floe needs. | Same account. Only if floe should own the bucket's notifications. |

**`sns` needs the bucket's own rule, and S3 rejects overlaps.** S3 does not allow two rules for the same event type with overlapping prefixes and suffixes. If the bucket already has a queue or topic rule on `s3:ObjectCreated:*` with the same prefix as `source_prefix` (`AWSLogs/`), adding the topic rule fails with `InvalidArgument: Configuration is ambiguously defined`. Terraform does not change the bucket in this mode, so you make the change: give the existing rule a prefix that does not overlap (the 2026-12-19 run moved the existing queue rule to `unrelated/`, so that queue stopped receiving `AWSLogs/` events), then add the topic rule with prefix `AWSLogs/`. Check the bucket with `get-bucket-notification-configuration` before and after.

Enabling EventBridge on the bucket without dropping its notifications: in the console, open the bucket's Properties, Amazon EventBridge, Edit, and turn on "Send notifications to Amazon EventBridge". With the CLI, `put-bucket-notification-configuration` replaces the whole configuration, so read it first and keep every existing entry:

```bash
aws s3api get-bucket-notification-configuration --bucket my-logs > notif.json
# add "EventBridgeConfiguration": {} to notif.json and keep every other key as it is
aws s3api put-bucket-notification-configuration --bucket my-logs --notification-configuration file://notif.json
```

The same-account rule for `eventbridge` and `s3` is not checked at plan time: the module does not know the bucket's owner. An EventBridge rule on a bucket in another account never fires.

Other options for an existing bucket:
- `source_kms_key_arn`: the Lambda role gets `kms:Decrypt` on that key only. A key in another account needs a key policy that allows the `lambda_role_arn` output to decrypt.
- `source_prefix` (default `AWSLogs/`): used by the notification filter, the EventBridge pattern and the IAM read policy. Organization trails live under the same prefix as `AWSLogs/<org-id>/<account>/CloudTrail/...`.
- Another account: the Lambda role also needs read access through the owner's bucket policy. `terraform output -raw source_bucket_policy_statement` prints the statement to add. The daily reconcile also lists the bucket, so add the statement of `terraform output -raw source_bucket_list_policy_statement` too (`s3:ListBucket`, limited to `source_prefix`), or set `reconcile_enabled = false`: without it every run fails with AccessDenied and the `ingest-errors` alarm fires. The cross-account path (bucket policy, KMS and SNS subscribe) is written from the AWS documentation and has not been tested across real accounts.

## Backfill queue

Off by default. With `backfill_enabled = true` the module creates a second queue, `backfill_queue_url`, for `floe backfill` (see the root README), together with its consumer, so a backfill cannot be sent to a queue that nobody reads. An idle event source mapping makes about 380 empty SQS receives per hour (about $0.11 per month at list price), so turn it off when you are done: **only when the queue is empty**, because that deletes the queue and any notification in it (a re-run of `floe backfill` sends them again). It feeds the same Lambda with its own event source mapping capped at 2 Lambdas, so a backfill cannot take all the writers from live ingestion. It shares the DLQ. Redrive is the same as for the ingest queue.

## Reconcile (daily, `reconcile_enabled`, on by default)

EventBridge Scheduler invokes the ingest Lambda once a day. It lists the delivery-date folders of the last `reconcile_lookback_days` (2) and today, looks each object up in the ledger, and sends the ones without an entry to the ingest queue. It also starts moving the messages of the DLQ back to the ingest queue. See the root README for what it counts and skips.

| Variable | Default | |
|---|---|---|
| `reconcile_enabled` | `true` | `false` removes the schedule, its role and the extra permissions. Failed files are not tried again. |
| `reconcile_schedule` | `cron(0 5 * * ? *)` | UTC. |
| `reconcile_lookback_days` | `2` | Keep it at least as long as the time between two runs. |

- **Permissions it adds to the Lambda:** `s3:ListBucket` on the source bucket for `source_prefix`, `dynamodb:BatchGetItem` on the ledger, `sqs:SendMessage` to the ingest queue, and what SQS asks for to move messages out of the DLQ (`sqs:StartMessageMoveTask`, `ReceiveMessage`, `DeleteMessage`, `GetQueueAttributes`). The scheduler role can only invoke this Lambda.
- **First run on an existing bucket:** objects of the last two days from before the install have no ledger entry, so they are ingested.
- **Failures:** a listing, retry, ledger or queue error, or a window too large for the Lambda timeout, fails the invocation. Lambda retries it twice. `aws_cloudwatch_metric_alarm.lambda_errors` (`<prefix>ingest-errors`) fires on any failed invocation of the function and uses `alarm_sns_topic_arn`. For a window that is too large, raise `lambda_timeout_s` (at most 900; the check needs more than 30) or lower `reconcile_lookback_days`.
- **Upgrade from 0.1.0, or a lost ledger:** the window's objects have no entry, so they are all sent. The Lambda looks for them in the table first, by file name and then by the source key of the rows, so they are recorded and not ingested again.
- Run it now: `aws scheduler get-schedule --name floe-reconcile --query Target.Input --output text > req.json`, then `aws lambda invoke --function-name floe-ingest --cli-binary-format raw-in-base64-out --payload file://req.json out.json`.

## Cost options

| Variable | Default | Turn it on |
|---|---|---|
| `batch_window_s` | `30` | Raise it, up to `300`, if events can arrive up to 5 minutes later. Fewer commits when more than one object arrives in the window. The queue's visibility timeout follows it. |
| `merge_objects_below_kb` | `0` (off) | With many small objects per batch (several accounts and regions, a backfill): the ones up to this size share one Parquet file per event day. `512` is a reasonable start. It saves nothing with one object per batch. Measured in AWS. See "Configure it to pay less" in the root README. |
| `backfill_enabled` | `false` | While you run `floe backfill`. |
| `custom_metrics_enabled` | `false` | To chart or alarm on floe's counters. CloudWatch charges $0.30 per metric per month after the first 10 in the account, and floe emits at least 7 (one per metric name and reason, with reconcile on). Off, the same values are in the log group as JSON lines, for example `{"BatchCommitMs":42.0,"reason":"batch"}`, and Logs Insights can query them. |
| `full_duplicate_check` | `false` | While objects that are already in the table may come back without a ledger entry: redriving or backfilling objects that floe 0.1.0 ingested, or after the ledger table was lost or recreated. Without it those objects are ingested twice. It reads every manifest of the table on each commit, and looks for the source keys in the data files of those days, so turn it off afterwards. |

## Alarms

All of them use metrics that AWS publishes by itself (not `custom_metrics_enabled`) and notify `alarm_sns_topic_arn` when they start and when they end. Leave it null and they only change state. The list is in the root README, "When something fails".

- `no-logs` looks at the last 24 hours and starts with messages in at most 2 of them. In 199 hours of a real account, every hour had at least 5. The daily check sends the files that were not notified all at once, so without notifications there is one hour with messages, and the alarm starts. Turn it off (`no_logs_alarm_enabled = false`) if days without logs are normal in your source.
- The maintenance alarms look at the workgroup `<prefix>maintenance-jobs`, where only the scheduled statements run. Use `<prefix>maintenance` for your own queries.
- The alarms of the daily jobs stay on for 26 hours after a failure, until the next run had its chance.

### Failed files

`aws_cloudwatch_metric_alarm.dlq_not_empty` fires when the DLQ holds one or more messages. Each one is an S3 object that failed five receives, and the Lambda's log says why.

Every day the reconcile run moves them back to the ingest queue, 10 per second, and they get five more receives. The ones that fail return to the DLQ, with 14 new days there. So there is nothing to do by hand after you fix the cause, and a file waits for as long as you need. The DLQ is empty during the retry, so the alarm looks back for longer than a retry takes (5 receives × the visibility timeout + 30 minutes: 3 h 15 min with the defaults). That is also how long it takes to end after the last file is in.

A file that can never be ingested, for example a corrupt one, keeps the alarm on. To give up on it, delete its message from the DLQ.

## Redrive now

To not wait for the daily run:

```bash
DLQ_ARN=$(aws sqs get-queue-attributes --queue-url "$(terraform output -raw dlq_url)" --attribute-names QueueArn --query Attributes.QueueArn --output text)
INGEST_ARN=$(aws sqs get-queue-attributes --queue-url "$(terraform output -raw queue_url)" --attribute-names QueueArn --query Attributes.QueueArn --output text)
aws sqs start-message-move-task --source-arn "$DLQ_ARN" --destination-arn "$INGEST_ARN"
aws sqs list-message-move-tasks --source-arn "$DLQ_ARN"   # check status
```

Redriven objects go through the same ledger, so objects already committed are skipped as duplicates.

**Overwrite then redrive: fixed, and re-run in AWS on 2026-12-19.** Found in the ephemeral run: the ledger key was built from the S3 sequencer, so the old message and the overwrite had different entries, and the Parquet name includes the notified ETag. Before the fix, overwriting a failed key with a valid object and then redriving the original message ingested the content twice, because the GET read the new content. Now the object GET is conditional: `If-Match` with the notified ETag (quoted, as HTTP requires; no condition when the ETag is empty). If the key was overwritten, the GET returns 412, the old message is acked as `superseded` (no data file, no commit, counted under `DuplicateObjects` with reason `superseded`), and the overwrite's own notification ingests the new content. Other GET errors still fail and are retried as before. Details in the Limits section of the root README.

Verified in the ephemeral run: an invalid `.json.gz` fails with `gzip: invalid gzip header`, lands in the DLQ after `maxReceiveCount` receives, the alarm goes to `ALARM` (datapoint `Maximum > 0`), and returns to `OK`.

## Maintenance (`maintenance_enabled`, on by default)

On by default: without it a table keeps one small file per object and one more `metadata.json` per commit, so storage and query cost keep growing. EventBridge Scheduler runs Athena statements through an Athena workgroup (engine v3, results under `athena-results/` in the warehouse bucket):

| Job | Default schedule (UTC) | Statement |
|---|---|---|
| `retention` | daily 03:00 | `ALTER TABLE floe.cloudtrail SET TBLPROPERTIES ('vacuum_max_snapshot_age_seconds'='<snapshot_retention_s>')` |
| `vacuum` | daily 03:30 | `VACUUM floe.cloudtrail` (expires snapshots older than the retention, removes orphan files) |
| `optimize` | daily 04:00 | `OPTIMIZE floe.cloudtrail REWRITE DATA USING BIN_PACK` |

Keep `snapshot_retention_s` longer than a day, the time between two retries of a failed file: a retry looks for its earlier commit in the snapshots from before each `OPTIMIZE`, and `VACUUM` deletes them after the retention.

Variables: `snapshot_retention_s` (default 432000 = 5 days), `retention_schedule`, `vacuum_schedule`, `optimize_schedule`. The scheduler role can only start queries on the maintenance workgroup and touch the table, the warehouse prefix and `athena-results/`.

Caveat: after `VACUUM` or `OPTIMIZE`, time travel to expired snapshots is gone, and a file rewritten by `OPTIMIZE` is no longer referenced by the table (see `docs/compaction.md`).

Status: applied and exercised in an ephemeral AWS run (2026-12-18, `floe-ops-` prefix, destroyed afterwards). Verified: the EventBridge Scheduler path starts Athena (`ALTER`, `VACUUM`, `OPTIMIZE`) on the workgroup; `VACUUM` expired 36 snapshots to 1 with rows unchanged; `OPTIMIZE` rewrote 36 data files into 1. Numbers and the replay findings are in [`docs/compaction.md`](../../docs/compaction.md).

## Destroy

```bash
cd deploy/terraform
eval "$(aws configure export-credentials --profile my-profile --format env)"
# The Iceberg table is created by the Lambda, not by Terraform: drop it first so the warehouse prefix is empty.
aws glue delete-table --database-name floe --name cloudtrail || true
terraform destroy
```

Buckets keep their objects unless `force_destroy` is true (default false). `destroy` fails on a non-empty bucket: empty it first or, on a throwaway stack, set `force_destroy = true` in `terraform.tfvars` and run `terraform apply` before the `destroy`. Setting it only for the `destroy` does nothing: Terraform uses the value from the last apply. An existing source bucket is never destroyed. Verify nothing is left:

```bash
aws resourcegroupstaggingapi get-resources --tag-filters Key=purpose,Values=floe --query 'ResourceTagMappingList[].ResourceARN'
```

Glue databases do not take tags: check `aws glue get-database --name floe` separately.

## Notes

- Visibility timeout is `6 × (lambda_timeout_s + batch_window_s)` (AWS guidance for SQS event sources).
- `max_concurrency` is the event source mapping `MaximumConcurrency`. AWS documents a minimum of 2 and a maximum of 1000 ([API_ScalingConfig](https://docs.aws.amazon.com/lambda/latest/api/API_ScalingConfig.html)); the variable enforces the same range.
- Snapshot expiration is not managed by Terraform: floe creates the Glue table at runtime, so a `aws_glue_catalog_table_optimizer` cannot reference it. The command is in [`docs/compaction.md`](../../docs/compaction.md).
- Lambda reads `FLOE_*` env vars that match `Config::from_env` in `crates/floe/src/lib.rs`.
- The Glue database `location_uri` must NOT end with `/`. A trailing slash makes Iceberg write the table location as `warehouse//cloudtrail`, and Athena then cannot find the metadata (found in the e2e run).
