# Running floe

## Install without compiling

Each release from 0.2.0 on has the CLI for linux x86_64, linux arm64 and macOS arm64, the Lambda zip
(arm64) and `SHA256SUMS`. Check the checksums before you use a file:

```bash
TAG=v0.4.0   # and use the Terraform code of the same tag
gh release download "$TAG" --repo pingedbrain/floe --pattern 'floe-*x86_64-unknown-linux-gnu.tar.gz' --pattern SHA256SUMS
sha256sum --ignore-missing -c SHA256SUMS
tar -xzf "floe-$TAG-x86_64-unknown-linux-gnu.tar.gz" && ./floe --help
```

The Lambda zip (`floe-$TAG-lambda-arm64.zip`) is what Terraform's `lambda_zip_path` points at. On
macOS use `shasum -a 256 -c SHA256SUMS`.

## Objects that S3 never notified

S3 can miss a notification and does not resend it. A new one can take about five minutes to start
working (AWS documents that for EventBridge; we also saw it with the direct queue): in a live test, an
object written three minutes after the notification was created never produced a message, and no queue
or DLQ alarm can see that.

So once a day (05:00 UTC) the same Lambda lists the last two days and today, looks every object up in
the ledger, and queues the ones that have no entry (`reconcile_enabled`, on by default). Nothing to run
by hand: an object missed today is in the table after the next run.

- Objects under an hour old wait for the next run.
- A run that cannot check the whole window fails, and the `ingest-errors` alarm fires. The counts are in
  the log: `ReconcileListed`, `ReconcileMissing`, `ReconcilePending` and others.
- It is not a backfill: anything missed before the window needs
  [`floe backfill`](#backfill-objects-that-already-exist).

## When something fails

Set `alarm_sns_topic_arn` and floe tells you. Each alarm says what to look at, and notifies again when it is over.

| Alarm | What happened |
|---|---|
| `floe-ingest-dlq-not-empty` | A file failed five times. floe tries it again every day, for as long as it takes, and the alarm stays on until it is in the table. |
| `floe-no-logs` | Almost no files in 24 hours: the trail was stopped, or the bucket's events do not arrive (`no_logs_alarm_enabled`). |
| `floe-ingest-stuck` | Files wait and the Lambda does not take them. |
| `floe-ingest-errors` | The Lambda crashed, or the daily check could not finish. |
| `floe-maintenance-failed-dml`, `-ddl` | `VACUUM` (dml) or `OPTIMIZE` (ddl) failed. No event is lost, but cost grows. |
| `floe-schedule-failed` | A daily job could not start. |

## Existing bucket

If CloudTrail already writes to a bucket you own, point floe at it. floe then never creates, changes
or destroys that bucket. In `terraform.tfvars`, without `create_trail`, pick how its object events reach the
queue:

```hcl
source_bucket = "my-logs"

# sns: the bucket's notifications already go to a topic; the queue subscribes (raw delivery)
source_events        = "sns"
source_sns_topic_arn = "arn:aws:sns:us-east-2:123456789012:my-topic"

# or eventbridge: an EventBridge rule on the bucket. Enable EventBridge on the bucket first, keeping its
# other notifications (see deploy/terraform/README.md for the put-bucket-notification-configuration steps)
# source_events = "eventbridge"

# or s3: floe OWNS the bucket's notifications. This REPLACES every notification on my-logs.
# source_events = "s3"
```

A bucket that is not floe's needs an explicit `source_events`. Only `s3` touches its notifications.
Keys with `+` or `%` work in all three modes. `source_prefix` (default `AWSLogs/`) scopes the
notification filter and the IAM read policy.

The first daily run also ingests what the bucket already has from the last two days: those objects have
no ledger entry either. If you do not want that, apply with `reconcile_enabled=false` and turn it on
three days later. A bucket in another account must allow floe to list it, or every run fails:
see [`deploy/terraform/README.md`](../deploy/terraform/README.md).

## Backfill: objects that already exist

`floe backfill` sends one synthetic S3 notification per existing CloudTrail object to the backfill
queue (`backfill_queue_url`). The same Lambda ingests them, with a concurrency cap of 2. The queue and
its consumer exist only with `backfill_enabled = true` (off by default, because an idle consumer polls
SQS all the time). Turn it off again when the queue is empty.

Add `backfill_enabled = true` to your `terraform.tfvars`, and then:

```bash
terraform -chdir=deploy/terraform apply
QUEUE=$(terraform -chdir=deploy/terraform output -raw backfill_queue_url)
floe backfill --bucket my-logs --from 2026-01-01 --to 2026-12-31 --queue-url "$QUEUE" --dry-run
floe backfill --bucket my-logs --from 2026-01-01 --to 2026-12-31 --queue-url "$QUEUE"   # asks first
```

- `--from` and `--to` are inclusive UTC days of the CloudTrail delivery folder in the key
  (`.../CloudTrail/<region>/YYYY/MM/DD/`), not the `eventTime` inside the file.
- The report gives object count, compressed size, and an estimate of duration and cost. The
  estimate comes from one benchmark run with small synthetic objects ([`docs/benchmark.md`](benchmark.md)).
  It is not exact.
- Objects in GLACIER or DEEP_ARCHIVE cannot be read. They are counted and not sent.
- Objects that floe 0.1.0 ingested are not in the ledger under their current key: set
  `full_duplicate_check = true` while you backfill over them (see [Limits](limits.md)).
- If the queue accepts nothing from the first batch, the command stops and says so.
- A re-run is safe: the ledger skips objects already committed. Rejected sends are retried a few
  times; the command exits non-zero with the count of notifications not sent.
- Organization trails (`AWSLogs/<org-id>/<account>/CloudTrail/...`) and custom prefixes (`--prefix`)
  are discovered automatically.

## GuardDuty findings

A second floe, with `log_source = "guardduty"`, turns the findings that GuardDuty exports to S3 into the table
`guardduty` ([its columns](table.md#guardduty)). It is a stack apart from the CloudTrail one, so neither can stop
the other. Use another copy of `deploy/terraform`, or another workspace, with its own state:

```hcl
log_source              = "guardduty"
create_guardduty_export = true
name_prefix             = "floe-gd-"
glue_database           = "floe_guardduty"
lambda_zip_path         = "floe-<tag>-lambda-arm64.zip"
```

- GuardDuty must be on already in that region. floe does not turn it on, because AWS charges for it.
- `create_guardduty_export` makes the bucket, the KMS key that GuardDuty asks for ($1 a month) and the export.
- **GuardDuty exports to one bucket per region.** If yours already does, leave `create_guardduty_export` out and
  point floe at that bucket and its key with `source_bucket`, `source_events` and `source_kms_key_arn`.
- A new finding arrives about 5 minutes after GuardDuty makes it. Updates to one that exists arrive every 6 hours
  unless you change that in GuardDuty. GuardDuty does not export the findings that you archive or suppress.
- To try it: `aws guardduty create-sample-findings --detector-id <id> --finding-types "CryptoCurrency:EC2/BitcoinTool.B!DNS"`.
- There is no `no-logs` alarm: a day without findings is a good day.
- `floe backfill` needs `--source guardduty`.
- **Before you destroy it:** Terraform also schedules the deletion of the key, and without the key nobody can read
  the exported files. AWS waits 30 days, and until then you can cancel it. The table does not use that key.

## VPC Flow Logs

With `log_source = "vpcflow"`, floe puts VPC Flow Logs in the table `vpcflow` ([its columns](table.md#vpc-flow-logs)):
who talked to whom in your network. Like GuardDuty, it is a stack of its own, with its own copy of
`deploy/terraform` or its own workspace:

```hcl
log_source       = "vpcflow"
flow_log_vpc_ids = ["vpc-0123456789abcdef0"]
name_prefix      = "floe-vpc-"
glue_database    = "floe_vpcflow"
lambda_zip_path  = "floe-<tag>-lambda-arm64.zip"
```

- `flow_log_vpc_ids` makes a flow log for each VPC, with every field that has a column. AWS charges for what flow
  logs deliver, by the GB, and a busy network makes a lot. Start with one VPC and look at the bill.
- **If you have flow logs in S3 already**, leave `flow_log_vpc_ids` out and use `source_bucket` and `source_events`.
  They can have any fields in any order, as long as `start` is one of them: the default format has it.
- **Plain text only**, which is what AWS writes unless you ask for something else. floe skips the files of a flow
  log in Parquet, and does not find those with Hive-compatible prefixes. A folder per hour is fine.
- The first file takes about 10 minutes.
- `floe backfill` needs `--source vpcflow`.

## Load balancer access logs

With `log_source = "alb"`, floe puts the access logs of your Application Load Balancers in the table `alb`
([its columns](table.md#load-balancers)): every request, who made it and what it got. It is a stack of its own too:

```hcl
log_source      = "alb"
name_prefix     = "floe-alb-"
glue_database   = "floe_alb"
lambda_zip_path = "floe-<tag>-lambda-arm64.zip"
```

- **Then tell each load balancer to write to the bucket**, the `logs_bucket` output:
  `aws elbv2 modify-load-balancer-attributes --load-balancer-arn <arn> --attributes Key=access_logs.s3.enabled,Value=true Key=access_logs.s3.bucket,Value=<logs_bucket>`.
  In Terraform it is the `access_logs` block of `aws_lb`. The bucket takes the load balancers of its account and region.
- **If they write to S3 already**, use `source_bucket` and `source_events`.
- **Only the access logs of Application Load Balancers.** floe skips the ones of Network and Classic Load Balancers,
  and the connection and health check logs, which are in the same folder.
- AWS writes a file per load balancer node every 5 minutes, if there were requests.
- There is no `no-logs` alarm: a load balancer that nobody calls writes nothing.
- `floe backfill` needs `--source alb`.

## AWS WAF logs

With `log_source = "waf"`, floe puts the logs of your web ACLs in the table `waf` ([its columns](table.md#aws-waf)):

```hcl
log_source      = "waf"
name_prefix     = "floe-waf-"
glue_database   = "floe_waf"
lambda_zip_path = "floe-<tag>-lambda-arm64.zip"
```

- **Then turn on logging in each web ACL**, with the bucket of the `logs_bucket` output:
  `aws wafv2 put-logging-configuration --logging-configuration ResourceArn=<web-acl-arn>,LogDestinationConfigs=arn:aws:s3:::<logs_bucket>`.
  AWS charges for the logs it delivers.
- **If they write to S3 already**, use `source_bucket` and `source_events`.
- There is no `no-logs` alarm. `floe backfill` needs `--source waf`.

## DNS query logs

With `log_source = "dns"`, floe puts the queries that your VPCs make to the Route 53 Resolver in the table `dns`
([its columns](table.md#dns-queries)):

```hcl
log_source      = "dns"
name_prefix     = "floe-dns-"
glue_database   = "floe_dns"
lambda_zip_path = "floe-<tag>-lambda-arm64.zip"
```

- **Then make a query logging configuration** (Route 53, Resolver, Query logging) with the bucket of the `logs_bucket`
  output, and associate your VPCs with it. AWS charges for the logs it delivers.
- **If they write to S3 already**, use `source_bucket` and `source_events`.
- There is no `no-logs` alarm. `floe backfill` needs `--source dns`.

## S3 access logs

With `log_source = "s3access"`, floe puts the server access logs of your buckets in the table `s3access`
([its columns](table.md#s3-access-logs)): who read what.

```hcl
log_source      = "s3access"
name_prefix     = "floe-s3-"
glue_database   = "floe_s3access"
lambda_zip_path = "floe-<tag>-lambda-arm64.zip"
```

- **Then turn on server access logging in each bucket**, with the bucket of the `logs_bucket` output, the prefix
  `AWSLogs/` and **date-based partitioning**, which is not the default:

  ```bash
  aws s3api put-bucket-logging --bucket <your-bucket> --bucket-logging-status '{"LoggingEnabled": {
    "TargetBucket": "<logs_bucket>", "TargetPrefix": "AWSLogs/",
    "TargetObjectKeyFormat": {"PartitionedPrefix": {"PartitionDateSource": "DeliveryTime"}}}}'
  ```
- **floe skips logs without a folder per day.** With `DeliveryTime` the daily check finds late files. With `EventTime` it
  misses the ones that arrive after `reconcile_lookback_days`, if S3 did not notify them.
- Do not log the requests to the bucket that receives the logs: each file would make another.
- **If they write to S3 already**, use `source_bucket`, `source_events` and `source_prefix`, which is their prefix.
- S3 takes up to a few hours to write them, for free. There is no `no-logs` alarm.
- `floe backfill` needs `--source s3access`, and `--prefix` if it is not `AWSLogs/`.

## KMS and other accounts

- `source_kms_key_arn`: the Lambda role gets `kms:Decrypt` on that key only. A key in another account
  needs a key policy that allows the `lambda_role_arn` output to decrypt.
- Source bucket in another account: add the `source_bucket_policy_statement` output to that bucket's
  policy. The Lambda role then reads through that policy. No assume-role code. For `sns`, the topic
  policy must let your account subscribe. **Not tested across real accounts.** `eventbridge` and `s3`
  are same-account only; the module does not check this at plan time.
- Several accounts in one bucket: each account's trail writes its own `AWSLogs/<account>/` (or
  organization) folder, so one floe stack reads them all.

