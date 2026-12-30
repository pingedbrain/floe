# floe

**AWS leaves your logs in thousands of files. floe makes them tables.**

CloudTrail, GuardDuty, VPC Flow Logs, load balancers, AWS WAF, DNS queries and S3 access logs.

[![Loose blocks of ice freeze into one sheet, and one block answers a query](docs/floe.gif)](https://lisandropintos.dev/floe/)

It is a small Lambda in Rust. S3 tells it about each new log file, and it writes the events to an
[Apache Iceberg](https://iceberg.apache.org/) table in your own account. You query it with Athena, DuckDB,
Trino or Spark. There are no servers and nothing to pay except AWS.

```sql
SELECT event_time, user_identity.arn, event_name
FROM   floe.cloudtrail
WHERE  event_name IN ('StopLogging', 'DeleteTrail');
```

- **Checked event by event.** 8 days of real logs: 104,795 events in, 104,795 rows out, none missing and none repeated
  ([how we checked](docs/benchmark.md#eight-days-on-real-logs-1927-dec-2026)).
- **Nothing fails in silence.** A file that fails is tried again every day, and an alarm stays on until it is in.
  Files that S3 forgot to announce are found and added. If the logs stop coming, you hear about it.
- **Cheap.** About USD 0.40 a month for one account and region, before storage, queries and CloudWatch
  ([the numbers](docs/cost.md)).
- **Every field is there.** Typed columns for what people filter on, and the rest in `_floe_extra`
  ([the table](docs/table.md)).

> **Pre-release (0.5.0).** It has not run in anyone's production yet. The [limits](docs/limits.md) say what was
> tested in AWS and what was not.

## Quickstart

You need Terraform 1.9 or later, the [GitHub CLI](https://cli.github.com) and AWS credentials.

```bash
git clone --branch v0.5.0 https://github.com/pingedbrain/floe
cd floe/deploy/terraform
gh release download v0.5.0 -R pingedbrain/floe -p '*lambda-arm64.zip'

cat > terraform.tfvars <<'END'
region          = "us-east-2"
create_trail    = true
lambda_zip_path = "floe-v0.5.0-lambda-arm64.zip"
# trail_multi_region  = true   # every region, and IAM
# alarm_sns_topic_arn = "arn:aws:sns:us-east-2:123456789012:my-topic"
END

terraform init
terraform apply
```

- **Set `alarm_sns_topic_arn` if you want to hear about failures.** Without it the alarms tell nobody.
- **Add `trail_multi_region = true` to get IAM events** if you are outside us-east-1: AWS records most of them
  there.
- **If the account already has a trail**, AWS charges $2 per 100,000 events for a second one. Use
  [the bucket you have](#existing-bucket) instead.
- **Keep the settings in that file**, not in `-var`. An option that a later `apply` leaves out goes back to its
  default: without `create_trail = true`, Terraform plans to delete the trail.

Every variable, and how to remove it all: [`deploy/terraform`](deploy/terraform/README.md).

### Check that it works

The first events take 5 to 10 minutes, because CloudTrail delivers every 5 minutes or so. In the Athena
console choose the workgroup `floe-maintenance`, which already has a place for the results:

```sql
SELECT count(*) AS events, max(event_time) AS last_event FROM floe.cloudtrail;
```

Nothing after 15 minutes? Look at the Lambda's log, `/aws/lambda/floe-ingest`, and at the dead-letter queue
(output `dlq_url`).

## Existing bucket

If CloudTrail already writes to a bucket of yours, floe reads from it and never changes or deletes it.
In `terraform.tfvars`, without `create_trail`:

```hcl
source_bucket = "my-logs"
source_events = "eventbridge"   # or "sns", or "s3"
```

Read [which one to choose](docs/guide.md#existing-bucket) first: `s3` replaces the bucket's notifications. To
load the logs you already have, use [`floe backfill`](docs/guide.md#backfill-objects-that-already-exist).

## GuardDuty findings

GuardDuty deletes its findings after 90 days. With `log_source = "guardduty"` floe keeps them in a table of
their own, next to the CloudTrail one, so you can ask what else that access key did.
[How to install it](docs/guide.md#guardduty-findings).

## VPC Flow Logs

With `log_source = "vpcflow"` floe ingests who talked to whom in your network, whatever fields your flow logs have.
[How to install it](docs/guide.md#vpc-flow-logs).

## Load balancers, AWS WAF, DNS and S3 access

Each one is a value of `log_source` and a table of its own:

- [`alb`](docs/guide.md#load-balancer-access-logs): every request to your Application Load Balancers.
- [`waf`](docs/guide.md#aws-waf-logs): every request that AWS WAF looked at, and the rule that stopped it.
- [`dns`](docs/guide.md#dns-query-logs): every name that your VPCs asked for.
- [`s3access`](docs/guide.md#s3-access-logs): who read what in your buckets.

## What to do with the table

- [`examples/grafana`](examples/grafana/README.md): eleven detection rules, alerts and a dashboard. We turned
  the logs off for real, and the alert came four and a half minutes later.
- [`examples/queries.sql`](examples/queries.sql): deletes, logins without MFA, use of root, denied access.

## Is it for you?

It is, if you want your logs in an open format in your own account and prefer a small piece to a platform.
It is not a SIEM, it does not normalize to OCSF, and it does not serve queries. With many tiny files,
other services can be cheaper: [the comparison](docs/comparison.md) with Security Lake, Firehose, S3 Tables,
CloudWatch and Matano has the numbers.

## How it works

```
 CloudTrail (trail writes .json.gz every ~5 min per account/region)
        │
        ▼
 ┌──────────────┐  ObjectCreated (prefix AWSLogs/)  ┌──────────────┐  maxReceiveCount=5   ┌────────────┐
 │  S3 logs     │──────────────────────────────────▶│ SQS ingest   │─────────────────────▶│ SQS DLQ    │
 └──────────────┘                                   └──────┬───────┘                      └────────────┘
                                                           │ batch ≤ 100, window 30 s, max 2 Lambdas
                                                           ▼
                                          ┌─────────────────────────────────────┐
                                          │ Lambda floe-ingest (Rust, arm64)    │
                                          │ 1 claim in DynamoDB ledger          │  idempotency
                                          │ 2 GET + gunzip from S3              │◀──────────────┐
                                          │ 3 parse JSON -> Arrow, write Parquet│               │
                                          │ 4 ONE fast_append per batch (Glue)  │───────────────┼──▶ Glue catalog
                                          │ 5 complete ledger entry             │               │
                                          └──────────────┬──────────────────────┘               │
                                                         ▼                                      │
                                          ┌─────────────────────────────┐                       │
                                          │ DynamoDB ledger             │                       │
                                          └─────────────────────────────┘        S3 warehouse ◀───┘
                                                                              (data/, metadata/)
 Query: Athena (Glue catalog) · DuckDB · Trino · Spark
```

A ledger in DynamoDB notes each file before floe touches it, all the files of a batch go in with one Iceberg
commit, and a retry looks at the table before it writes. Once a day Athena compacts the table, and floe
compares the bucket with its ledger.

## Documentation

| | |
|---|---|
| [Running floe](docs/guide.md) | Alarms, existing buckets, backfill, KMS, other accounts |
| [The table](docs/table.md) | Every column, and what will not change |
| [Cost and speed](docs/cost.md) | What it costs, how to pay less, how fast it is |
| [Limits](docs/limits.md) | What it cannot do, and what was tested |
| [Design](docs/design.md), [benchmark](docs/benchmark.md), [compaction](docs/compaction.md) | How and why |
| [Contributing](CONTRIBUTING.md), [security](SECURITY.md) | Build it, change it, report a problem |

## License

Apache-2.0. See [LICENSE](LICENSE). Contribution terms: [CONTRIBUTING.md](CONTRIBUTING.md).
