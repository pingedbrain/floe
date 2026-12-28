# floe

Serverless ETL in Rust that turns the log files AWS already writes to S3 (CloudTrail today) into an
Apache Iceberg table you can query with Athena, DuckDB, Trino or Spark.

> **Status: pre-release (0.3.0).** 0.2.0 ran for 8 days on the real CloudTrail logs of one small AWS account:
> 104,795 events in, 104,795 rows out, none missing and none repeated
> ([details](docs/benchmark.md#eight-days-on-real-logs-1927-dec-2026)). It has not run in anyone's
> production yet. Expect breaking changes. See [Limits](#limits) for what is tested in AWS and what only
> locally.

## Why

AWS already puts CloudTrail logs in S3 as gzipped JSON. Turning them into something you can query
usually means one of these:

| Option | What you pay for | Trade-off |
|---|---|---|
| Security Lake | Per GB ingested (list price ~$0.79/GB for CloudTrail incl. OCSF normalization), plus S3/Glue/Lambda | Managed and multi-account, but expensive per GB and tied to OCSF |
| Firehose to Iceberg | Per GB ingested ($0.045 to $0.075 list price in us-east-2, first tier; Direct PUT was billed at $0.075); no 5 KB rounding for Iceberg destinations | Needs a Lambda to read S3 and feed Firehose. Measured side by side: about 24 times the cost of floe with 2.2 MB of JSON per object, about the same or slightly less with 22 KB ([benchmark](docs/benchmark.md#floe-and-firehose-on-the-same-objects-22-dec-2026)) |
| S3 Tables `PutRows` (Nov 2026) | $0.01 per GB ingested plus requests and S3 Tables storage and maintenance (us-east-2 list price); not measured here | Compacts by itself. Takes rows, not log files: something still has to read S3, parse and retry. [At-least-once](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-setting-up.html#s3-tables-putrows-considerations): a retried request can write its rows twice. By our estimate cheaper than floe with small objects, dearer with large ones |
| CloudWatch unified data management | Delivery and ingestion into CloudWatch Logs, tables in managed S3 Tables | Managed, but you buy into CloudWatch pricing and the log path |
| Matano | Open source SIEM (Rust + Lambda + Iceberg) | Full SIEM: normalization, detections, alerts. Its Iceberg commit ran on the JVM. Not maintained since January 2025 |
| **floe** | Per object and per commit, not per GB (Lambda arm64, SQS, DynamoDB, S3, Glue catalog) | Does one thing: ingest to Iceberg. You run it in your account. Many tiny objects cost more per GB |

floe is not a SIEM and does not normalize to OCSF. It is Rust from the event handler to the Iceberg
commit (no JVM), it keeps the raw CloudTrail schema with typed columns, and it leaves the cost on your
AWS bill where you can see it. [Cost](#cost) below says what that is.

Non-goals for v1: OCSF normalization, query serving, multi-cloud.

## Architecture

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

What is in the code today:

- `crates/floe-cloudtrail`: CloudTrail parsing (`parse.rs`), Arrow schema (`schema.rs`), error types.
- `crates/floe`: the Lambda, and `floe backfill` (same binary). `backfill.rs` (discover and send existing objects), `handler.rs` (SQS batch, per-record failures), `key.rs` (S3 key
  decoding; digests and Insights files are skipped by path segment, never by substring), `process.rs`
  (claim, read, write, commit, complete), `reconcile.rs` (daily check for objects never notified), `sink.rs` (Iceberg table load/create, duplicate check, `fast_append`),
  `ledger.rs` (DynamoDB claim/complete), `metrics.rs` (counters as JSON log lines, optionally EMF).
- `deploy/terraform`: the whole AWS stack (bucket, notification, queues, ledger, Glue database, Lambda, IAM).
- `bench/`: synthetic CloudTrail generator and the benchmark runner (see `docs/benchmark.md`).
- `examples/queries.sql`: Athena queries.
- [`examples/grafana`](examples/grafana/README.md): detection rules, alerts and a dashboard on top of the table.

Design decisions and their reasons are in `docs/design.md`; compaction, which Athena runs once a day, is in `docs/compaction.md`.

### Table

`cloudtrail` in the Glue database you configure. Typed columns for the fields people filter on
(`event_time`, `event_source`, `event_name`, `user_identity`, `error_code`, `read_only`, ...); request and
response payloads stay as JSON strings. Hidden partitioning `day(event_time)` for tables created by this
version. Each row also carries `_floe_source_key` (the S3 object it came from), `_floe_ingested_at`, and
`_floe_extra` with every field of the event that has no column. All the columns, and what will not change in
them, are in [`docs/table.md`](docs/table.md).

## Install without compiling

Each release from 0.2.0 on has the CLI for linux x86_64, linux arm64 and macOS arm64, the Lambda zip
(arm64) and `SHA256SUMS`. Check the checksums before you use a file:

```bash
TAG=v0.3.0   # and use the Terraform code of the same tag
gh release download "$TAG" --repo pingedbrain/floe --pattern 'floe-*x86_64-unknown-linux-gnu.tar.gz' --pattern SHA256SUMS
sha256sum --ignore-missing -c SHA256SUMS
tar -xzf "floe-$TAG-x86_64-unknown-linux-gnu.tar.gz" && ./floe --help
```

The Lambda zip (`floe-$TAG-lambda-arm64.zip`) is what Terraform's `lambda_zip_path` points at. On
macOS use `shasum -a 256 -c SHA256SUMS`.

## Quickstart (AWS, Terraform)

Requirements: Terraform >= 1.9 and AWS credentials for the target account. To build from source:
Rust 1.95, `cargo-lambda`, and `zig` on PATH (arm64 cross link).

```bash
# 1. The Lambda package (arm64, provided.al2023). Skip this if you downloaded the zip of a release
cargo lambda build --release --arm64 -p floe --output-format zip

# 2. Your settings. Terraform reads this file on every apply, so keep them all here
cd deploy/terraform
cat > terraform.tfvars <<'END'
region       = "us-east-2"
create_trail = true
# lambda_zip_path     = "/path/to/floe-<tag>-lambda-arm64.zip"   # the zip of a release
# alarm_sns_topic_arn = "arn:aws:sns:us-east-2:123456789012:my-topic"
END

# 3. Infrastructure
terraform init
terraform apply
```

- **Keep the settings in that file and not in `-var`.** An option that a later `apply` leaves out goes back
  to its default: without `create_trail = true`, Terraform plans to delete the trail. Read the plan before
  you say yes.
- **Set `alarm_sns_topic_arn` if you want to hear about failures.** Without it the alarms change state in
  CloudWatch and tell nobody.
- `create_trail` makes one trail for the management events of that region, into the bucket floe creates.
  Outside us-east-1 it does not get most IAM events: AWS records them there. **Add `trail_multi_region = true`
  for every region and the global services.** It is off by default because it can cost money: the first copy of
  the management events is free, and AWS charges $2 per 100,000 events for another one if the account already has
  a trail.
- Every variable, and how to remove it all, are in
  [`deploy/terraform/README.md`](deploy/terraform/README.md).

### Check that it works

The Lambda creates the table, empty, about a minute after the apply. The first events depend on
CloudTrail, which delivers every 5 minutes or so: in a clean install they could be queried 5 minutes after
the apply finished.

In the Athena console choose the workgroup `floe-maintenance` (output `athena_workgroup`): it already has a
place for query results. The default workgroup, `primary`, usually does not, and answers
`No output location provided`.

```sql
SELECT count(*) AS events, max(event_time) AS last_event FROM floe.cloudtrail;
```

Nothing after 15 minutes? Look at the Lambda's log, `/aws/lambda/floe-ingest`, and at the dead-letter
queue (output `dlq_url`).

### Objects that S3 never notified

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

### When something fails

Set `alarm_sns_topic_arn` and floe tells you. Each alarm says what to look at, and notifies again when it is over.

| Alarm | What happened |
|---|---|
| `floe-ingest-dlq-not-empty` | A file failed five times. floe tries it again every day, for as long as it takes, and the alarm stays on until it is in the table. |
| `floe-no-logs` | Almost no files in 24 hours: the trail was stopped, or the bucket's events do not arrive (`no_logs_alarm_enabled`). |
| `floe-ingest-stuck` | Files wait and the Lambda does not take them. |
| `floe-ingest-errors` | The Lambda crashed, or the daily check could not finish. |
| `floe-maintenance-failed-dml`, `-ddl` | `VACUUM` (dml) or `OPTIMIZE` (ddl) failed. No event is lost, but cost grows. |
| `floe-schedule-failed` | A daily job could not start. |

### Existing bucket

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
see [`deploy/terraform/README.md`](deploy/terraform/README.md).

### Backfill: objects that already exist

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
  estimate comes from one benchmark run with small synthetic objects ([`docs/benchmark.md`](docs/benchmark.md)).
  It is not exact.
- Objects in GLACIER or DEEP_ARCHIVE cannot be read. They are counted and not sent.
- Objects that floe 0.1.0 ingested are not in the ledger under their current key: set
  `full_duplicate_check = true` while you backfill over them (see [Limits](#limits)).
- If the queue accepts nothing from the first batch, the command stops and says so.
- A re-run is safe: the ledger skips objects already committed. Rejected sends are retried a few
  times; the command exits non-zero with the count of notifications not sent.
- Organization trails (`AWSLogs/<org-id>/<account>/CloudTrail/...`) and custom prefixes (`--prefix`)
  are discovered automatically.

### KMS and other accounts

- `source_kms_key_arn`: the Lambda role gets `kms:Decrypt` on that key only. A key in another account
  needs a key policy that allows the `lambda_role_arn` output to decrypt.
- Source bucket in another account: add the `source_bucket_policy_statement` output to that bucket's
  policy. The Lambda role then reads through that policy. No assume-role code. For `sns`, the topic
  policy must let your account subscribe. **Not tested across real accounts.** `eventbridge` and `s3`
  are same-account only; the module does not check this at plan time.
- Several accounts in one bucket: each account's trail writes its own `AWSLogs/<account>/` (or
  organization) folder, so one floe stack reads them all.

Query it, in the workgroup from [Check that it works](#check-that-it-works):

```sql
SELECT event_time, user_identity.arn, event_name, error_code
FROM floe.cloudtrail
WHERE event_time >= current_timestamp - interval '1' day
  AND error_code IS NOT NULL
LIMIT 100;
```

More queries (deletes, console logins without MFA, root usage, errors by service, access-denied spikes)
are in [`examples/queries.sql`](examples/queries.sql). For alerts and a dashboard, see [`examples/grafana`](examples/grafana/README.md).

## Benchmark headline

Measured on one account, us-east-2, Lambda arm64 512 MB, synthetic CloudTrail objects (about 50 KB
compressed, and a few of about 5 MB). Full method, raw numbers and the cost table are in
[`docs/benchmark.md`](docs/benchmark.md).

- **Throughput (0.2.0):** about 1,000 objects/min at 512 MB with 2 Lambdas: 1,004 and 967 in two runs of the same 5,000 objects (6,036,436 events), against 370 for the code before the performance changes on the same data and stack. 1,458/min at 1,024 MB and 1,871/min at 1,769 MB, at a higher cost per object. Before batching commits it was 5.3/min.
- **Eight days on real logs:** 2,761 files and 104,795 events from one account and region, each one in the table exactly once, checked event by event. No errors in the dead-letter queue, at most 67 MB of the function's 512 MB. A typical batch, of one or two files, took 0.6 to 0.7 s.
- **Lambda compute per object:** 0.027 to 0.029 GB-s at 512 MB, against 0.088 before. Parquet on S3: 479 MB against 846 MB for the same rows (zstd).
- **Correctness:** in every run since commits are batched, `count(*)` = `count(distinct event_id)` = the generator's total. The first 0.2.0 round: 6,100 of 6,100 objects committed exactly once, no partial objects, DLQ empty.
- **How:** one Iceberg `fast_append` per SQS batch (up to 100 objects) and at most 2 concurrent writers. The first run, one commit per object with 10 writers, lost 181 of 1,000 objects to commit conflicts. Both rounds are in `docs/benchmark.md`.

## Cost

us-east-2 list prices, 512 MB, before storage, Athena, CloudWatch Logs and free tiers. Computed by
[`bench/cost_model.py`](bench/cost_model.py), which marks each input as measured or assumed.

| Objects per day | Objects per commit | USD per million objects | USD per month, with idle polling |
|---|---|---|---|
| 288 (one account and region, one object every 5 min) | 1 | 33.7 | 0.40 |
| 2,880 | 1 | 33.7 | 3.02 |
| 28,800 | 10 | 10.0 | 8.79 |
| 288,000 | 100 | 7.8 | 67.14 |

- **Cost per GB depends mostly on the size of your objects**, because almost everything is charged per
  object or per commit. At one object per commit it is about $0.02 per raw GB with 1.4 MB of JSON per
  object, and about $0.67 with 50 KB, close to what Security Lake charges. Look at your object count.
- A new object reads no old manifest, so the duplicate check no longer grows with the number of
  earlier commits (measured at 10 to 1,000 commits, see [`docs/benchmark.md`](docs/benchmark.md)). Before, each commit read
  them all: about $15 of S3 GETs in the first month at 288 commits a day, and more every month after.
  The table metadata (`metadata.json`) still grows with the snapshots kept and is written again on each
  commit. The daily maintenance keeps it to 5 days of snapshots, and new tables write it gzip-compressed
  (about 6 times smaller, checked with Athena reads, `OPTIMIZE` and `VACUUM`).
- `custom_metrics_enabled` (off) publishes floe's counters as CloudWatch custom metrics: $0.30 per
  metric per month after the account's first 10, and floe emits at least 7. The same values are always
  in the log as JSON lines. The DLQ alarm does not need them.
- The daily check for missed objects (`reconcile_enabled`, on) adds less than $0.01 per month at 288
  objects a day and about $0.21 at 28,800 (computed, not measured).
- The 7 alarms cost $0.70 per month in total if the account already uses its 10 free ones.
- `backfill_enabled` (off) adds about $0.11 per month of idle polling beyond the SQS free tier.

### Configure it to pay less

The defaults favour fresh data and simple files. Two Terraform variables trade that for cost. What decides
is how many objects arrive together: look at `BatchObjects` in the Lambda's log.

| Variable | Default | What it does | When it pays |
|---|---|---|---|
| `batch_window_s` | `30` | How long SQS waits to fill a batch, up to `300`. Fewer commits, events up to 5 minutes later. | More than one object arrives in 5 minutes. |
| `merge_objects_below_kb` | `0` (off) | Objects up to this size in the same batch share one Parquet file per event day, instead of one each. | Many small objects per batch: several accounts and regions, or a backfill. |

Computed with [`bench/cost_model.py`](bench/cost_model.py), USD per million objects, when every object of
the batch is under the limit:

| Objects per commit | A file each | One shared file | Saved |
|---|---|---|---|
| 1 | 33.7 | 33.7 | 0% |
| 2 | 20.5 | 18.0 | 12% |
| 10 | 10.0 | 5.5 | 45% |
| 100 | 7.8 | 2.8 | 64% |

- **One account in one region:** start with `batch_window_s = 300` if 5 more minutes are fine. In one real
  account with about 320 objects a day it would mean 184 commits a day instead of 312 (computed from the
  arrival times): about $0.10 a month. Sharing files adds almost nothing there: 1.8 objects per batch.
- **An organization trail, or a large backfill:** `merge_objects_below_kb = 512` with
  `batch_window_s = 300`. Small files also compress better together: 100 generated objects of about 22 KB
  took 84 KB as one Parquet and 1,468 KB as 100 (written with pyarrow, not with floe). The daily
  `OPTIMIZE` gets there anyway, with more files to rewrite.
- floe limits what shares a file to what fits in the function's memory (about 4.7 MB of compressed objects
  with 512 MB), and starts another file after that.
- Turn it on after the new version is deployed, not in the same apply. Before going back to a version
  without this option, set it to 0 and let the queue and the DLQ empty.
- Measured in AWS (2026-12-23, two loads of 2,000 generated objects of 2 to 10 KB, about 95 per commit):
  2,000 Parquet files became 21, 49.1 MB became 6.1 MB, and Lambda compute per object went from 0.0076 to
  0.0053 GB-s. Every event once in both. Generated events repeat more than real ones, so expect less
  compression. Crashes and concurrent Lambdas are tested locally only.
  How it avoids losing or repeating events is in [`docs/design.md`](docs/design.md) §8.10.

## Development

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --features floe/test-hooks -- -D warnings
cargo test --workspace --features floe/test-hooks   # E2E tests are #[ignore]d
bench/commit_growth.sh          # requests and duration per commit as the table grows (needs docker)
scripts/e2e-local.sh            # local E2E: needs docker compose up (see crates/floe/docker-compose.yml)
```

The `test-hooks` feature enables the fault-injection points the E2E tests use (`required-features` on
those test targets). Without it they are not built, so always pass it. CI runs the commands above on
every push and pull request.

## Limits

- One file can unzip to about 117 MB of JSON with the default 512 MB of Lambda memory. A larger one fails
  alone, goes to the dead-letter queue and says so in the log. Raise `lambda_memory_mb` and floe ingests it with
  the next daily retry.
- A column that floe writes cannot be removed or renamed in the table: files fail until it is back. You can
  add columns of your own; floe leaves them NULL. See [`docs/table.md`](docs/table.md).
- Pre-release. Nothing is in production; the table format and config may still change.
- **Tested in AWS (one ephemeral run, 2026-12-19, synthetic data, destroyed afterwards):** an existing source bucket with a customer KMS key and an existing queue notification; `eventbridge` mode (notification kept), `sns` mode (with the rule change in [`deploy/terraform/README.md`](deploy/terraform/README.md)), switching back to `eventbridge`, KMS (failure without the grant, recovery by redrive), `floe backfill` (dry-run, range filter, GLACIER skip, real send, repeat run adds 0 rows), `OPTIMIZE` followed by replay, and the overwrite-then-redrive case. Numbers are in [CHANGELOG](CHANGELOG.md). **Tested locally only** (RustFS, the iceberg REST catalog, and `terraform test` with a mocked provider): the EventBridge and S3 key handling at unit level, the source modes at plan time, the ledger key, and the release workflow's YAML. Not run in AWS in 0.2.0: the `moved` block against an upgraded state, cross-account access, the `s3` source mode, the release workflow itself, and the DLQ alarm in this run.
- Ledger key upgrade: entries written by 0.1.0 use the old key (sequencer). Replaying or backfilling an object that 0.1.0 ingested adds its rows again **unless `full_duplicate_check = true`**. The same goes for a lost or recreated ledger table. By default a commit looks for its files only in commits made since the batch started, because an object without a ledger entry has no earlier attempt. The full check compares with every manifest of the table, so its cost grows with the number of commits: turn it on for the replay, then off. It also looks for the rows of each object by their source key, so it works after `OPTIMIZE` rewrote the file (tested locally). The objects that the daily reconcile sends do not need the option: they are always looked up in the whole table first. See [CHANGELOG](CHANGELOG.md).
- `event_time` and the other timestamps are Iceberg `timestamp` (microseconds, **no time zone**). Values are UTC as written by CloudTrail, but the zone is not stored in the table.
- The Terraform stack has been validated (`fmt`, `validate`) and applied only in ephemeral runs. The DLQ alarm was exercised in an earlier ephemeral run (alarm to `ALARM`, then `OK`). The redrive procedure was exercised again in the 2026-12-19 run. The ledger TTL is disabled in AWS (`describe-time-to-live`: DISABLED).
- Snapshot expiration and compaction are scheduled Athena jobs, daily and on by default (`maintenance_enabled`). Verified in ephemeral runs: `VACUUM` expired 36 snapshots to 1 and `OPTIMIZE` rewrote 36 files into 1, with rows unchanged. Tables created before 0.2.0 keep uncompressed metadata: Athena refuses to set `write.metadata.compression-codec`.
- **Duplicates after `OPTIMIZE` and ledger expiry: fixed, and re-run in AWS with 0 new rows.** Ledger entries no longer expire (the DynamoDB TTL is off), so a replay after `OPTIMIZE` finds its completed entry and adds nothing. Before the fix, in AWS: a replay of an object whose entry had expired (7-day TTL) after `OPTIMIZE` duplicated its rows (+391 rows for one object). Storage estimate, not measured: about 100k small items per year for a typical account. See [`docs/compaction.md`](docs/compaction.md).
- **Crash between commit and ledger `complete`, then `OPTIMIZE`: closed while the snapshots last.** The retry looks for its files in the current snapshot and in the snapshot from just before each `OPTIMIZE` since its first claim, so two or more `OPTIMIZE` runs no longer hide the commit (tested locally, with pyiceberg doing the rewrites). After `VACUUM` expires those snapshots (5 days by default), a retry of such an object adds its rows again: redrive the DLQ before that.
- **Overwrite then redrive duplicates: fixed, and re-run in AWS: the content is present once.** The object GET is conditional on the notified ETag (`If-Match`). If the key was overwritten after the notification, the GET returns 412 and the old message is acked as `superseded` (no data file; counted as `DuplicateObjects` with reason `superseded`). The overwrite's own notification ingests the new content. Before the fix, in AWS, the redriven old message ingested the new content a second time. See [`deploy/terraform/README.md`](deploy/terraform/README.md).
- **Reconcile, run in AWS on the long test (2026-12-20):** with the bucket notification removed for 20 minutes, 4 of 320 objects were never notified. One run found exactly those 4 in 0.2 s and queued them: 320 of 320 objects and 10,503 of 10,503 events, none repeated. A second run sent nothing. Not run in AWS: a source bucket in another account.
- The benchmark is one account, one region, one run per configuration.

## License

Apache-2.0. See [LICENSE](LICENSE). Contribution terms: [CONTRIBUTING.md](CONTRIBUTING.md).
