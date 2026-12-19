# floe

Serverless ETL in Rust that turns the log files AWS already writes to S3 (CloudTrail today) into an
Apache Iceberg table you can query with Athena, DuckDB, Trino or Spark.

> **Status: pre-release (0.2.0, not yet released).** The 0.1.0 MVP ran end to end in an ephemeral AWS
> sandbox account (numbers in [`docs/benchmark.md`](docs/benchmark.md)). 0.2.0 adds EventBridge and
> existing-bucket sources, `floe backfill`, KMS and release binaries; most of it is tested locally only.
> No production data yet. Expect breaking changes. See [Limits](#limits).

## Why

AWS already puts CloudTrail logs in S3 as gzipped JSON. Turning them into something you can query
usually means one of these:

| Option | What you pay for | Trade-off |
|---|---|---|
| Security Lake | Per GB ingested (list price ~$0.79/GB for CloudTrail incl. OCSF normalization), plus S3/Glue/Lambda | Managed and multi-account, but expensive per GB and tied to OCSF |
| Firehose to Iceberg | Per GB ingested ($0.045 to $0.075 list price in us-east-2, first tier); no 5 KB rounding for Iceberg destinations | Needs a Lambda to read S3 and feed Firehose |
| CloudWatch unified data management | Delivery and ingestion into CloudWatch Logs, tables in managed S3 Tables | Managed, but you buy into CloudWatch pricing and the log path |
| Matano | Open source SIEM (Rust + Lambda + Iceberg) | Full SIEM: normalization, detections, alerts. Its Iceberg commit ran on the JVM. Not maintained since January 2025 |
| **floe** | Compute and requests only (Lambda arm64, SQS, DynamoDB, S3, Glue catalog) | Does one thing: ingest to Iceberg. You run it in your account |

floe is not a SIEM and does not normalize to OCSF. It is Rust from the event handler to the Iceberg
commit (no JVM), it keeps the raw CloudTrail schema with typed columns, and it leaves the cost on your
AWS bill where you can see it. The benchmark below measures what that costs.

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
  (claim, read, write, commit, complete), `sink.rs` (Iceberg table load/create, `fast_append`),
  `ledger.rs` (DynamoDB claim/complete), `metrics.rs` (skip and duplicate counters as EMF lines).
- `deploy/terraform`: the whole AWS stack (bucket, notification, queues, ledger, Glue database, Lambda, IAM).
- `bench/`: synthetic CloudTrail generator and the benchmark runner (see `docs/benchmark.md`).
- `examples/queries.sql`: Athena queries.

Design decisions and their reasons are in `docs/design.md`; compaction (not implemented) is in `docs/compaction.md`.

### Table

`cloudtrail` in the Glue database you configure. Typed columns for the fields people filter on
(`event_time`, `event_source`, `event_name`, `user_identity`, `error_code`, `read_only`, ...); request and
response payloads stay as JSON strings. Hidden partitioning `day(event_time)` for tables created by this
version. Each row also carries `_floe_source_key` (the S3 object it came from) and `_floe_ingested_at`.

## Install without compiling

Each release (tag `v*`) has the CLI for linux x86_64, linux arm64 and macOS arm64, the Lambda zip
(arm64) and `SHA256SUMS`. Check the checksums before you use a file:

```bash
TAG=v0.2.0   # a published release
gh release download "$TAG" --repo pingedbrain/floe --pattern 'floe-*x86_64-unknown-linux-gnu.tar.gz' --pattern SHA256SUMS
sha256sum --ignore-missing -c SHA256SUMS
tar -xzf "floe-$TAG-x86_64-unknown-linux-gnu.tar.gz" && ./floe --help
```

The Lambda zip (`floe-$TAG-lambda-arm64.zip`) is what Terraform's `lambda_zip_path` points at. On
macOS use `shasum -a 256 -c SHA256SUMS`.

## Quickstart (AWS, Terraform)

Requirements: Terraform >= 1.9 and AWS credentials for the target account. To build from source
instead: Rust 1.95, `cargo-lambda`, and `zig` on PATH (arm64 cross link).

```bash
# 1. Lambda bootstrap (arm64, provided.al2023), from the release or built locally
cargo lambda build --release --arm64 -p floe --output-format zip

# 2. Infrastructure: floe creates the logs bucket, no CloudTrail trail by default
cd deploy/terraform
terraform init
terraform apply -var create_trail=true
```

`create_trail=true` makes one single-region trail for management events into the bucket floe
created. Full variable list and the destroy procedure are in
[`deploy/terraform/README.md`](deploy/terraform/README.md). Buckets keep their objects unless
`force_destroy` is true (default false), so empty them or pass `-var force_destroy=true` on a
throwaway stack. Drop the Iceberg table first or its files stay in the warehouse prefix (the Lambda
creates it, not Terraform).

### Existing bucket

If CloudTrail already writes to a bucket you own, point floe at it. floe then never creates, changes
or destroys that bucket. Pick how its object events reach the queue:

```bash
# sns: the bucket's notifications already go to a topic; the queue subscribes (raw delivery)
terraform apply -var source_bucket=my-logs -var source_events=sns \
  -var source_sns_topic_arn=arn:aws:sns:us-east-2:123456789012:my-topic

# eventbridge: an EventBridge rule on the bucket. Enable EventBridge on the bucket first, keeping its
# other notifications (see deploy/terraform/README.md for the put-bucket-notification-configuration steps)
terraform apply -var source_bucket=my-logs -var source_events=eventbridge

# s3: floe OWNS the bucket's notifications. This REPLACES every notification on my-logs.
terraform apply -var source_bucket=my-logs -var source_events=s3
```

A bucket that is not floe's needs an explicit `source_events`. Only `s3` touches its notifications.
Keys with `+` or `%` work in all three modes. `source_prefix` (default `AWSLogs/`) scopes the
notification filter and the IAM read policy.

### Backfill: objects that already exist

`floe backfill` sends one synthetic S3 notification per existing CloudTrail object to the backfill
queue (`backfill_queue_url`). The same Lambda ingests them, with a concurrency cap of 2.

```bash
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

Query it:

```sql
SELECT event_time, user_identity.arn, event_name, error_code
FROM floe.cloudtrail
WHERE event_time >= current_timestamp - interval '1' day
  AND error_code IS NOT NULL
LIMIT 100;
```

More queries (deletes, console logins without MFA, root usage, errors by service, access-denied spikes)
are in [`examples/queries.sql`](examples/queries.sql).

## Benchmark headline

Measured on one account, us-east-2, Lambda arm64 512 MB, synthetic CloudTrail objects (about 50 KB
compressed, and a few of about 5 MB). Full method, raw numbers and the cost table are in
[`docs/benchmark.md`](docs/benchmark.md).

- **Throughput:** 97 objects/min (100-object burst), 253/min (1,000), 323/min (5,000), at 512 MB with 2 Lambdas. Before batching commits it was 5.3/min.
- **Correctness:** 6,100 of 6,100 objects committed exactly once (4,546,351 rows, no duplicates, no partial objects). DLQ empty, no Lambda errors or throttles. 3 commit conflicts in total, all retried by iceberg-rust.
- **Cost:** about $0.022 per GB of raw CloudTrail, about $0.26 per month for a typical account (288 objects/day), before storage.
- **How:** one Iceberg `fast_append` per SQS batch (up to 100 objects) and at most 2 concurrent writers. The first run, one commit per object with 10 writers, lost 181 of 1,000 objects to commit conflicts. Both rounds are in `docs/benchmark.md`.

## Development

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --features floe/test-hooks -- -D warnings
cargo test --workspace --features floe/test-hooks   # E2E tests are #[ignore]d
scripts/e2e-local.sh            # local E2E: needs docker compose up (see crates/floe/docker-compose.yml)
```

The `test-hooks` feature enables the fault-injection points the E2E tests use (`required-features` on
those test targets). Without it they are not built, so always pass it. CI runs the commands above on
every push and pull request.

## Limits

- Pre-release. Nothing is in production; the table format and config may still change.
- **Tested in AWS (one ephemeral run, 2026-12-19, synthetic data, destroyed afterwards):** an existing source bucket with a customer KMS key and an existing queue notification; `eventbridge` mode (notification kept), `sns` mode (with the rule change in [`deploy/terraform/README.md`](deploy/terraform/README.md)), switching back to `eventbridge`, KMS (failure without the grant, recovery by redrive), `floe backfill` (dry-run, range filter, GLACIER skip, real send, repeat run adds 0 rows), `OPTIMIZE` followed by replay, and the overwrite-then-redrive case. Numbers are in [CHANGELOG](CHANGELOG.md). **Tested locally only** (RustFS, the iceberg REST catalog, and `terraform test` with a mocked provider): the EventBridge and S3 key handling at unit level, the source modes at plan time, the ledger key, and the release workflow's YAML. Not run in AWS in 0.2.0: the `moved` block against an upgraded state, cross-account access, the `s3` source mode, the release workflow itself, and the DLQ alarm in this run.
- Ledger key upgrade: entries written by 0.1.0 use the old key (sequencer). Replaying or backfilling an object that 0.1.0 ingested is protected only by the deterministic Parquet path (the commit sees the file is already in the table). After `OPTIMIZE` rewrote that file, a replay adds its rows again. See [CHANGELOG](CHANGELOG.md).
- `event_time` and the other timestamps are Iceberg `timestamp` (microseconds, **no time zone**). Values are UTC as written by CloudTrail, but the zone is not stored in the table.
- The Terraform stack has been validated (`fmt`, `validate`) and applied only in ephemeral runs. The DLQ alarm was exercised in an earlier ephemeral run (alarm to `ALARM`, then `OK`). The redrive procedure was exercised again in the 2026-12-19 run. The ledger TTL is disabled in AWS (`describe-time-to-live`: DISABLED).
- Snapshot expiration and compaction are optional scheduled Athena jobs (`maintenance_enabled`, off by default). Verified in one ephemeral run: `VACUUM` expired 36 snapshots to 1 and `OPTIMIZE` rewrote 36 files into 1, with rows unchanged.
- **Duplicates after `OPTIMIZE` and ledger expiry: fixed, and re-run in AWS with 0 new rows.** Ledger entries no longer expire (the DynamoDB TTL is off), so a replay after `OPTIMIZE` finds its completed entry and adds nothing. Before the fix, in AWS: a replay of an object whose entry had expired (7-day TTL) after `OPTIMIZE` duplicated its rows (+391 rows for one object). Storage estimate, not measured: about 100k small items per year for a typical account. See [`docs/compaction.md`](docs/compaction.md).
- **Residual case, not fixed.** An object whose commit succeeded but whose ledger entry was never marked completed (a crash between commit and complete) stays pending. If `OPTIMIZE` rewrites its file before the retry, the retry commits the object again.
- **Overwrite then redrive duplicates: fixed, and re-run in AWS: the content is present once.** The object GET is conditional on the notified ETag (`If-Match`). If the key was overwritten after the notification, the GET returns 412 and the old message is acked as `superseded` (no data file; counted as `DuplicateObjects` with reason `superseded`). The overwrite's own notification ingests the new content. Before the fix, in AWS, the redriven old message ingested the new content a second time. See [`deploy/terraform/README.md`](deploy/terraform/README.md).
- The benchmark is one account, one region, one run per configuration.

## License

Apache-2.0. See [LICENSE](LICENSE). Contribution terms: [CONTRIBUTING.md](CONTRIBUTING.md).
