# floe

Serverless ETL in Rust that turns the log files AWS already writes to S3 (CloudTrail today) into an
Apache Iceberg table you can query with Athena, DuckDB, Trino or Spark.

> **Status: pre-release (0.1.0).** The MVP ran end to end in an ephemeral AWS sandbox account
> (resources destroyed afterwards; numbers in [`docs/benchmark.md`](docs/benchmark.md)) and has local E2E tests.
> No production data yet. Expect breaking changes. See [Limits](#limits).

## Why

AWS already puts CloudTrail logs in S3 as gzipped JSON. Turning them into something you can query
usually means one of these:

| Option | What you pay for | Trade-off |
|---|---|---|
| Security Lake | Per GB ingested (list price ~$0.79/GB for CloudTrail incl. OCSF normalization), plus S3/Glue/Lambda | Managed and multi-account, but expensive per GB and tied to OCSF |
| Firehose to Iceberg | Per GB, rounded up to 5 KB per record; small CloudTrail events cost ~3x the nominal price | Needs a Lambda to read S3 and feed Firehose |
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
- `crates/floe`: the Lambda. `handler.rs` (SQS batch, per-record failures), `key.rs` (S3 key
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

## Quickstart (AWS, Terraform)

Requirements: Rust 1.95, `cargo-lambda`, `zig` on PATH (for the arm64 cross link), Terraform >= 1.9,
AWS credentials for the target account.

```bash
# 1. Lambda bootstrap (arm64, provided.al2023)
cargo lambda build --release --arm64 -p floe --output-format zip

# 2. Infrastructure (no CloudTrail trail is created by default)
cd deploy/terraform
terraform init
terraform apply -var name_prefix=floe- -var purpose_tag=floe
```

To send CloudTrail to floe, point a trail at the logs bucket (`-var create_trail=true` creates one for
you, single region, management events). Full variable list and the destroy procedure are in
[`deploy/terraform/README.md`](deploy/terraform/README.md). Tear down with `terraform destroy`; buckets use
`force_destroy` (default false), so empty the buckets or pass `-var force_destroy=true` on a throwaway stack. Drop the Iceberg table first or its files stay in the warehouse prefix (the Lambda creates it, not Terraform).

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
- `event_time` and the other timestamps are Iceberg `timestamp` (microseconds, **no time zone**). Values are UTC as written by CloudTrail, but the zone is not stored in the table.
- The Terraform stack has been validated (`fmt`, `validate`) and applied only in ephemeral runs. The DLQ alarm and the redrive procedure were exercised in one ephemeral run (alarm to `ALARM`, then `OK`). The ledger TTL change (TTL off, `ledger_ttl_days` removed) is validated but not applied in AWS.
- Snapshot expiration and compaction are optional scheduled Athena jobs (`maintenance_enabled`, off by default). Verified in one ephemeral run: `VACUUM` expired 36 snapshots to 1 and `OPTIMIZE` rewrote 36 files into 1, with rows unchanged.
- **Duplicates after `OPTIMIZE` and ledger expiry: fixed, tested locally, not re-run in AWS.** Ledger entries no longer expire (the DynamoDB TTL is off), so a replay after `OPTIMIZE` finds its completed entry and adds nothing. Before the fix, in AWS: a replay of an object whose entry had expired (7-day TTL) after `OPTIMIZE` duplicated its rows (+391 rows for one object). Storage estimate, not measured: about 100k small items per year for a typical account. See [`docs/compaction.md`](docs/compaction.md).
- **Residual case, not fixed.** An object whose commit succeeded but whose ledger entry was never marked completed (a crash between commit and complete) stays pending. If `OPTIMIZE` rewrites its file before the retry, the retry commits the object again.
- **Overwrite then redrive duplicates: fixed, tested locally, not re-run in AWS.** The object GET is conditional on the notified ETag (`If-Match`). If the key was overwritten after the notification, the GET returns 412 and the old message is acked as `superseded` (no data file; counted as `DuplicateObjects` with reason `superseded`). The overwrite's own notification ingests the new content. Before the fix, in AWS, the redriven old message ingested the new content a second time. See [`deploy/terraform/README.md`](deploy/terraform/README.md).
- The benchmark is one account, one region, one run per configuration.

## License

Apache-2.0. See [LICENSE](LICENSE). Contribution terms: [CONTRIBUTING.md](CONTRIBUTING.md).
