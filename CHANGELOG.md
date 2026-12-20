# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [0.2.0] - unreleased

### Added

- `floe backfill`: sends one synthetic S3 notification per existing CloudTrail object to the backfill queue. Organization and custom-prefix layouts, a UTC delivery-date range (`--from`/`--to`), a count and estimate before sending (`--dry-run`, `--yes`), GLACIER and DEEP_ARCHIVE objects counted but not sent, bounded retries. Tested against RustFS with a capturing queue; not run against real SQS or S3.
- Ingest from an EventBridge "Object Created" event as well as from S3 notifications (SQS, or SNS with raw delivery). S3 keys are URL-decoded, EventBridge keys are not.
- Terraform: existing source bucket (`source_bucket`) with `source_events` = `sns`, `eventbridge` or `s3`, `source_sns_topic_arn`, `source_prefix` and `source_kms_key_arn`. The module never changes an existing bucket unless `source_events` is `s3`. Mode combinations are checked at plan time (`terraform test`, mocked provider).
- Terraform: backfill queue (`backfill_queue_url`) with its own event source mapping capped at 2 Lambdas, sharing the DLQ. Outputs `lambda_role_arn` and `source_bucket_policy_statement` for cross-account reads.
- Release workflow on `v*` tags: Lambda arm64 zip and the CLI for linux x86_64, linux arm64 and macOS arm64, with `SHA256SUMS`, attached to a draft prerelease.
- Terraform: optional scheduled Athena maintenance (`maintenance_enabled`, off by default): retention property, daily `VACUUM`, weekly `OPTIMIZE ... REWRITE DATA USING BIN_PACK`. Exercised in one ephemeral AWS run.

- Daily reconcile (`reconcile_enabled`, default true; `reconcile_schedule`, `reconcile_lookback_days`): the Lambda lists the last two delivery days and today, and queues the objects that have no ledger entry, because S3 can miss a notification and never resends it (found in a live AWS test). Objects it sends are looked up in the whole table before they are ingested, so a lost ledger or an upgrade from 0.1.0 adds no duplicate. Adds `s3:ListBucket` on the source prefix, `dynamodb:BatchGetItem` and `sqs:SendMessage` to the Lambda role, an alarm on Lambda errors, and the output `source_bucket_list_policy_statement`: **a source bucket in another account must allow the listing, or every run fails.** On an existing bucket the first run also ingests the last two days from before the install. Tested locally, not run in AWS.
- Terraform `full_duplicate_check` (`FLOE_FULL_DUPLICATE_CHECK`, default false): compares new files with every manifest of the table on each commit. Needed while objects that are in the table but not in the ledger may come back (see Changed).
- `bench/commit_growth.sh`: counts the S3 and catalog requests of a commit, and times it, after 10 to 1,000 commits, for this tree or another revision.

### Changed

- **The duplicate check no longer reads the whole table.** A commit used to read every manifest of the table, so its cost and duration grew with each commit. Now a batch looks for its files only in commits made since it started, and reads every manifest only when one of its objects is a retry. floe checks and commits against the same table version, and does its own commit retries with the same `commit.retry.*` properties. Design and race analysis in `docs/design.md` §8.8, numbers in `docs/benchmark.md`. Run in AWS on a live test for about an hour, without concurrent writers. **Upgrading from 0.1.0:** set `full_duplicate_check = true` while messages or backfills may bring back objects that 0.1.0 ingested, or they are ingested twice.
- One table load per batch to write the files, instead of one per object, and one to commit.
- A table dropped and recreated during a batch fails that batch; the retry ingests into the new table. Before, the files of the old table were committed to the new one.
- CloudWatch custom metrics are opt-in: Terraform `custom_metrics_enabled` (`FLOE_CUSTOM_METRICS`, default false). The same values are always logged as JSON lines. Custom metrics cost $0.30 each per month after the first 10, and floe emits at least 7. The DLQ alarm is unchanged.
- The backfill queue and its event source mapping exist only with Terraform `backfill_enabled` (default false); the `backfill_queue_url` output is null without it. `floe backfill` refuses an empty `--queue-url`, and stops when the queue accepts nothing from the first batch.
- Cost figures are per object, per commit and per month, with their conditions, and no longer one price per GB, which depends mostly on object size. The DynamoDB price is corrected to $0.625 per million writes (was $1.25).
- `floe backfill` lists each region folder once, paginated: from `--from` (start_after) to the first key past `--to`, both ends inclusive. It replaces one LIST per day per region per account, done twice. Sending reports what the queue accepted and what was not sent, counted at send time.
- `floe backfill` with a `--prefix` that is an account folder, or that holds no CloudTrail folders, is an error that says what `--prefix` should be. It used to report nothing to send.
- Terraform: a `moved` block from `aws_s3_bucket_notification.logs` to `.source[0]`, so an upgrade does not destroy the notification it creates. Not exercised in AWS (the run created the stack fresh).
- Release workflow: the Linux CLIs are built with cargo-lambda and zig pinned to glibc 2.34 (Amazon Linux 2023 and CloudShell). Local check: highest GLIBC symbol 2.34 for x86_64 and arm64 (`objdump -T`). A plain `cargo build` on the ubuntu-24.04 runner needs glibc 2.39. The build jobs pin Rust 1.95, and the checksums job sets `GH_REPO`. The workflow itself was not run.
- Terraform defaults: `name_prefix` `floe-` (was `floe-e2e-`), `purpose_tag` `floe` (was `floe-e2e`), `glue_database` `floe` (was `floe_e2e`). Changing a default recreates the resources it names: if you rely on the old values, set them explicitly.
- Terraform `force_destroy` (default false) replaces the hardcoded `true` on the logs and warehouse buckets, so `destroy` no longer deletes a bucket's data unless you ask for it. An existing source bucket is never managed or destroyed.
- Ledger key is `sha256(bucket|key|etag)` instead of `sha256(bucket|key|sequencer)`, so a live notification and a backfill of the same object share one entry. The ETag is normalised (surrounding quotes stripped) in one place. Upgrade effect: entries written by 0.1.0 use the old key. Replaying or backfilling an object ingested by 0.1.0 is then protected only with `full_duplicate_check = true`, through the deterministic Parquet path (same bucket, key and ETag give the same file, which the commit recognises as already referenced), and not after `OPTIMIZE` has rewritten that file. Expect duplicates from such a replay without the option or after `OPTIMIZE`.
- The S3 notification no longer needs a `sequencer` field.
- Superseded messages (GET returns 412) leave their ledger entry pending and are still acked. Completing them made `A -> B -> A` drop the final `A`.
- Ledger entries no longer expire. The DynamoDB TTL is disabled (set explicitly in Terraform), the claim writes no `ttl`, and `FLOE_LEDGER_TTL_DAYS` and the Terraform `ledger_ttl_days` variable are removed. Passing `ledger_ttl_days` now warns or fails as an undeclared variable; `FLOE_LEDGER_TTL_DAYS` is ignored. Storage estimate, not measured: about 100k small items per year for a typical account.
- A notification whose object was overwritten is acked as duplicate reason `superseded` (new `DuplicateObjects` reason): the object GET is conditional on the notified ETag (`If-Match`), and no data file or commit is written. Other GET errors still fail.

### Fixed

- S3 errors of `floe backfill` say what S3 answered (`AccessDenied`, `NoSuchBucket`) and not only `service error`.
- EMF lines carry the `Timestamp` that CloudWatch requires. Without it every custom metric was dropped.
- Replay after `OPTIMIZE` with an expired ledger entry duplicated rows (found in AWS). Fixed by the ledger change above. Re-run in AWS on 2026-12-19: a replay after `OPTIMIZE` added 0 rows.
- Overwriting a failed object and then redriving its old message ingested the content twice (found in AWS). Fixed by the conditional GET above. Re-run in AWS on 2026-12-19: one `superseded` duplicate, and the new content is present once.

### Known limits (new)

- A superseded entry stays pending in the ledger, one item per overwritten version. Storage cost only.
- Backfill cannot see the archive access tiers of Intelligent-Tiering in the listing. Their GET should fail, so the message goes to the DLQ. Expected, not tested.
- Crash between commit and ledger `complete`, then `OPTIMIZE` before the retry: the retry now finds the removed file's entry and adds nothing, until a second `OPTIMIZE` drops that entry. Then the retry duplicates the object. Tested locally with pyiceberg as the rewriter, not with Athena. See the README Limits.

### Verified in AWS (2026-12-19, ephemeral stack, synthetic data, destroyed)

Existing source bucket with a customer KMS key and an existing queue notification. 300 pre-existing CloudTrail objects (2 accounts, one in the organization layout, 2 regions, 3 days, 119,408 records), 3 digest keys and 1 GLACIER object.

- `eventbridge`: EventBridge enabled with the queue rule unchanged (`QueueConfigurations` equal before and after). 6 new objects, 2,360 records ingested. The queue received the 7 uploads.
- `sns`: S3 rejected the topic rule that overlapped the queue rule (`InvalidArgument: Configuration is ambiguously defined`). After giving the queue rule a disjoint prefix, 3 new objects (1,118 records) were ingested through SNS. Switching back to `eventbridge` (A to B to A): 3 more objects, 1,163 records ingested.
- KMS: without the key grant, 3 objects failed (`s3 get: service error`) and reached the DLQ after 5 receives. With the grant, the redrive ingested them once (1,231 records).
- `floe backfill`: dry-run over 2026-12-15..17 listed 302 objects, 301 to send, 1 archived (GLACIER), 9 LIST calls. Range 2026-12-16..17 listed 202, 201 to send. The real send of 301 notifications took 13 s (CLI wall time). Row count went from 6,234 to 125,642, the expected total. A second identical run added 0 rows. An object ingested live and then backfilled added 0 rows.
- `OPTIMIZE ... REWRITE DATA USING BIN_PACK`: row count unchanged, 4 data files afterwards (the count before was not recorded). Replay of an ingested object after `OPTIMIZE`: 0 new rows.
- Overwrite then redrive: an invalid object failed and reached the DLQ. It was overwritten with 362 records, and the redrive of the old message gave one `superseded` duplicate. The content is present once.
- DLQ empty at the end. Lambda `Errors` metric 0 over 89 invocations: batch item failures are not counted as errors, so these failures show only in the logs and the DLQ. DynamoDB TTL DISABLED.
- Cost: an estimate, not billing data: well under USD 1 (KMS key-days and requests, a few hundred Lambda invocations, Athena scans of a few MB).

## [0.1.0] - 2026-12-18

First public, pre-release version. Not yet production-tested beyond the local and sandbox runs in
[docs/benchmark.md](docs/benchmark.md).

### Added

- `floe-cloudtrail`: parse gzipped CloudTrail JSON into Arrow record batches, typed columns for the
  common fields, JSON strings for payloads, and per-day splitting for `day(event_time)` partitions.
- `floe`: AWS Lambda (arm64, `provided.al2023`) that reads SQS batches of S3 notifications, writes
  Parquet, and commits one Iceberg `fast_append` per batch. Uses a DynamoDB ledger for idempotency and
  reports per-message failures (`ReportBatchItemFailures`).
- Glue and Iceberg REST catalog support; local E2E against RustFS and the REST catalog.
- Terraform (`deploy/terraform`): S3, SQS with DLQ, DynamoDB ledger, Glue database, Lambda, and a DLQ
  alarm. Not applied in AWS for this release.
- Test-only fault injection behind the `test-hooks` cargo feature.

### Known limits

- Timestamps are UTC without a time zone in the Iceberg table.
- No automatic snapshot expiration or small-file compaction; see [docs/compaction.md](docs/compaction.md).
- The DLQ alarm and the redrive procedure have not been exercised in AWS.
