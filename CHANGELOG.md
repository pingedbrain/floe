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

### Changed

- Terraform defaults: `name_prefix` `floe-` (was `floe-e2e-`), `purpose_tag` `floe` (was `floe-e2e`), `glue_database` `floe` (was `floe_e2e`). Changing a default recreates the resources it names: if you rely on the old values, set them explicitly.
- Terraform `force_destroy` (default false) replaces the hardcoded `true` on the logs and warehouse buckets, so `destroy` no longer deletes a bucket's data unless you ask for it. An existing source bucket is never managed or destroyed.
- Ledger key is `sha256(bucket|key|etag)` instead of `sha256(bucket|key|sequencer)`, so a live notification and a backfill of the same object share one entry. The ETag is normalised (surrounding quotes stripped) in one place. Upgrade effect: entries written by 0.1.0 use the old key. Replaying or backfilling an object ingested by 0.1.0 is then protected only by the deterministic Parquet path (same bucket, key and ETag give the same file, which the commit recognises as already referenced), and not after `OPTIMIZE` has rewritten that file. Expect duplicates from such a replay after `OPTIMIZE`.
- The S3 notification no longer needs a `sequencer` field.
- Superseded messages (GET returns 412) leave their ledger entry pending and are still acked. Completing them made `A -> B -> A` drop the final `A`.
- Ledger entries no longer expire. The DynamoDB TTL is disabled (set explicitly in Terraform), the claim writes no `ttl`, and `FLOE_LEDGER_TTL_DAYS` and the Terraform `ledger_ttl_days` variable are removed. Passing `ledger_ttl_days` now warns or fails as an undeclared variable; `FLOE_LEDGER_TTL_DAYS` is ignored. Storage estimate, not measured: about 100k small items per year for a typical account.
- A notification whose object was overwritten is acked as duplicate reason `superseded` (new `DuplicateObjects` reason): the object GET is conditional on the notified ETag (`If-Match`), and no data file or commit is written. Other GET errors still fail.

### Fixed

- Replay after `OPTIMIZE` with an expired ledger entry duplicated rows (found in AWS). Fixed by the ledger change above. Tested locally against the docker stack, not re-run in AWS.
- Overwriting a failed object and then redriving its old message ingested the content twice (found in AWS). Fixed by the conditional GET above. Tested locally against the docker stack, not re-run in AWS.

### Known limits (new)

- A superseded entry stays pending in the ledger, one item per overwritten version. Storage cost only.
- Backfill cannot see the archive access tiers of Intelligent-Tiering in the listing. Their GET should fail, so the message goes to the DLQ. Expected, not tested.
- Crash between commit and ledger `complete`, then `OPTIMIZE` before the retry: the retry duplicates the object. Not fixed. See the README Limits.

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
