# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- Terraform: optional scheduled Athena maintenance (`maintenance_enabled`, off by default): retention property, daily `VACUUM`, weekly `OPTIMIZE ... REWRITE DATA USING BIN_PACK`. Exercised in one ephemeral AWS run.

### Known limits (new)

- Replay after `OPTIMIZE` with an expired ledger entry duplicates rows. See the README Limits.
- Overwriting a failed object and then redriving its message ingests it twice. See `deploy/terraform/README.md`.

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
