# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

## [0.5.0] - 2026-12-30

Five more sources: VPC Flow Logs, load balancers, AWS WAF, DNS queries and S3 access logs.

Tried in AWS on 30 Dec 2026 with a new stack per source: every value in the tables was the one in the files, before and after the daily maintenance. Not tried: busy traffic, and the upgrade of a running 0.4. The [limits](docs/limits.md) have the detail.

### Added

- **VPC Flow Logs.** With `log_source = "vpcflow"` a floe stack ingests flow logs in plain text, with any fields in any order. `flow_log_vpc_ids` makes the flow logs. See [the guide](docs/guide.md#vpc-flow-logs) and [the columns](docs/table.md#vpc-flow-logs).
- **Access logs of Application Load Balancers**, with `log_source = "alb"`. See [the guide](docs/guide.md#load-balancer-access-logs) and [the columns](docs/table.md#load-balancers).
- **AWS WAF logs**, with `log_source = "waf"`. See [the guide](docs/guide.md#aws-waf-logs) and [the columns](docs/table.md#aws-waf).
- **DNS queries**: Route 53 Resolver query logs, with `log_source = "dns"`. See [the guide](docs/guide.md#dns-query-logs) and [the columns](docs/table.md#dns-queries).
- **S3 server access logs** with a folder per day, with `log_source = "s3access"`. See [the guide](docs/guide.md#s3-access-logs) and [the columns](docs/table.md#s3-access-logs).
- `floe backfill --source` takes the new sources too.

### Fixed

- A log file that is several gzip files in a row is read whole. It was an error, and AWS writes the access logs of a load balancer that way.

### Upgrade from 0.4

Change `lambda_zip_path` to the new zip and run `terraform apply`. The table, the ledger and the queues stay.

## [0.4.0] - 2026-12-28

A second source: GuardDuty findings, next to CloudTrail.

Tried in AWS on 28 Dec 2026 with two new stacks: every finding and every event was in its table once, before and after the daily maintenance, and the daily check found the one file that S3 never notified. Not tried: findings that are not samples, a bucket that GuardDuty already exports to, and the upgrade of a running 0.3.

### Added

- **GuardDuty findings.** With `log_source = "guardduty"` a floe stack ingests what GuardDuty exports to S3 into a table of its own, with the same ledger, retries, daily check and alarms. `create_guardduty_export` makes the bucket, the KMS key and the export. See [the guide](docs/guide.md#guardduty-findings) and [the columns](docs/table.md#guardduty).
- `floe backfill --source guardduty`.
- `floe-cloudtrail` (the library) has `Source`, which parses either kind of file.

### Changed

- `table_name` is null by default and means the name of the source. A CloudTrail stack keeps its table, `cloudtrail`.
- The trail that floe creates signs its files (`enable_log_file_validation`), so you can prove later that nobody changed them. CloudTrail adds one small digest file per hour and region; floe skips them.
- The Lambda's role can write only under `warehouse/`, not in the whole bucket.
- The README is short. The details moved to `docs/`: [running floe](docs/guide.md), [cost](docs/cost.md), [limits](docs/limits.md) and [the comparison](docs/comparison.md).

### Upgrade from 0.3

Change `lambda_zip_path` to the new zip and run `terraform apply`. The table, the ledger and the queues stay. The trail and the Lambda's role change in place.

## [0.3.0] - 2026-12-28

Nothing fails in silence, and nothing in an event is dropped.

Tried in AWS on 28 Dec 2026 by upgrading a running 0.2.2: a file that 0.2.2 could not read went in by itself with the first daily run, a corrupt one kept its alarm on, and the four files that S3 never notified were found. Not tried: the alarms for no logs and for a stuck queue going off (they need a day and a blocked Lambda), the alarm for failed files going back to OK, and a DLQ with thousands of files.

### Added

- **Failed files are tried again every day, until they are in the table.** The daily run moves them from the dead-letter queue back to the ingest queue. SQS used to delete them after 14 days, and the alarm went off as if they were fixed. The alarm now stays on while a file is still failing.
- Alarms for a source that stops sending logs (`no_logs_alarm_enabled`), files that wait and nobody takes, a failed `VACUUM` or `OPTIMIZE`, and a daily job that cannot start.
- `trail_multi_region` (off by default): the trail that floe creates covers every region and the global services, IAM included.
- [docs/table.md](docs/table.md): every column, how to read `_floe_extra`, and what will not change. New tables have the property `floe.schema-version`.

### Changed

- **`_floe_extra` also has the unknown fields inside `userIdentity`, `tlsDetails` and `resources`**, each one where it was in the event: the IAM Identity Center user (`onBehalfOf`), `credentialId`, `sourceIdentity`, `ARNPrefix` and whatever AWS adds. They were dropped. Rows that are already in the table do not change.
- The alarm on Lambda errors exists with `reconcile_enabled = false` too.
- The scheduled Athena statements run in their own workgroup, `floe-maintenance-jobs`. `floe-maintenance` stays for your queries.

### Fixed

- A session `creationDate` in an odd format stopped the whole file. Now its column is NULL and the text is in `_floe_extra`.

### Upgrade from 0.2

Change `lambda_zip_path` to the new zip and run `terraform apply`. The table, the ledger and the queues stay. The daily schedules are created again in a group of their own. Files that failed more than 14 days ago are not in the dead-letter queue anymore: run `floe backfill` for those days.

## [0.2.2] - 2026-12-28

### Added

- `examples/grafana`: eleven detection rules, alerts and a dashboard on top of the table. It needs no change in floe.
- `SECURITY.md`, a weekly check of the dependencies for known vulnerabilities, Terraform tests in CI, and tests before every release.

### Changed

- floe no longer compiles an old TLS stack (rustls 0.21, h2 0.3) that came with `aws-sdk-sqs`. Nothing used it, but it had 7 known vulnerabilities and security scanners report it in 0.2.1.

## [0.2.1] - 2026-12-28

### Fixed

- README: the backfill command, copied as it was, left `create_trail` out, and Terraform planned to delete the trail. Settings now go in `terraform.tfvars`.
- A retry looks at the table before it writes. It used to write its Parquet file again, also when the table already had it. With the same version the bytes are the same; after an upgrade they may not be.
- Columns go into the table by name. They went by position, so a table with its columns changed by `ALTER TABLE` could fail every file or get values in the wrong column. A column that floe writes and the table lacks is now an error that names it.
- A file that does not fit in memory fails alone, with a message, before it is unzipped. It could take the Lambda down and send the other files of its batch to the dead-letter queue. The limit is about 117 MB of JSON with 512 MB.
- A file made of several gzip files in one is an error. Only the first part was read, without a word.

## [0.2.0] - 2026-12-28

Ran for 8 days on the real CloudTrail logs of one account: 104,795 events, none missing or repeated. Details in
[docs/benchmark.md](docs/benchmark.md).

### Added

- `floe backfill`: sends one synthetic S3 notification per existing CloudTrail object to the backfill queue. Organization and custom-prefix layouts, a UTC delivery-date range (`--from`/`--to`), a count and estimate before sending (`--dry-run`, `--yes`), GLACIER and DEEP_ARCHIVE objects counted but not sent, bounded retries. Tested against RustFS with a capturing queue; not run against real SQS or S3.
- Ingest from an EventBridge "Object Created" event as well as from S3 notifications (SQS, or SNS with raw delivery). S3 keys are URL-decoded, EventBridge keys are not.
- Terraform: existing source bucket (`source_bucket`) with `source_events` = `sns`, `eventbridge` or `s3`, `source_sns_topic_arn`, `source_prefix` and `source_kms_key_arn`. The module never changes an existing bucket unless `source_events` is `s3`. Mode combinations are checked at plan time (`terraform test`, mocked provider).
- Terraform: backfill queue (`backfill_queue_url`) with its own event source mapping capped at 2 Lambdas, sharing the DLQ. Outputs `lambda_role_arn` and `source_bucket_policy_statement` for cross-account reads.
- Release workflow on `v*` tags: Lambda arm64 zip and the CLI for linux x86_64, linux arm64 and macOS arm64, with `SHA256SUMS`, attached to a draft prerelease.
- Terraform: scheduled Athena maintenance (`maintenance_enabled`, on by default): retention property, then `VACUUM` and `OPTIMIZE ... REWRITE DATA USING BIN_PACK`, all daily. Without it a table keeps one small file per object and one more `metadata.json` per commit. Exercised in ephemeral AWS runs.

- Daily reconcile (`reconcile_enabled`, default true; `reconcile_schedule`, `reconcile_lookback_days`): the Lambda lists the last two delivery days and today, and queues the objects that have no ledger entry, because S3 can miss a notification and never resends it (found in a live AWS test). Objects it sends are looked up in the whole table before they are ingested, so a lost ledger or an upgrade from 0.1.0 adds no duplicate. Adds `s3:ListBucket` on the source prefix, `dynamodb:BatchGetItem` and `sqs:SendMessage` to the Lambda role, an alarm on Lambda errors, and the output `source_bucket_list_policy_statement`: **a source bucket in another account must allow the listing, or every run fails.** On an existing bucket the first run also ingests the last two days from before the install. Run in AWS on the long test: 4 objects missed during a 20-minute notification outage were found and ingested, with no other object sent or repeated.
- Terraform `full_duplicate_check` (`FLOE_FULL_DUPLICATE_CHECK`, default false): compares new files with every manifest of the table on each commit. Needed while objects that are in the table but not in the ledger may come back (see Changed).
- Terraform `merge_objects_below_kb` (`FLOE_MERGE_BELOW_KB`, default 0 = off): objects up to that size in the same batch share one Parquet file per event day. Computed: 45% less per object with 10 objects per commit and 64% less with 100; nothing with one. No event is lost or repeated by a crash, a duplicate delivery, two Lambdas with an object in common or `OPTIMIZE` in between (tested locally with fault injection, design in `docs/design.md` §8.10). Measured in AWS with 2,000 small generated objects: 21 Parquet files instead of 2,000, and 30% less Lambda compute.
- README: how to configure floe to pay less. Terraform checks that `batch_window_s` is from 0 to 300.
- Reconcile and `full_duplicate_check` also look for an object by the source key of its rows, not only by the name of its file. They now recognise it after any number of `OPTIMIZE` runs, also when its snapshots have expired.
- Terraform output `athena_workgroup`, and a clear error when the Lambda zip is missing. README: how to check that it works.
- `bench/commit_growth.sh`: counts the S3 and catalog requests of a commit, and times it, after 10 to 1,000 commits, for this tree or another revision.

### Changed

- **Ingest is about 2.6 times faster and uses about a third of the Lambda compute per object.** Same 5,000 synthetic objects (6,036,436 events), same stack, 512 MB and 2 Lambdas: 1,004 and 967 objects/min in two runs, against 370 before; 0.027 to 0.029 GB-s per object against 0.088. Every run: `count(*)` = `count(distinct event_id)` = the generator's total. Details in `docs/benchmark.md`. What changed:
  - The CloudTrail parser reads each file once and borrows its strings from it. It used to parse every record four times. Same output, checked against the old parser on 301 real objects (7,257 rows) and 2 synthetic ones (40,178 rows), and 2.4 to 3.9 times faster on its own.
  - The objects of a batch are claimed, read, parsed and written concurrently (16 at a time), and as many unzip at once as fit in the function's memory, by the uncompressed size in the gzip trailer. The ledger is completed concurrently too. The same object twice in a batch is processed once.
  - Parquet files are zstd-compressed (level 1), with statistics per column chunk instead of per page: 43% less S3 storage on the synthetic data, 28% on a real object of median size.
  - A commit within 2 seconds of the batch's table load commits against that load, instead of loading again. If the table moved, it conflicts and retries as before.
  - Not kept: thin LTO, which was slower (892 objects/min).
- New tables write `metadata.json` gzip-compressed (`write.metadata.compression-codec`): about 6 times smaller. Checked in AWS on a table of 6 million rows: Athena reads it, and `OPTIMIZE`, `VACUUM` and floe's commits keep working. Existing tables are unchanged: Athena refuses to set this property.
- A retry after a crash between commit and ledger `complete` also looks at the snapshots from just before each `OPTIMIZE` since its first claim. Two `OPTIMIZE` runs used to hide its commit, and the retry ingested it again. So do reconcile's lookups. Both hold while `VACUUM` keeps those snapshots (5 days by default).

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

- Two Lambdas that start at the same time on a new table: one failed its start with `AlreadyExistsException` from Glue and was retried by Lambda, so nothing was lost. Now whoever loses the race finds the table and starts. Seen in 5 of 6 AWS benchmark rounds.
- S3 errors of `floe backfill` say what S3 answered (`AccessDenied`, `NoSuchBucket`) and not only `service error`.
- EMF lines carry the `Timestamp` that CloudWatch requires. Without it every custom metric was dropped.
- Replay after `OPTIMIZE` with an expired ledger entry duplicated rows (found in AWS). Fixed by the ledger change above. Re-run in AWS on 2026-12-19: a replay after `OPTIMIZE` added 0 rows.
- Overwriting a failed object and then redriving its old message ingested the content twice (found in AWS). Fixed by the conditional GET above. Re-run in AWS on 2026-12-19: one `superseded` duplicate, and the new content is present once.

### Known limits (new)

- A superseded entry stays pending in the ledger, one item per overwritten version. Storage cost only.
- Backfill cannot see the archive access tiers of Intelligent-Tiering in the listing. Their GET should fail, so the message goes to the DLQ. Expected, not tested.
- Crash between commit and ledger `complete`, then `OPTIMIZE` before the retry: the retry now finds the removed file's entry and adds nothing (see Changed for two or more `OPTIMIZE` runs). Tested locally with pyiceberg as the rewriter, not with Athena. See the README Limits.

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
