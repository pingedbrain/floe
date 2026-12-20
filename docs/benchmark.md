# Benchmark: floe on AWS Lambda (17–18 Dec 2026)

Ephemeral runs in one account (us-east-2). All resources were created by `deploy/terraform` with
`name_prefix=floe-bench-`, `purpose=floe-bench`, and destroyed afterwards (see "Teardown").
Two rounds: **before** (one Iceberg commit per object, up to 10 Lambdas) and **after** (one
commit per SQS batch, 2 Lambdas, batches of up to 100; commit `302f961`, see `docs/design.md` §8.6b).

## Headline

| Burst | Before: obj/min | Before: committed / DLQ | After: obj/min | After: committed / DLQ | After: commits, conflicts |
|---|---|---|---|---|---|
| 100 objects | 5.3 | 100 / 0 | **97** | 100 / 0 | 2 commits, 0 conflicts |
| 1,000 objects | ~16 (successful only) | **819** / 266 | **253** | **1,000 / 0** | 13 commits, 1 conflict (retried by iceberg-rust) |
| 5,000 objects | not run | | **323** | **5,000 / 0** | 58 commits, 2 conflicts |

- **After:** every object of 6,100 committed exactly once. Athena `count(*)` = `count(distinct event_id)` = 4,546,351 = generator total. Per object, 6,100 of 6,100 have exactly their expected rows.
- **Cost after:** Lambda compute fell from 10.6 to about 0.1 GB-s per object; requests now dominate. See [Cost](#cost): about $8.7 per million objects in batches of 100, about $34 per million at one object per commit.
- No Lambda errors, no throttles, no failed records, DLQ empty, peak concurrency 2 (the cap).

**Why it worked:** before, each object was one compare-and-swap on the table pointer, with 10 writers racing. After, a batch of up to 100 objects is one `fast_append`, and only two writers exist. Conflicts went from 693 failed records to 3 retried-and-succeeded commits in 6,100 objects.

## After: raw numbers (one commit per batch)

Config: 512 MB, timeout 300 s, `batch_size=100`, batch window 30 s, ESM `maximum_concurrency=2`, SQS visibility 1,980 s (`6 × (300 + 30)`), table properties `commit.retry.num-retries=10`, `min-wait-ms=100`, `max-wait-ms=10000`, `total-timeout-ms=120000`.

| Run | Objects | Records | Completed | End-to-end | Objects/min | Invocations | p50 / p95 / max invocation (ms) | Commit p50 / max (ms) | Conflicts / retries | Billed s | GB-s per object | Errors / throttles / DLQ |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| burst-100 | 100 | 74,412 | 100 | 61.6 s | 97.3 | 2 | 10,538 / 10,675 / 10,675 | 387 / 496 | 0 / 0 | 21.5 | 0.108 | 0 / 0 / 0 |
| burst-1000 | 1,000 | 748,792 | 1,000 | 237 s | 252.9 | 13 | 14,312 / 31,089 / 31,089 | 779 / 1,116 | 1 / 1 | 193.8 | 0.097 | 0 / 0 / 0 |
| burst-5000 | 5,000 | 3,723,147 | 5,000 | 930 s | 322.6 | 58 | 19,326 / 25,866 / 28,583 | 2,128 / 3,568 | 2 / 2 | 1,069.4 | 0.107 | 0 / 0 / 0 |

Notes:
- Conflicts and retries come from floe's EMF counters (`CommitConflicts`, `CommitRetries`, `BatchObjects`, `BatchCommitMs`), collected by `bench/collect.py`.
- Commit time grew with table history (2.1 s p50 by the 5,000 run, 73 snapshots in). One cause, the duplicate check that read every manifest on every commit, is removed in 0.2.0 (see "Cost of a commit as the table grows"). Not re-run in AWS.
- Throughput is bounded by 2 writers × batch processing time, not by commits. Raising `max_concurrency` is the knob; it trades back some conflicts.
- `bench/verify_rows.py` had a paging bug (it dropped the first row of every result page after the first). It explains the "1 missing" object seen at first and likely the 4-row drift in the before round. Fixed.

## Before: original run (one commit per object)
### Method

1. **Dataset** (`bench/gen_cloudtrail.py`, stdlib only, fixed seed). Records are sampled from the synthetic fixtures in `crates/floe-cloudtrail/tests/fixtures/synthetic_cloudtrail_{1,2}.json`. Each record gets a fresh `eventID`, `requestID` and `eventTime` (within the object's day). Objects are gzipped and keyed `AWSLogs/<acct>/CloudTrail/us-east-2/YYYY/MM/DD/...json.gz`.
   - Small: about 50 KB compressed (about 240 records). Large: about 5 MB compressed (about 25k records).
   - Mix: 98% small, 2% large per 100 objects.
   - Measured average: 143.6 KB gz and 1,393 KB raw per object (ratio 9.7). Raw is the basis for "per GB".
2. **Upload** (`bench/upload_and_wait.py`): boto3, 32 threads, one burst at a time. The clock starts before the first upload. It polls the ledger (DynamoDB scan, count of `completed=true`, delta over a baseline) every 5–15 s until every object is complete or it times out.
3. **Lambda and SQS stats** (`bench/collect.py`): CloudWatch Logs Insights over the `REPORT` lines (duration, memory, billed ms), CloudWatch metrics (ConcurrentExecutions, Errors, Throttles), `failed` log lines, and DLQ depth.
4. **Rows** (`bench/athena_count.sh`, `bench/verify_rows.py`): `count(*)` and `count(distinct event_id)` in Athena (primary workgroup). Rows are grouped by `_floe_source_key` and compared with each object's expected record count from the generator manifest.
5. **Configuration:** Lambda arm64, `provided.al2023`, timeout 60 s, batch size 10, batch window 30 s, `ReportBatchItemFailures`, SQS visibility 540 s (`6 × (60 + 30)`), `maxReceiveCount=5`, DynamoDB on-demand ledger. Build: `cargo lambda build --release --arm64` at commit `386352d` (partition by `day(event_time)`).

### Raw numbers

| Run | Memory | Objects | Records (expected) | Completed | End-to-end | Objects/min | p50 / p95 / max invocation (ms) | Max mem used (MB) | Billed s (total) | Failed records | Throttles | Lambda errors | DLQ |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Smoke | 512 | 4 | 25,963 | 4 | 49.5 s | 4.9 | 828 / 2,942 / 2,942 | 250 | n/a | 0 | 0 | 0 | 0 |
| A (burst-100) | 512 | 100 | 72,523 | 100 | 1,127 s (18.8 min) | **5.3** | 11,329 / 31,842 / 32,317 | 277 | n/a | 37 | 0 | 0 | 0 |
| B (burst-1000) | 512 | 1,000 | 735,494 | **819** | about 50 min to last success | about 16 (successful) | **59,964** / 59,964 / 60,000 | 399 | 21,232 | 693 | 128 | 9 | **266** |
| C (burst-100) | 1024 | 100 | 75,816 | 100 | 2,223 s (37.1 min) | **2.7** | 47,238 / 60,000 / 60,000 | 347 | 1,713 | 41 | 6 | 5 | 0 (shared with B) |

Notes on the table:

- Smoke and A both wrote into day 2026-12-18 with overlapping keys (generator bug, fixed afterwards: keys now use a random suffix). Four keys hold two objects. This is why `verify_rows.py` reports 4 "partial" keys.
- Run B ended with 181 objects not completed. Its completed count is measured. The per-object completion time is not recorded (the poller was stopped once the queues drained, so a per-object timeline was not written out).
- The DLQ is shared across runs. The 266 messages all come from B; C added none.
- Lambda `p50` of about 60 s in run B means most invocations ran to the timeout region. Iceberg's internal commit retries (backoff) are spent inside the invocation. There were 9 real Lambda errors (timeouts).
- **Athena:** after all runs, 718,306–718,310 rows in the table (two reads 4 rows apart; the variation is not explained, and no commit was in flight). `count(distinct event_id)` equals `count(*)`, so there are no duplicate commits. Per object: 1,014 of 1,200 objects have exactly their expected row count, 4 are the key-collision pairs, and 182 have 0 rows. Missing objects have no partial commit.

#### Lambda compute per object (billed)

| Run | Billed seconds | GB-seconds | GB-s per object |
|---|---|---|---|
| B, 512 MB, 1000 objects (includes retries) | 21,232 | 10,616 | 10.6 |
| C, 1024 MB, 100 objects (includes retries) | 1,713 | 1,713 | 17.1 |

## Cost of a commit as the table grows (19 Dec 2026, local)

Measured with `bench/commit_growth.sh` on the local stack (RustFS in memory and the Iceberg REST
catalog). A proxy in front of both servers counts the requests. "Before" is commit `6eddf64`, which used
iceberg-rust's own duplicate check. Each cell is one floe invocation with **one object**.

| Commits in the table | S3 GETs, before | S3 GETs, after | Table loads, before / after | Duration, before | Duration, after |
|---|---|---|---|---|---|
| 10 | 13 | 2 | 4 / 2 | 100 ms | 91 to 100 ms |
| 100 | 103 | 2 | 4 / 2 | 124 ms | 84 to 92 ms |
| 500 | 503 | 2 | 4 / 2 | 200 ms | 99 ms |
| 1,000 | 1,003 | 2 | 4 / 2 | 308 ms | 116 to 174 ms |

- With **10 objects** in the batch: before, 13 table loads and one GET per manifest; after, 2 table loads and none.
- The two GETs left are the source object and the manifest list, which `fast_append` copies.
- Both: 3 S3 PUTs by floe (Parquet, manifest, manifest list). The fourth PUT, `metadata.json`, is made by
  the REST server here and by floe itself with Glue, where every table load is also a GET of `metadata.json`.
- Durations are the median of 7 invocations, without the proxy: one run before, two runs after, on a busy
  desktop, so read the trend and not the digits. The request counts were equal in both runs. Storage here answers in 1 to 2 ms; S3 takes
  longer, so only the trend carries over. What still grows is the size of the manifest list and of
  `metadata.json`. `OPTIMIZE` and snapshot expiry ([`compaction.md`](compaction.md)) are the answer to that.
- A live run in AWS showed the old behaviour from the start: billed duration went from about 750 ms to
  947 ms over the first 22 commits. After 42 invocations it was
  about 1,134 ms, with 804 ms of commit. The new code then took over the same table: about 586 ms billed and 346 ms
  of commit (medians of the last 5 warm invocations of each, 512 MB, one object per commit, 19 Dec 2026).
  It is about an hour of data, so it does not show yet how the time behaves over weeks.
- On that live table, sending every object again (53 notifications) skipped the 52 already ingested and added the one
  that S3 had never notified (see "After the first apply" in the README). Compared event by event with the
  source files: 54 objects, 3,746 events, 0 missing, 0 repeated.

## Cost

List prices, us-east-2: Lambda arm64 $0.0000133334/GB-s and $0.20/M requests; SQS standard $0.40/M requests; DynamoDB on-demand $0.625/M write units (AWS price list, 2026-12-19; earlier versions of this page used $1.25); S3 Standard PUT $5/M, GET $0.40/M; Glue Data Catalog (assumed) $1.00/M after 1M free per month.

| | What | Requests | USD per million |
|---|---|---|---|
| Per object | Ledger claim and complete | 2 write units (measured) | 1.25 |
| | Parquet file | 1 S3 PUT (measured; one per UTC day in the object) | 5.00 |
| | Source object | 1 S3 GET (measured) | 0.40 |
| | Notification | 1 SQS request (assumed) | 0.40 |
| Per commit | Manifest, manifest list, `metadata.json` | 3 S3 PUTs (measured, so N + 3 for a batch of N) | 15.00 |
| | Manifest list, `metadata.json` | 4 S3 GETs (1 measured, 3 read from the code) | 1.60 |
| | Catalog | 4 Glue requests (2 measured as table loads, 2 read from the code) | 4.00 |
| | Receive, delete, invocation | 2 SQS requests per 10 objects (assumed) and 1 Lambda request | 1.00 and up |
| Lambda time | One object alone | 750 ms billed (measured live, small table), 512 MB assumed | 5.00 |
| | Each object in a batch of 100 | 0.097 GB-s (measured above) | 1.29 |
| Idle | Event source mapping | about 380 empty receives per hour (measured) | $0.11 per month each |

`python3 -I bench/cost_model.py` adds them up:

| Objects per day | Objects per commit | USD per million objects | USD per month (30 days), with idle polling |
|---|---|---|---|
| 288 | 1 | 33.7 | 0.40 |
| 2,880 | 1 | 33.7 | 3.02 |
| 28,800 | 10 | 10.9 | 9.51 |
| 288,000 | 100 | 8.7 | 75.01 |

- **There is no single cost per GB.** Almost everything is charged per object or per commit, so it depends mostly on the size of the objects. At one object per commit: $0.67 per raw GB with 50 KB of JSON per object, $0.067 with 500 KB, $0.024 with the 1,393 KB average of this benchmark. The same arithmetic holds Lambda time constant, so it is low for large objects. Security Lake's list price is $0.785 per GB (`docs/design.md` §2): with objects under about 45 KB raw, one per commit, floe is not cheaper.
- Objects per commit assume that objects arrive evenly and the default 30 s batch window. A longer `batch_window_s` (up to 300) means fewer commits and more delay.
- What the 0.2.0 changes remove, for a new table with 288 one-object commits a day and manifests never merged: 37 million manifest GETs in the first month, **$14.93**, growing every month; $0.11 of idle polling of the backfill mapping; $1.50 of custom metrics (5 metrics at $0.30, if the account already uses its 10 free ones).
- Storage adds about $0.03 per month of data for 288 objects a day of this benchmark's average size (143.6 KB gz), cumulative.
- The daily reconcile, when nothing was missed, is computed and not measured: $0.003 per month at 288 objects a day, $0.02 at 2,880, $0.21 at 28,800 and $2.1 at 288,000 (LIST calls, half a DynamoDB read unit per object checked, Lambda time assumed). Its alarm is $0.10 per month after 10 free alarms.
- Not included: Athena, compaction, CloudWatch Logs ingestion, the DLQ alarm ($0.10 per month after 10 free alarms), free tiers, data transfer. SQS and Glue each have 1M free requests per month, which covers the idle polling and a small account's catalog calls.

## Problems found (before) and status

1. **Commit conflicts are not absorbed.** *Status: Fixed: one commit per batch, 2 writers.* `iceberg-rust`'s fast_append retries internally for a while, then fails with `CatalogCommitConflicts`. In B, 693 record failures were seen. Recovery is only SQS redelivery.
2. **Messages exhaust maxReceiveCount.** *Status: Not seen after (DLQ 0); a DLQ alarm and redrive are still TODO.* 266 DLQ messages in B, and 181 objects never committed. Nothing in floe reprocesses the DLQ. The TODO decision "los cubre la re-entrega de SQS" holds only while `maxReceiveCount` is not reached. The DLQ needs an alarm and a redrive procedure before anything production-like.
3. **Visibility timeout of 540 s makes each retry slow.** *Status: Now 1,980 s, but no retries happened after.* A message that fails once waits 9 minutes. That is why the 100-object burst took 19 min for a few seconds of work.
4. **Account concurrency quota is 10.** *Status: Moot with `maximum_concurrency=2`.* Lambda throttled 128 times in B. Any real throughput number depends on this quota. Raising it is a request to AWS, out of scope here.
5. **Invocations approach the 60 s timeout.** *Status: Max invocation 31 s of 300 s.* Timeouts count as errors and re-deliver the whole batch.
6. **Memory did not help.** 1024 MB was slower than 512 MB in this run, because time goes to waiting on commits, not CPU.
7. **Floe does not log retries or conflicts as metrics.** *Status: Fixed: log counters (EMF then, opt-in since 0.2.0) `CommitConflicts`, `CommitRetries`, `CommitFailures`, `BatchObjects`, `BatchCommitMs`.* The numbers above come from failure lines and CloudWatch, not from floe counters.

## Caveats

- One account, one region, one run per configuration. Results are a single sample, and conflict patterns vary between runs.
- Synthetic records, sampled from two synthetic fixtures. Real CloudTrail has a different event mix and size distribution.
- Object size mix: 2% large objects here. Real accounts may differ.
- Per-object completion times were not recorded. End-to-end time is the time to the last completion in each run. Run B was stopped when the queues drained, so its "end-to-end" is not a single number.
- The 1024 MB comparison is one run of 100 objects.

## Teardown

### After round
Glue table dropped, `terraform destroy` (15 resources). Verification: the tagging API returns only the event-source mapping `…:62c0c40d-…`, and `get-event-source-mapping` on it returns ResourceNotFound (stale index). No `floe-bench*` S3 buckets, Lambda functions, SQS queues, DynamoDB tables, log groups or IAM roles; Glue database `floe_bench` not found.

### Before round

Steps, in order:

1. Dropped the Glue table `floe_bench.cloudtrail`.
2. `terraform destroy` with the bench state file kept outside the repo (`-state` in the scratchpad), `name_prefix=floe-bench-`, `purpose_tag=floe-bench`, `glue_database=floe_bench`, `create_trail=false`.
3. Verification (after destroy): the tagging API returns one entry, the event-source mapping ARN `…event-source-mapping:55d53564-…`. `get-event-source-mapping` on that UUID returns ResourceNotFound, so the entry is stale index data. Listings return nothing for S3 buckets, Glue databases, Lambda functions, SQS queues, DynamoDB tables, CloudWatch log groups, or IAM roles named `floe-bench*`. The Athena `primary` workgroup is an account default and was not created here.

## Reproduce

```bash
cargo lambda build --release --arm64 -p floe --output-format zip  # needs zig on PATH
cd deploy/terraform && terraform apply -state=... -var name_prefix=floe-bench- -var purpose_tag=floe-bench \
  -var glue_database=floe_bench -var create_trail=false
python3 -I bench/gen_cloudtrail.py OUT --small 98 --large 2 --day 2026-12-18 --seed 11
uv run --no-project --with boto3 python -I bench/upload_and_wait.py OUT --bucket <logs> --table <ledger> --label run --out res.json
uv run --no-project --with boto3 python -I bench/collect.py --start <epoch> --end <epoch> --out stats.json
bench/athena_count.sh <warehouse-bucket>
```
