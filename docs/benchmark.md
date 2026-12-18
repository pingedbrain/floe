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
- **Cost after:** about **$0.022 per GB raw**, about $0.26/month for a typical account (288 objects/day). Lambda compute fell from 10.6 to about 0.1 GB-s per object; request costs (assumed, not measured) now dominate.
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
- Commit time grows with table history (2.1 s p50 by the 5,000 run, 73 snapshots in): manifests accumulate. Compaction and snapshot expiry (`docs/compaction.md`) will matter for long-lived tables.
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

## Cost

List prices, us-east-2: Lambda arm64 $0.0000133334/GB-s; SQS standard $0.40/M requests; DynamoDB on-demand $1.25/M write units; S3 Standard PUT $0.005/1000, GET $0.0004/1000; Glue Data Catalog 1M requests/month free, then (assumed) $1.00/M; S3 storage $0.023/GB-month.

Per-object request assumptions (not measured, see `bench/cost_model.py`): 1.5 SQS requests, 2.5 DynamoDB write units, 4 S3 PUT, 3 S3 GET, 4 Glue requests. Lambda GB-s is measured.

| Scenario | Lambda per object (µUSD) | Requests per object (µUSD) | USD per GB raw | USD per month, 288 obj/day |
|---|---|---|---|---|
| 512 MB, measured under conflicts | 141.4 | 28.9 | **$0.122** | **$1.47** |
| 1024 MB, measured under conflicts | 228.1 | 28.9 | $0.184 | $2.22 |
| **512 MB, one commit per batch (measured, after)** | 1.4 | 28.9 | **$0.022** | **$0.26** |

- The per-object request assumptions were written for one commit per object (4 S3 PUTs, 4 Glue requests). With one commit per batch, metadata PUTs and the commit are shared by up to 100 objects, so the request column is now an overestimate.
- A typical account (288 objects/day, 30 days): 12 GB raw and 1.24 GB gz per month. Storage adds about $0.03 per month of data, cumulative.
- Glue requests are inside the free tier for a typical account, so the table is slightly conservative.
- Not included: Athena query cost, Iceberg compaction (see `docs/compaction.md`, not implemented), CloudWatch Logs ingestion, SQS/DynamoDB free tiers, data transfer.
- Security Lake list price for comparison (`docs/design.md` §2): $0.785 per GB. The benchmark is on raw bytes, the basis Security Lake charges on.

## Problems found (before) and status

1. **Commit conflicts are not absorbed.** *Status: Fixed: one commit per batch, 2 writers.* `iceberg-rust`'s fast_append retries internally for a while, then fails with `CatalogCommitConflicts`. In B, 693 record failures were seen. Recovery is only SQS redelivery.
2. **Messages exhaust maxReceiveCount.** *Status: Not seen after (DLQ 0); a DLQ alarm and redrive are still TODO.* 266 DLQ messages in B, and 181 objects never committed. Nothing in floe reprocesses the DLQ. The TODO decision "los cubre la re-entrega de SQS" holds only while `maxReceiveCount` is not reached. The DLQ needs an alarm and a redrive procedure before anything production-like.
3. **Visibility timeout of 540 s makes each retry slow.** *Status: Now 1,980 s, but no retries happened after.* A message that fails once waits 9 minutes. That is why the 100-object burst took 19 min for a few seconds of work.
4. **Account concurrency quota is 10.** *Status: Moot with `maximum_concurrency=2`.* Lambda throttled 128 times in B. Any real throughput number depends on this quota. Raising it is a request to AWS, out of scope here.
5. **Invocations approach the 60 s timeout.** *Status: Max invocation 31 s of 300 s.* Timeouts count as errors and re-deliver the whole batch.
6. **Memory did not help.** 1024 MB was slower than 512 MB in this run, because time goes to waiting on commits, not CPU.
7. **Floe does not log retries or conflicts as metrics.** *Status: Fixed: EMF `CommitConflicts`, `CommitRetries`, `CommitFailures`, `BatchObjects`, `BatchCommitMs`.* The numbers above come from failure lines and CloudWatch, not from floe counters.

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
