# Cost and speed

## What it costs

us-east-2 list prices, 512 MB, before storage, Athena, CloudWatch Logs and free tiers. Computed by
[`bench/cost_model.py`](../bench/cost_model.py), which marks each input as measured or assumed.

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
  earlier commits (measured at 10 to 1,000 commits, see [`docs/benchmark.md`](benchmark.md)). Before, each commit read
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

Computed with [`bench/cost_model.py`](../bench/cost_model.py), USD per million objects, when every object of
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
  How it avoids losing or repeating events is in [`docs/design.md`](design.md) §8.10.

## Speed and correctness

Measured on one account, us-east-2, Lambda arm64 512 MB, synthetic CloudTrail objects (about 50 KB
compressed, and a few of about 5 MB). Full method, raw numbers and the cost table are in
[`docs/benchmark.md`](benchmark.md).

- **Throughput (0.2.0):** about 1,000 objects/min at 512 MB with 2 Lambdas: 1,004 and 967 in two runs of the same 5,000 objects (6,036,436 events), against 370 for the code before the performance changes on the same data and stack. 1,458/min at 1,024 MB and 1,871/min at 1,769 MB, at a higher cost per object. Before batching commits it was 5.3/min.
- **Eight days on real logs:** 2,761 files and 104,795 events from one account and region, each one in the table exactly once, checked event by event. No errors in the dead-letter queue, at most 67 MB of the function's 512 MB. A typical batch, of one or two files, took 0.6 to 0.7 s.
- **Lambda compute per object:** 0.027 to 0.029 GB-s at 512 MB, against 0.088 before. Parquet on S3: 479 MB against 846 MB for the same rows (zstd).
- **Correctness:** in every run since commits are batched, `count(*)` = `count(distinct event_id)` = the generator's total. The first 0.2.0 round: 6,100 of 6,100 objects committed exactly once, no partial objects, DLQ empty.
- **How:** one Iceberg `fast_append` per SQS batch (up to 100 objects) and at most 2 concurrent writers. The first run, one commit per object with 10 writers, lost 181 of 1,000 objects to commit conflicts. Both rounds are in `docs/benchmark.md`.

## VPC Flow Logs

With large files floe costs almost nothing next to what AWS charges to deliver them. Three files with 176 MB of text took
12.5 seconds of a 512 MB Lambda: about USD 0.0005 per GB of text, one run, without the requests, storage or queries. AWS
charges USD 0.25 per GB for the first 10 TB a month that a flow log delivers to S3 (list price in us-east-2, 30 Dec 2026).
A quiet network makes small files, and there the cost goes by the number of files, as above.
