#!/usr/bin/env python3
"""Cost of floe ingest per object, per commit and per month, at us-east-2 list prices (USD).

Every count says where it comes from: [m] measured, [c] read from the code, [a] assumed.
Free tiers are ignored unless stated. Run: python3 -I bench/cost_model.py
"""
from math import ceil

M = 1e6
GBS = 0.0000133334       # Lambda arm64, per GB-second
LAMBDA_REQ = 0.20 / M
SQS_REQ = 0.40 / M       # first 1M per month are free
WRU = 0.625 / M          # DynamoDB on-demand write (AWS price list, us-east-2, 2026-12-19)
RRU = 0.125 / M          # [a] DynamoDB on-demand read: a fifth of a write
S3_PUT = 5.00 / M
S3_GET = 0.40 / M
GLUE_REQ = 1.00 / M      # [a] rate; first 1M per month are free
METRIC_MONTH = 0.30      # CloudWatch custom metric, after the first 10
HOURS = 730

# Per object
OBJ_WRU = 2              # [m] claim + complete
OBJ_PUT = 1              # [m] one Parquet per UTC day in the object, usually one
OBJ_GET = 1              # [m] the source object
OBJ_SQS = 1              # [a] the notification's send, billed to the queue owner
# Per commit (one SQS batch)
COMMIT_PUT = 3           # [m] manifest, manifest list, metadata.json
COMMIT_GET = 1 + 3       # [m] manifest list, [c] metadata.json on each of 3 table loads (Glue)
COMMIT_GLUE = 3 + 1      # [m] 2 loads by floe, [c] 1 load and 1 update inside the Glue commit
# Lambda
GBS_ALONE = 0.75 * 0.5   # [m] 750 ms billed, one object per commit, small table; [a] at 512 MB
GBS_IN_100 = 0.028       # [m] per object in batches of up to 100, 512 MB: 0.0267 and 0.0289 in two
                         # runs of the same 5,000 objects (docs/benchmark.md). 0.088 before the
                         # 0.2.0 performance changes.
                         # [a] for other sizes: the first object costs GBS_ALONE, each other one this
# Idle
EMPTY_RECEIVES_H = 380   # [m] per event source mapping, per hour, all the time
# Reconcile: one run a day over 2 days back and today
RECONCILE_DAYS = 3        # [c] at most: today is partial
RECONCILE_RRU = 0.5      # [c] eventually consistent read of a small item, also when it is absent
RECONCILE_FOLDERS = 3    # [c] LISTs to find the folders with one account and region
RECONCILE_GBS = 1.0      # [a] plus 1 GB-s per 1,000 objects checked, not measured
# 0.2.0 before the incremental duplicate check, for comparison
OLD_LOADS = 2            # [m] more table loads per one-object commit (4 instead of 2)
OLD_LIST_GET = 1         # [m] the manifest list was read twice


def per_object(sharing=1):
    """`sharing`: objects per Parquet file (merge_objects_below_kb), 1 by default."""
    return OBJ_WRU * WRU + OBJ_PUT * S3_PUT / sharing + OBJ_GET * S3_GET + OBJ_SQS * SQS_REQ


def per_commit(n):
    """Requests shared by the n objects of one commit. Receives and deletes go in tens [a]."""
    sqs = 2 * ceil(n / 10) * SQS_REQ
    return COMMIT_PUT * S3_PUT + COMMIT_GET * S3_GET + COMMIT_GLUE * GLUE_REQ + sqs + LAMBDA_REQ


def total_per_object(n, merged=False):
    """[a] Lambda time does not change with `merged`."""
    return per_object(n if merged else 1) + per_commit(n) / n + (GBS_ALONE + (n - 1) * GBS_IN_100) / n * GBS


def reconcile_month(day):
    checked = day * RECONCILE_DAYS
    lists = RECONCILE_FOLDERS + ceil(checked / 1000)
    run = checked * RECONCILE_RRU * RRU + lists * S3_PUT + RECONCILE_GBS * (1 + checked / 1000) * GBS + LAMBDA_REQ
    return 30 * run


def main():
    alone, full = total_per_object(1), total_per_object(100)
    idle = EMPTY_RECEIVES_H * HOURS * SQS_REQ
    print(f"Requests per object: ${per_object() * M:.2f} per million")
    print(f"Requests per commit: ${per_commit(1) * M:.2f} per million with 1 object, ${per_commit(100) * M:.2f} with 100")
    print(f"Idle polling: ${idle:.2f} per month per event source mapping\n")

    print("| Objects per day | Objects per commit | USD per million objects | USD per month (30 days), with idle polling |")
    print("|---|---|---|---|")
    # Objects per commit: what the default 30 s batch window collects if objects arrive evenly [a].
    for day, n in [(288, 1), (2880, 1), (28800, 10), (288000, 100)]:
        cost = total_per_object(n)
        print(f"| {day:,} | {n} | {cost * M:.1f} | {day * 30 * cost + idle:.2f} |")

    print("\nmerge_objects_below_kb, when every object of the batch is below it (computed, not measured):\n")
    print("| Objects per commit | A Parquet each | One shared Parquet | Saved |")
    print("|---|---|---|---|")
    for n in (1, 2, 10, 100):
        each, shared = total_per_object(n) * M, total_per_object(n, merged=True) * M
        print(f"| {n} | {each:.1f} | {shared:.1f} | {1 - shared / each:.0%} |")

    print("\nDaily reconcile, nothing missed (computed, not measured):")
    for day in (288, 2880, 28800, 288000):
        print(f"- {day:,} objects per day: ${reconcile_month(day):.3f} per month")

    print("\nThe same cost per raw GB, only to show how much it depends on the size of the objects")
    print("(Lambda time held constant, so large objects are underestimated):\n")
    print("| Raw JSON per object | 1 object per commit | 100 objects per commit |")
    print("|---|---|---|")
    for kb in (50, 500, 1393):
        print(f"| {kb:,} KB | ${alone / (kb / M):.3f} | ${full / (kb / M):.3f} |")

    commits = 288 * 30
    scan = commits * (commits - 1) / 2 * S3_GET
    loads = commits * (OLD_LOADS * (S3_GET + GLUE_REQ) + OLD_LIST_GET * S3_GET)
    print("\nRemoved by the 0.2.0 cost changes, first month of a new table, 288 one-object commits per day,")
    print("manifests never merged:")
    print(f"- manifest reads of the duplicate check: {commits * (commits - 1) // 2:,} GETs, ${scan:.2f} (grows every month)")
    print(f"- repeated table loads: ${loads:.2f}")
    print(f"- idle polling of the backfill mapping: ${idle:.2f}")
    print(f"- 5 custom metrics: ${5 * METRIC_MONTH:.2f} (if the account already uses its 10 free ones)")


if __name__ == "__main__":
    main()
