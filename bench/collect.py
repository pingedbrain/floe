#!/usr/bin/env python3
"""Collect Lambda, SQS and log stats for a burst window (read-only AWS calls).

usage: collect.py --start EPOCH --end EPOCH --out result.json [--prefix floe-bench-]
Reports: REPORT stats (invocations, duration p50/p95/max, max memory used), peak
ConcurrentExecutions, Errors, failed-record log lines, EMF skip/duplicate counters, DLQ depth.
EMF batch commit metrics: commits, objects, CommitConflicts, CommitRetries, CommitFailures,
BatchCommitMs p50/max.
"""
import argparse, json, time
from datetime import datetime, timezone

import boto3

REGION = "us-east-2"


def insights(logs, group, start, end, query):
    q = logs.start_query(logGroupName=group, startTime=int(start), endTime=int(end),
                         queryString=query, limit=10000)
    while True:
        r = logs.get_query_results(queryId=q["queryId"])
        if r["status"] in ("Complete", "Failed", "Cancelled", "Timeout"):
            break
        time.sleep(1)
    return [{f["field"]: f["value"] for f in row} for row in r["results"]]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", type=float, required=True)
    ap.add_argument("--end", type=float, required=True)
    ap.add_argument("--prefix", default="floe-bench-")
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    start, end = int(a.start) - 60, int(a.end) + 120
    fn = f"{a.prefix}ingest"
    group = f"/aws/lambda/{fn}"
    logs = boto3.client("logs", region_name=REGION)
    cw = boto3.client("cloudwatch", region_name=REGION)
    sqs = boto3.client("sqs", region_name=REGION)
    sts = boto3.client("sts", region_name=REGION)
    acct = sts.get_caller_identity()["Account"]

    report = insights(logs, group, start, end,
        'filter @type = "REPORT" | stats count(*) as invocations, '
        'pct(@duration, 50) as p50_ms, pct(@duration, 95) as p95_ms, max(@duration) as max_ms, '
        'max(@maxMemoryUsed) / 1000000 as max_mem_mb, avg(@maxMemoryUsed) / 1000000 as avg_mem_mb, '
        'max(@memorySize) / 1000000 as memory_size_mb, sum(@billedDuration) as billed_ms_total')
    failed = insights(logs, group, start, end,
        'filter @message like /failed |invalid message/ | stats count(*) as n')
    emf = insights(logs, group, start, end,
        'filter ispresent(SkippedObjects) or ispresent(DuplicateObjects) '
        '| stats count(*) as n')

    commits = insights(logs, group, start, end,
        'filter ispresent(BatchObjects) or ispresent(CommitConflicts) or ispresent(CommitRetries) '
        'or ispresent(BatchCommitMs) '
        '| stats count(BatchObjects) as commits, sum(BatchObjects) as objects, '
        'sum(CommitConflicts) as conflicts, sum(CommitRetries) as retries, '
        'pct(BatchCommitMs, 50) as commit_p50_ms, max(BatchCommitMs) as commit_max_ms')
    commit_failures = insights(logs, group, start, end,
        'filter ispresent(CommitFailures) | stats count(*) as n')

    def metric(name, stat):
        pts = cw.get_metric_statistics(Namespace="AWS/Lambda", MetricName=name,
            Dimensions=[{"Name": "FunctionName", "Value": fn}],
            StartTime=datetime.fromtimestamp(start, timezone.utc),
            EndTime=datetime.fromtimestamp(end, timezone.utc), Period=60, Statistics=[stat])["Datapoints"]
        return max((p[stat] for p in pts), default=0)

    dlq = sqs.get_queue_attributes(QueueUrl=sqs.get_queue_url(QueueName=f"{a.prefix}ingest-dlq")["QueueUrl"],
        AttributeNames=["ApproximateNumberOfMessages"])["Attributes"]["ApproximateNumberOfMessages"]
    res = {
        "lambda_report": report[0] if report else {},
        "peak_concurrent_executions": metric("ConcurrentExecutions", "Maximum"),
        "invocations_cw": metric("Invocations", "Sum"),
        "errors": metric("Errors", "Sum"),
        "throttles": metric("Throttles", "Sum"),
        "failed_log_lines": int(failed[0]["n"]) if failed else 0,
        "emf_skip_or_duplicate_lines": int(emf[0]["n"]) if emf else 0,
        "dlq_messages": int(dlq),
        "batch_commits": commits[0] if commits else {},
        "commit_failures": int(commit_failures[0]["n"]) if commit_failures else 0,
        "account": acct,
    }
    open(a.out, "w").write(json.dumps(res, indent=1))
    print(json.dumps(res, indent=1))


if __name__ == "__main__":
    main()
