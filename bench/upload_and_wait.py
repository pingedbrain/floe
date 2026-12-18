#!/usr/bin/env python3
"""Upload a generated burst to the logs bucket and poll the ledger until every object is completed.

Prints one JSON result (also written with --out): upload time, end-to-end time (first upload
start -> last ledger completion, sampled every --poll seconds), and a completion timeline.
Completion = ledger item with completed=true; the count is taken as a delta over a baseline
read before the burst, so earlier bursts in the same table do not count.

usage: upload_and_wait.py DIR --bucket B --table T --objects-manifest DIR/manifest.json --out result.json
"""
import argparse, json, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import boto3


def completed_count(ddb, table):
    total, kwargs = 0, {"TableName": table, "Select": "COUNT",
                        "FilterExpression": "completed = :t",
                        "ExpressionAttributeValues": {":t": {"BOOL": True}}}
    while True:
        r = ddb.scan(**kwargs)
        total += r["Count"]
        if "LastEvaluatedKey" not in r:
            return total
        kwargs["ExclusiveStartKey"] = r["LastEvaluatedKey"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("dir")
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--table", required=True)
    ap.add_argument("--label", required=True)
    ap.add_argument("--workers", type=int, default=32)
    ap.add_argument("--poll", type=float, default=5.0)
    ap.add_argument("--timeout", type=float, default=3600.0)
    ap.add_argument("--out", required=True)
    a = ap.parse_args()
    root = Path(a.dir)
    manifest = json.loads((root / "manifest.json").read_text())
    s3 = boto3.client("s3", region_name="us-east-2")
    ddb = boto3.client("dynamodb", region_name="us-east-2")

    baseline = completed_count(ddb, a.table)
    t0 = time.time()
    with ThreadPoolExecutor(a.workers) as ex:
        list(ex.map(lambda m: s3.upload_file(str(root / m["key"]), a.bucket, m["key"]), manifest))
    t_upload = time.time() - t0

    n = len(manifest)
    timeline, done, t_done = [], 0, None
    while time.time() - t0 < a.timeout:
        time.sleep(a.poll)
        done = completed_count(ddb, a.table) - baseline
        timeline.append([round(time.time() - t0, 1), done])
        if done >= n:
            t_done = time.time() - t0
            break
    result = {
        "label": a.label,
        "objects": n,
        "records_expected": sum(m["records"] for m in manifest),
        "gz_bytes_total": sum(m["bytes"] for m in manifest),
        "large_objects": sum(1 for m in manifest if m["kind"] == "large"),
        "upload_seconds": round(t_upload, 1),
        "completed": done,
        "end_to_end_seconds": round(t_done, 1) if t_done else None,
        "objects_per_min": round(n / (t_done / 60), 1) if t_done else None,
        "timeline": timeline,
    }
    Path(a.out).write_text(json.dumps(result, indent=1))
    print(json.dumps({k: v for k, v in result.items() if k != "timeline"}, indent=1))


if __name__ == "__main__":
    main()
