#!/usr/bin/env python3
"""Per-object check: rows in Athena grouped by _floe_source_key vs the generator manifests.

usage: verify_rows.py WAREHOUSE_BUCKET MANIFEST [MANIFEST ...]
Prints totals; a manifest object is "complete" when its row count equals the expected records.
"""
import json, sys, time
import boto3

wh, manifests = sys.argv[1], sys.argv[2:]
ath = boto3.client("athena", region_name="us-east-2")
sql = ("SELECT _floe_source_key, count(*) AS n, count(DISTINCT event_id) AS d "
       "FROM floe_bench.cloudtrail GROUP BY 1")
qid = ath.start_query_execution(QueryString=sql, QueryExecutionContext={"Database": "floe_bench"},
                                ResultConfiguration={"OutputLocation": f"s3://{wh}/athena-results/"})["QueryExecutionId"]
while True:
    st = ath.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
    if st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
        break
    time.sleep(2)
assert st["State"] == "SUCCEEDED", st.get("StateChangeReason")
rows, token = {}, None
while True:
    kw = {"QueryExecutionId": qid}
    if token:
        kw["NextToken"] = token
    r = ath.get_query_results(**kw)
    # Only the first page starts with the header row.
    for row in r["ResultSet"]["Rows"][0 if token else 1:]:
        v = [c.get("VarCharValue") for c in row["Data"]]
        rows[v[0]] = (int(v[1]), int(v[2]))
    token = r.get("NextToken")
    if not token:
        break

expected = {}
for path in manifests:
    for m in json.load(open(path)):
        expected[m["key"]] = m
stats = {"objects": len(expected), "complete": 0, "partial": 0, "missing": 0,
         "rows_expected_complete": 0, "rows_athena_total": sum(n for n, _ in rows.values()),
         "rows_athena_dupes": sum(n - d for n, d in rows.values()),
         "unexpected_keys": len(set(rows) - set(expected))}
by_kind = {"small": [0, 0], "large": [0, 0]}  # [complete, total]
for k, m in expected.items():
    by_kind[m["kind"]][1] += 1
    n = rows.get(k, (0, 0))[0]
    if n == 0:
        stats["missing"] += 1
    elif n == m["records"]:
        stats["complete"] += 1
        by_kind[m["kind"]][0] += 1
        stats["rows_expected_complete"] += m["records"]
    else:
        stats["partial"] += 1
stats["by_kind_complete_of_total"] = {k: f"{v[0]}/{v[1]}" for k, v in by_kind.items()}
print(json.dumps(stats, indent=1))
