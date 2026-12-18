#!/usr/bin/env bash
# Row count of the bench table via Athena (primary workgroup). Usage: athena_count.sh WAREHOUSE_BUCKET
set -euo pipefail
WH="$1"
QID=$(aws athena start-query-execution --region us-east-2 \
  --query-string "SELECT count(*) AS rows, count(DISTINCT event_id) AS distinct_events FROM floe_bench.cloudtrail" \
  --query-execution-context Database=floe_bench \
  --result-configuration "OutputLocation=s3://$WH/athena-results/" --query QueryExecutionId --output text)
for _ in $(seq 1 120); do
  S=$(aws athena get-query-execution --region us-east-2 --query-execution-id "$QID" --query QueryExecution.Status.State --output text)
  [[ "$S" == SUCCEEDED || "$S" == FAILED || "$S" == CANCELLED ]] && break
  sleep 2
done
if [[ "$S" != SUCCEEDED ]]; then aws athena get-query-execution --region us-east-2 --query-execution-id "$QID" --query QueryExecution.Status.StateChangeReason --output text; exit 1; fi
aws athena get-query-results --region us-east-2 --query-execution-id "$QID" --query 'ResultSet.Rows[1].Data[*].VarCharValue' --output text
