# floe and the other ways to do it

AWS already puts CloudTrail logs in S3 as gzipped JSON. Turning them into something you can query
usually means one of these:

| Option | What you pay for | Trade-off |
|---|---|---|
| Security Lake | Per GB ingested (list price ~$0.79/GB for CloudTrail incl. OCSF normalization), plus S3/Glue/Lambda | Managed and multi-account, but expensive per GB and tied to OCSF |
| Firehose to Iceberg | Per GB ingested ($0.045 to $0.075 list price in us-east-2, first tier; Direct PUT was billed at $0.075); no 5 KB rounding for Iceberg destinations | Needs a Lambda to read S3 and feed Firehose. Measured side by side: about 24 times the cost of floe with 2.2 MB of JSON per object, about the same or slightly less with 22 KB ([benchmark](benchmark.md#floe-and-firehose-on-the-same-objects-22-dec-2026)) |
| S3 Tables `PutRows` (Nov 2026) | $0.01 per GB ingested plus requests and S3 Tables storage and maintenance (us-east-2 list price); not measured here | Compacts by itself. Takes rows, not log files: something still has to read S3, parse and retry. [At-least-once](https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-putrows-setting-up.html#s3-tables-putrows-considerations): a retried request can write its rows twice. By our estimate cheaper than floe with small objects, dearer with large ones |
| CloudWatch unified data management | Delivery and ingestion into CloudWatch Logs, tables in managed S3 Tables | Managed, but you buy into CloudWatch pricing and the log path |
| Matano | Open source SIEM (Rust + Lambda + Iceberg) | Full SIEM: normalization, detections, alerts. Its Iceberg commit ran on the JVM. Not maintained since January 2025 |
| **floe** | Per object and per commit, not per GB (Lambda arm64, SQS, DynamoDB, S3, Glue catalog) | Does one thing: ingest to Iceberg. You run it in your account. Many tiny objects cost more per GB |

floe is not a SIEM and does not normalize to OCSF. It is Rust from the event handler to the Iceberg
commit (no JVM), it keeps the raw CloudTrail schema with typed columns, and it leaves the cost on your
AWS bill where you can see it. [Cost](cost.md) below says what that is.

Non-goals for v1: OCSF normalization, query serving, multi-cloud.

