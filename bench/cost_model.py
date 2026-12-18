#!/usr/bin/env python3
"""Cost per GB and per month for floe ingest, from measured Lambda GB-s plus list-price request costs.

Prices are us-east-2 list prices used in the benchmark (USD). Request counts per object are
assumptions (marked below); Lambda GB-s per object are measured (benchmark runs).
Run: python3 -I bench/cost_model.py
"""
GBS_PRICE = 0.0000133334      # Lambda arm64, per GB-second
LAMBDA_REQ = 0.20 / 1e6        # per request (not material)
SQS_REQ = 0.40 / 1e6           # standard queue, per request (after 1M free/month)
DDB_WRU = 1.25 / 1e6           # on-demand write request unit
S3_PUT = 0.005 / 1000
S3_GET = 0.0004 / 1000
GLUE_REQ = 1.00 / 1e6          # Glue Data Catalog request above the 1M/month free tier (assumed rate)
S3_STORAGE_GB_MONTH = 0.023

# Assumptions per object (not measured)
SQS_REQUESTS = 1.5             # S3 notification send + receive share + delete share
DDB_WRITES = 2.5               # claim + complete + some retries
S3_PUTS = 4.0                  # 1 Parquet + metadata JSON + manifest list + manifest
S3_GETS = 3.0                  # source object + metadata reads
GLUE_REQUESTS = 4.0            # catalog load, layout read, commit

# Measured (benchmark 17/12-18/12)
OBJ_KB_GZ = 143.6              # average compressed object (benchmark mix, 2% large)
OBJ_KB_RAW = 1393.1            # average uncompressed object
GBS_512_CONTENDED = 10.6       # GB-s per object at 512 MB, 1000-object burst (retries included)
GBS_1024_CONTENDED = 17.1      # GB-s per object at 1024 MB, 100-object burst
GBS_512_BATCHED = 0.097       # GB-s per object at 512 MB, 1000-object burst, one commit per batch (18/12)
GBS_UNCONTENDED = 0.5          # ASSUMPTION: ~1 s billed per object at 512 MB, no commit conflicts

def per_object(gbs, glue_free=False):
    lam = gbs * GBS_PRICE + LAMBDA_REQ * 0.41
    other = (SQS_REQUESTS * SQS_REQ + DDB_WRITES * DDB_WRU + S3_PUTS * S3_PUT + S3_GETS * S3_GET
             + (0 if glue_free else GLUE_REQUESTS * GLUE_REQ))
    return lam, other

def row(label, gbs, glue_free=False):
    lam, other = per_object(gbs, glue_free)
    objs_per_gb_raw = 1e9 / (OBJ_KB_RAW * 1e3)
    per_gb_raw = objs_per_gb_raw * (lam + other)
    typical_month = 288 * 30
    month = typical_month * (lam + other)
    return (f"| {label} | {lam*1e6:.1f} | {other*1e6:.1f} | ${per_gb_raw:.3f} | ${month:.2f} |")

print("| Scenario | Lambda per object (µUSD) | Requests per object (µUSD) | USD per GB raw | USD per month, 288 obj/day |")
print("|---|---|---|---|---|")
print(row("512 MB, measured under conflicts", GBS_512_CONTENDED))
print(row("1024 MB, measured under conflicts", GBS_1024_CONTENDED))
print(row("512 MB, one commit per batch (measured)", GBS_512_BATCHED))
storage = 288 * 30 * OBJ_KB_GZ / 1e6 * S3_STORAGE_GB_MONTH
print(f"\nS3 storage added per month (gz, Standard): ${storage:.3f} per month of data; grows each month.")
print(f"Raw GB per typical account-month: {288*30*OBJ_KB_RAW/1e6:.1f}; gz GB: {288*30*OBJ_KB_GZ/1e6:.2f}")
