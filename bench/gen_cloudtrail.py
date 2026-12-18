#!/usr/bin/env python3
"""Synthetic CloudTrail log objects for the floe benchmark (stdlib only).

Records are sampled from the synthetic fixtures in crates/floe-cloudtrail/tests/fixtures
and get fresh eventID / requestID / eventTime, so the shape is real and the rows are unique.
Writes <out>/AWSLogs/<acct>/CloudTrail/<region>/YYYY/MM/DD/<name>.json.gz and <out>/manifest.json
(key, bytes, records) so the expected Athena row count is known.

usage: gen_cloudtrail.py OUT --small 98 --large 2 --day 2026-12-18 --seed 1
"""
import argparse, copy, datetime as dt, gzip, io, json, os, random, uuid
from pathlib import Path

HERE = Path(__file__).resolve().parent
FIXTURES = HERE.parent / "crates/floe-cloudtrail/tests/fixtures"
ACCOUNT = "123456789012"  # AWS documentation example account (synthetic fixtures)
REGION = "us-east-2"
SMALL_GZ = 50 * 1024          # ~50 KB compressed
LARGE_GZ = 5 * 1024 * 1024    # ~5 MB compressed


def templates():
    recs = []
    for name in ("synthetic_cloudtrail_1.json", "synthetic_cloudtrail_2.json"):
        recs += json.loads((FIXTURES / name).read_text())["Records"]
    return recs


def gz(payload: bytes) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0, compresslevel=6) as f:
        f.write(payload)
    return buf.getvalue()


def make_records(rng, tpl, n, day):
    out = []
    for _ in range(n):
        r = copy.deepcopy(rng.choice(tpl))
        r["eventID"] = str(uuid.UUID(int=rng.getrandbits(128)))
        r["requestID"] = str(uuid.UUID(int=rng.getrandbits(128)))
        t = day + dt.timedelta(seconds=rng.randrange(86400))
        r["eventTime"] = t.strftime("%Y-%m-%dT%H:%M:%SZ")
        out.append(r)
    return out


def build_object(rng, tpl, target_gz, day):
    # Fit the record count to the target compressed size: measure gzip cost per record on a sample.
    sample = make_records(rng, tpl, 300, day)
    per_rec = len(gz(json.dumps({"Records": sample}).encode())) / 300
    n = max(1, int(target_gz / per_rec))
    recs = make_records(rng, tpl, n, day)
    body = gz(json.dumps({"Records": recs}, separators=(",", ":")).encode())
    return body, n


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("out")
    ap.add_argument("--small", type=int, required=True)
    ap.add_argument("--large", type=int, default=0)
    ap.add_argument("--day", required=True, help="YYYY-MM-DD, key date and event date")
    ap.add_argument("--seed", type=int, default=1)
    a = ap.parse_args()
    rng = random.Random(a.seed)
    tpl = templates()
    day = dt.datetime.strptime(a.day, "%Y-%m-%d").replace(tzinfo=dt.timezone.utc)
    prefix = f"AWSLogs/{ACCOUNT}/CloudTrail/{REGION}/{day:%Y/%m/%d}"
    out = Path(a.out)
    manifest = []
    plan = [("small", SMALL_GZ)] * a.small + [("large", LARGE_GZ)] * a.large
    rng.shuffle(plan)
    for i, (kind, target) in enumerate(plan):
        body, n = build_object(rng, tpl, target, day)
        stamp = f"{day:%Y%m%d}T{(i // 12) % 24:02d}{(i * 5) % 60:02d}Z"
        # Random suffix so two runs on the same day never produce the same key.
        key = f"{prefix}/{ACCOUNT}_CloudTrail_{REGION}_{stamp}_{rng.getrandbits(40):010x}.json.gz"
        path = out / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(body)
        manifest.append({"key": key, "kind": kind, "bytes": len(body), "records": n})
    (out / "manifest.json").write_text(json.dumps(manifest, indent=1))
    total = sum(m["records"] for m in manifest)
    print(f"wrote {len(manifest)} objects, {total} records, "
          f"{sum(m['bytes'] for m in manifest)/1e6:.1f} MB gz -> {out}")


if __name__ == "__main__":
    main()
