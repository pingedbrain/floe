# Independent reader: pyiceberg reads what iceberg-rust wrote. Columns are read by NAME only
# (iceberg-rust reassigns nested field ids when it creates the table).
# Run: uv run --no-project --with 'pyiceberg[pyarrow,s3fs]' python -I tests/verify.py <namespace> <table> <expected_rows> <expected_data_files>
import collections
import datetime
import sys

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.expressions import GreaterThanOrEqual

ns, table = sys.argv[1], sys.argv[2]
exp_rows, exp_files = int(sys.argv[3]), int(sys.argv[4])

cat = RestCatalog(
    "rest",
    uri="http://localhost:8181",
    **{
        "s3.endpoint": "http://localhost:9000",
        "s3.access-key-id": "admin",
        "s3.secret-access-key": "password",
        "s3.region": "us-east-1",
    },
)
t = cat.load_table(f"{ns}.{table}")
fields = t.spec().fields
assert len(fields) == 1 and str(fields[0].transform) == "day", f"spec must be day(event_time): {fields}"
assert t.schema().find_field(fields[0].source_id).name == "event_time"
rows = t.scan(selected_fields=("event_id", "event_time", "_floe_source_key")).to_arrow()
n = rows.num_rows
files = t.inspect.files().num_rows
keys = rows["_floe_source_key"].to_pylist()
meta_rows = sum("CloudTrail-Digest" in k or "CloudTrail-Insight" in k for k in keys)
ids = rows["event_id"].to_pylist()
repeated = [k for k, v in collections.Counter(ids).items() if v > 1]
# Record 3 of tests/fixtures/three_records.json: eventTime 2026-12-17T10:03:30Z, UTC without tz.
event_times = [t_ for i, t_ in zip(ids, rows["event_time"].to_pylist()) if i == "a1b2c3d4-0003-4000-8000-000000000003"]

print(f"rows={n} data_files={files} digest_insight_rows={meta_rows}")
print(f"repeated eventIDs={len(repeated)} (metric, not a failure)")
assert n == exp_rows, f"rows {n} != expected {exp_rows}"
assert files == exp_files, f"data files {files} != expected {exp_files}"
assert meta_rows == 0, "Digest/Insight files must not produce rows"
assert event_times and all(x == datetime.datetime(2026, 12, 17, 10, 3, 30) for x in event_times), event_times
# Partition pruning: every file sits under its event_day directory, and a filter past the data's
# last day plans no file while the unfiltered scan plans all of them.
paths = t.inspect.files().to_pylist()
assert all("/event_day=2026-12-17/" in p["file_path"] for p in paths), [p["file_path"] for p in paths]
all_files = list(t.scan().plan_files())
past = list(t.scan(row_filter=GreaterThanOrEqual("event_time", datetime.datetime(2026, 12, 18))).plan_files())
assert len(all_files) == exp_files and len(past) == 0, (len(all_files), len(past))
print("OK")
