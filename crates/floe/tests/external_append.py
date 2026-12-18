# Concurrent writer for the 5.3 conflict test: one row appended with pyiceberg.
# Run: uv run --no-project --with 'pyiceberg[pyarrow,s3fs]' python -I tests/external_append.py <namespace> <table>
import datetime
import sys

import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog

ns, table = sys.argv[1], sys.argv[2]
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
now = datetime.datetime(2026, 12, 17, 12, 0, 0)
row = {
    "event_id": "external-1",
    "event_time": now,
    "_floe_source_key": "external/pyiceberg",
    "_floe_ingested_at": now,
}
t.append(pa.Table.from_pylist([row], schema=t.schema().as_arrow()))
print("external append OK")
