# Independent reader: pyiceberg reads what iceberg-rust wrote.
# Run: uv run --with 'pyiceberg[pyarrow,s3fs]' python verify.py
from pyiceberg.catalog.rest import RestCatalog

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
t = cat.load_table("floe.cloudtrail_spike")
rows = t.scan().to_arrow()
print(rows.to_pylist())
print("snapshots:", len(t.metadata.snapshots))
assert rows.num_rows == 3, rows.num_rows
assert sorted(rows["event_id"].to_pylist()) == ["e1", "e2", "e3"]
print("OK")
