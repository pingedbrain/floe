# Stand-in for Athena OPTIMIZE in the duplicate-check tests: rewrites every data file into new ones in
# one snapshot, which marks the old paths as deleted. Like Iceberg's Java library (Athena), it drops the
# manifests of earlier snapshots that hold only deleted entries; pyiceberg would keep them.
# Run: uv run --no-project --with 'pyiceberg[pyarrow,s3fs]' --with pyiceberg-core python -I tests/external_rewrite.py <namespace> <table>
import sys
import uuid

from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.io.pyarrow import _dataframe_to_data_files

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
old = [task.file for task in t.scan().plan_files()]
rows = t.scan().to_arrow()
with t.transaction() as tx:
    with tx.update_snapshot().overwrite() as rewrite:
        existing = rewrite._existing_manifests
        rewrite._existing_manifests = lambda: [
            m for m in existing() if m.has_added_files() or m.has_existing_files()
        ]
        for f in old:
            rewrite.delete_data_file(f)
        for f in _dataframe_to_data_files(tx.table_metadata, rows, t.io, uuid.uuid4()):
            rewrite.append_data_file(f)
print(f"rewrote {len(old)} files, {rows.num_rows} rows")
