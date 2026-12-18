//! De-risk (a): custom FileNameGenerator / LocationGenerator on iceberg 0.11.
//! Probe only: proves a deterministic `{table}/data/{name}` path reaches the Parquet
//! writer and the DataFile, without DefaultFileNameGenerator (UUID/counter).

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use iceberg::io::FileIO;
use iceberg::spec::{NestedField, PartitionKey, PrimitiveType, Schema, Type};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{FileNameGenerator, LocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use parquet::file::properties::WriterProperties;

async fn write_with_fixed_name(base: &str, name: &str) -> String {
    let schema = Arc::new(
        Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            ])
            .build()
            .unwrap(),
    );
    let arrow_schema = Arc::new(iceberg::arrow::schema_to_arrow_schema(&schema).unwrap());
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![Arc::new(Int64Array::from(vec![1i64, 2, 3]))],
    )
    .unwrap();

    let file_io = FileIO::new_with_fs();
    let rolling = RollingFileWriterBuilder::new(
        ParquetWriterBuilder::new(WriterProperties::default(), schema.clone()),
        usize::MAX,
        file_io,
        DataDirLocation::new(base),
        FixedName::new(name),
    );
    let mut writer = DataFileWriterBuilder::new(rolling)
        .build(None)
        .await
        .unwrap();
    writer.write(batch).await.unwrap();
    let files = writer.close().await.unwrap();
    assert_eq!(
        files.len(),
        1,
        "one object must produce exactly one data file"
    );
    files[0].file_path().to_string()
}

#[tokio::test]
async fn path_is_deterministic_name_and_dir() {
    let base = format!("{}/probe-a-1", env!("CARGO_TARGET_TMPDIR"));
    let path = write_with_fixed_name(&base, "abc123.parquet").await;
    assert_eq!(path, format!("{base}/data/abc123.parquet"));
    assert!(std::path::Path::new(&path).is_file());
}

#[tokio::test]
async fn path_follows_the_name_given_not_a_counter() {
    let base = format!("{}/probe-a-2", env!("CARGO_TARGET_TMPDIR"));
    let path = write_with_fixed_name(&base, "xyz789.parquet").await;
    assert_eq!(path, format!("{base}/data/xyz789.parquet"));
}

/// File name fixed by the caller (e.g. sha256 of bucket|key|etag), no counter/UUID.
#[derive(Clone, Debug)]
struct FixedName(String);

impl FixedName {
    fn new(name: &str) -> Self {
        Self(name.to_string())
    }
}

impl FileNameGenerator for FixedName {
    fn generate_file_name(&self) -> String {
        self.0.clone()
    }
}

/// Places every file directly under `{base}/data/`, ignoring partitions (table is unpartitioned).
#[derive(Clone, Debug)]
struct DataDirLocation(String);

impl DataDirLocation {
    fn new(base: &str) -> Self {
        Self(format!("{base}/data"))
    }
}

impl LocationGenerator for DataDirLocation {
    fn generate_location(&self, _partition_key: Option<&PartitionKey>, file_name: &str) -> String {
        format!("{}/{}", self.0, file_name)
    }
}

/// De-risk (d): the same batch written twice must produce identical Parquet bytes,
/// so overwriting an already-referenced file on replay is safe.
#[tokio::test]
async fn same_batch_twice_gives_identical_bytes() {
    let first = write_with_fixed_name(
        &format!("{}/probe-d-1", env!("CARGO_TARGET_TMPDIR")),
        "same.parquet",
    )
    .await;
    let second = write_with_fixed_name(
        &format!("{}/probe-d-2", env!("CARGO_TARGET_TMPDIR")),
        "same.parquet",
    )
    .await;
    let a = std::fs::read(&first).unwrap();
    let b = std::fs::read(&second).unwrap();
    assert!(!a.is_empty());
    assert_eq!(
        a, b,
        "parquet bytes differ between two writes of the same batch"
    );
}
