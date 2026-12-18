//! Spike: can iceberg-rust 0.11 write Parquet + fast_append against a REST catalog?
//! Throwaway code. Run: docker compose up -d && cargo run

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{RecordBatch, StringArray, TimestampMicrosecondArray};
use iceberg::spec::{DataFileFormat, NestedField, PrimitiveType, Schema, Type};
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_glue::GlueCatalogBuilder;
use iceberg_catalog_rest::{RestCatalogBuilder, REST_CATALOG_PROP_URI};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use parquet::file::properties::WriterProperties;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let props = HashMap::from([
        (REST_CATALOG_PROP_URI.to_string(), "http://localhost:8181".to_string()),
        ("s3.endpoint".to_string(), "http://localhost:9000".to_string()),
        ("s3.access-key-id".to_string(), "admin".to_string()),
        ("s3.secret-access-key".to_string(), "password".to_string()),
        ("s3.region".to_string(), "us-east-1".to_string()),
        ("s3.path-style-access".to_string(), "true".to_string()),
    ]);
    let factory = Arc::new(OpenDalResolvingStorageFactory::new());
    // FLOE_CATALOG=glue uses AWS Glue; S3 creds come from AWS_* env vars.
    let catalog: Box<dyn Catalog> = match std::env::var("FLOE_CATALOG").as_deref() {
        Ok("glue") => {
            let warehouse = std::env::var("FLOE_WAREHOUSE")?;
            let glue_props = HashMap::from([
                ("warehouse".to_string(), warehouse),
                ("s3.region".to_string(), std::env::var("AWS_REGION")?),
            ]);
            Box::new(GlueCatalogBuilder::default().with_storage_factory(factory).load("glue", glue_props).await?)
        }
        _ => Box::new(RestCatalogBuilder::default().with_storage_factory(factory).load("rest", props).await?),
    };

    let ns = NamespaceIdent::new(std::env::var("FLOE_NAMESPACE").unwrap_or("floe".into()));
    if !catalog.namespace_exists(&ns).await? {
        catalog.create_namespace(&ns, HashMap::new()).await?;
    }
    let ident = TableIdent::new(ns.clone(), "cloudtrail_spike".to_string());
    if !catalog.table_exists(&ident).await? {
        let schema = Schema::builder()
            .with_fields(vec![
                NestedField::required(1, "event_id", Type::Primitive(PrimitiveType::String)).into(),
                NestedField::required(2, "event_time", Type::Primitive(ts_type())).into(),
                NestedField::optional(3, "event_name", Type::Primitive(PrimitiveType::String)).into(),
            ])
            .build()?;
        catalog
            .create_table(&ns, TableCreation::builder().name(ident.name().to_string()).schema(schema).build())
            .await?;
    }
    let table = catalog.load_table(&ident).await?;

    // Arrow schema derived from the table so field-id metadata matches.
    let arrow_schema = Arc::new(iceberg::arrow::schema_to_arrow_schema(table.metadata().current_schema())?);
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(StringArray::from(vec!["e1", "e2", "e3"])),
            Arc::new({
                let a = TimestampMicrosecondArray::from(vec![1_700_000_000_000_000i64; 3]);
                if ts_type() == PrimitiveType::Timestamptz { a.with_timezone("+00:00") } else { a }
            }),
            Arc::new(StringArray::from(vec![Some("AssumeRole"), Some("GetObject"), None])),
        ],
    )?;

    let rolling = RollingFileWriterBuilder::new_with_default_file_size(
        ParquetWriterBuilder::new(WriterProperties::default(), table.metadata().current_schema().clone()),
        table.file_io().clone(),
        DefaultLocationGenerator::new(table.metadata())?,
        DefaultFileNameGenerator::new("spike".to_string(), None, DataFileFormat::Parquet),
    );
    let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
    writer.write(batch).await?;
    let data_files = writer.close().await?;
    println!("wrote {} data file(s): {:?}", data_files.len(), data_files.iter().map(|f| f.file_path()).collect::<Vec<_>>());

    let tx = Transaction::new(&table);
    let tx = tx.fast_append().add_data_files(data_files).apply(tx)?;
    let table = tx.commit(catalog.as_ref()).await?;
    let snap = table.metadata().current_snapshot().expect("snapshot after commit");
    println!("committed snapshot {} summary={:?}", snap.snapshot_id(), snap.summary().additional_properties);
    Ok(())
}

/// iceberg-catalog-glue 0.11 refuses timestamptz (FeatureUnsupported); Java maps it to Glue `timestamp`.
// ponytail: spike-only switch; floe needs an upstream fix or a UTC `timestamp` column.
fn ts_type() -> PrimitiveType {
    if std::env::var("FLOE_CATALOG").as_deref() == Ok("glue") { PrimitiveType::Timestamp } else { PrimitiveType::Timestamptz }
}
