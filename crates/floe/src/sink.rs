//! Iceberg sink: catalog, table bootstrap, deterministic Parquet write and `fast_append` commit.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;

use arrow_array::RecordBatch;
use arrow_cast::cast;
use iceberg::spec::{DataFile, Literal, PartitionKey, Struct, Transform, UnboundPartitionSpec};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{FileNameGenerator, LocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{
    Catalog, CatalogBuilder, ErrorKind, Namespace, NamespaceIdent, TableCommit, TableCreation,
    TableIdent,
};
use iceberg_catalog_glue::GlueCatalogBuilder;
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, RestCatalogBuilder};
use iceberg_storage_opendal::OpenDalResolvingStorageFactory;
use parquet::file::properties::WriterProperties;

use crate::{CatalogKind, Config};
use floe_cloudtrail::day_label;

const ALREADY_REFERENCED: &str = "already referenced by table";

/// Table properties set at creation. iceberg-rust's `Transaction::commit` reads them and retries
/// retryable errors (Glue `ConcurrentModificationException` = `CatalogCommitConflicts`) with
/// exponential backoff. Library defaults are 4 retries / 30 min total, which is too few retries
/// for bursts and longer than a Lambda can wait.
const COMMIT_RETRY_PROPS: [(&str, &str); 4] = [
    ("commit.retry.num-retries", "10"),
    ("commit.retry.min-wait-ms", "100"),
    ("commit.retry.max-wait-ms", "10000"),
    ("commit.retry.total-timeout-ms", "120000"),
];

#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    #[error("config: {0}")]
    Config(String),
    #[error("iceberg: {0}")]
    Iceberg(#[from] iceberg::Error),
    #[error("arrow: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitOutcome {
    Committed,
    /// The data file was already in the table (commit happened before a crash).
    AlreadyReferenced,
}

/// How the table is partitioned, which decides how a batch is split before writing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Layout {
    Unpartitioned,
    /// `day(event_time)`: one Parquet per UTC day, under `event_day=YYYY-MM-DD/`.
    Day,
}

/// Result of one batch commit.
#[derive(Debug, Default)]
pub struct BatchCommit {
    /// Paths that were already in the table (an earlier attempt committed them); not re-added.
    pub already_referenced: HashSet<String>,
    /// `update_table` calls made, library retries included.
    pub attempts: u64,
    /// Of those, rejected as `CatalogCommitConflicts`.
    pub conflicts: u64,
}

#[derive(Clone)]
pub struct Sink {
    catalog: Arc<CountingCatalog>,
    ident: TableIdent,
    /// Test-only: runs after the commit loads the table, before it commits (conflict injection).
    pub before_commit: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Sink {
    /// Loads the catalog and creates namespace and table when missing (unpartitioned).
    pub async fn from_config(cfg: &Config) -> Result<Self, SinkError> {
        let factory = || Arc::new(OpenDalResolvingStorageFactory::new());
        let inner: Arc<dyn Catalog> = match cfg.catalog {
            CatalogKind::Rest => {
                let mut props = storage_props(cfg);
                props.insert(REST_CATALOG_PROP_URI.to_string(), cfg.rest_uri.clone());
                Arc::new(
                    RestCatalogBuilder::default()
                        .with_storage_factory(factory())
                        .load("rest", props)
                        .await?,
                )
            }
            CatalogKind::Glue => {
                let warehouse = cfg
                    .warehouse
                    .clone()
                    .ok_or_else(|| SinkError::Config("FLOE_WAREHOUSE is required".into()))?;
                let mut props = storage_props(cfg);
                props.insert("warehouse".to_string(), warehouse);
                Arc::new(
                    GlueCatalogBuilder::default()
                        .with_storage_factory(factory())
                        .load("glue", props)
                        .await?,
                )
            }
        };

        let catalog = Arc::new(CountingCatalog {
            inner,
            attempts: AtomicU64::new(0),
            conflicts: AtomicU64::new(0),
        });
        let ns = NamespaceIdent::new(cfg.namespace.clone());
        if !catalog.namespace_exists(&ns).await? {
            catalog.create_namespace(&ns, HashMap::new()).await?;
        }
        let ident = TableIdent::new(ns.clone(), cfg.table.clone());
        ensure_table(catalog.as_ref(), &ns, &ident).await?;
        Ok(Self {
            catalog,
            ident,
            before_commit: None,
        })
    }

    /// The default spec's layout. Tables created by floe are `day(event_time)`; older ones may
    /// be unpartitioned and keep working as they are (no migration).
    pub async fn layout(&self) -> Result<Layout, SinkError> {
        let table = self.load().await?;
        let spec = table.metadata().default_partition_spec();
        if spec.is_unpartitioned() {
            return Ok(Layout::Unpartitioned);
        }
        match spec.fields() {
            [f] if matches!(f.transform, Transform::Day) => Ok(Layout::Day),
            _ => Err(SinkError::Config("unsupported partition spec".into())),
        }
    }

    /// Loads the table. If it is gone (dropped behind a warm Sink), creates it again once and
    /// loads that, the same bootstrap a cold start does.
    pub async fn load(&self) -> Result<Table, SinkError> {
        match self.catalog.load_table(&self.ident).await {
            Err(e) if e.kind() == ErrorKind::TableNotFound => {
                let ns = self.ident.namespace().clone();
                ensure_table(self.catalog.as_ref(), &ns, &self.ident).await?;
                Ok(self.catalog.load_table(&self.ident).await?)
            }
            other => Ok(other?),
        }
    }

    /// Test hook: drops the table behind a warm Sink (operator or another writer did it).
    pub async fn drop_table(&self) -> Result<(), SinkError> {
        Ok(self.catalog.drop_table(&self.ident).await?)
    }

    /// Writes one Parquet file at `{table location}/{parquet_path}`. Overwrites an existing file.
    pub async fn write_parquet(
        &self,
        batch: RecordBatch,
        parquet_path: &str,
    ) -> Result<Vec<DataFile>, SinkError> {
        let table = self.load().await?;
        write_file(&table, batch, parquet_path, None).await
    }

    /// Day-partitioned table: one Parquet per `(day, batch)`, each under its partition
    /// directory. The files are returned together so the caller commits them in one snapshot.
    pub async fn write_day_partitions(
        &self,
        parts: Vec<(i32, RecordBatch)>,
        parquet_path: &str,
    ) -> Result<Vec<DataFile>, SinkError> {
        let table = self.load().await?;
        let meta = table.metadata();
        let spec = meta.default_partition_spec().as_ref().clone();
        let schema = meta.current_schema().clone();
        let mut files = Vec::new();
        for (day, batch) in parts {
            let data = Struct::from_iter([Some(Literal::int(day))]);
            let key = PartitionKey::new(spec.clone(), schema.clone(), data);
            let path = day_path(parquet_path, day);
            files.extend(write_file(&table, batch, &path, Some(key)).await?);
        }
        Ok(files)
    }

    /// One `fast_append` for one object's files. "Already referenced" means an earlier attempt
    /// committed.
    pub async fn commit(&self, files: Vec<DataFile>) -> Result<CommitOutcome, SinkError> {
        let out = self.commit_batch(files).await?;
        Ok(if out.already_referenced.is_empty() {
            CommitOutcome::Committed
        } else {
            CommitOutcome::AlreadyReferenced
        })
    }

    /// One `fast_append` for every file of an SQS batch. Conflicts are retried inside
    /// iceberg-rust (see `COMMIT_RETRY_PROPS`). Files already in the table are dropped and the
    /// rest committed again, so replaying any subset of a batch adds no duplicate.
    pub async fn commit_batch(&self, mut files: Vec<DataFile>) -> Result<BatchCommit, SinkError> {
        let attempts0 = self.catalog.attempts.load(Ordering::Relaxed);
        let conflicts0 = self.catalog.conflicts.load(Ordering::Relaxed);
        let mut out = BatchCommit::default();
        while !files.is_empty() {
            let attempt: Result<(), SinkError> = async {
                let table = self.load().await?;
                if let Some(hook) = &self.before_commit {
                    hook();
                }
                let tx = Transaction::new(&table);
                let tx = tx.fast_append().add_data_files(files.clone()).apply(tx)?;
                tx.commit(self.catalog.as_ref()).await?;
                Ok(())
            }
            .await;
            match attempt {
                Ok(()) => break,
                Err(SinkError::Iceberg(e)) => match referenced_paths(&e) {
                    // Each round removes at least one file, so the loop ends.
                    Some(paths) if !paths.is_empty() => {
                        files.retain(|f| !paths.contains(&f.file_path().to_string()));
                        out.already_referenced.extend(paths);
                    }
                    _ => return Err(SinkError::Iceberg(e)),
                },
                Err(e) => return Err(e),
            }
        }
        out.attempts = self.catalog.attempts.load(Ordering::Relaxed) - attempts0;
        out.conflicts = self.catalog.conflicts.load(Ordering::Relaxed) - conflicts0;
        Ok(out)
    }
}

/// Creates the table when it is missing. Used by the first load and by a reload after a drop.
async fn ensure_table(
    catalog: &dyn Catalog,
    ns: &NamespaceIdent,
    ident: &TableIdent,
) -> Result<(), SinkError> {
    if catalog.table_exists(ident).await? {
        return Ok(());
    }
    // floe-cloudtrail owns the schema and its field ids; iceberg only converts it.
    let schema = iceberg::arrow::arrow_schema_to_schema(&floe_cloudtrail::cloudtrail_schema())?;
    let source = schema
        .field_by_name("event_time")
        .expect("cloudtrail schema has event_time")
        .id;
    // Partition name = directory name (event_day=YYYY-MM-DD), as write_day_partitions builds it.
    let spec: UnboundPartitionSpec = UnboundPartitionSpec::builder()
        .with_spec_id(0)
        .add_partition_field(source, "event_day", Transform::Day)?
        .build();
    catalog
        .create_table(
            ns,
            TableCreation::builder()
                .name(ident.name().to_string())
                .schema(schema)
                .partition_spec(spec)
                .properties(
                    COMMIT_RETRY_PROPS
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect::<HashMap<_, _>>(),
                )
                .build(),
        )
        .await?;
    Ok(())
}

async fn write_file(
    table: &Table,
    batch: RecordBatch,
    path: &str,
    key: Option<PartitionKey>,
) -> Result<Vec<DataFile>, SinkError> {
    let meta = table.metadata();
    let batch = onto_table_schema(batch, meta.current_schema())?;
    let rolling = RollingFileWriterBuilder::new(
        ParquetWriterBuilder::new(WriterProperties::default(), meta.current_schema().clone()),
        usize::MAX,
        table.file_io().clone(),
        TableLocation(meta.location().to_string()),
        FixedName(path.to_string()),
    );
    let mut writer = DataFileWriterBuilder::new(rolling).build(key).await?;
    writer.write(batch).await?;
    Ok(writer.close().await?)
}

/// `data/{name}` becomes `data/event_day=YYYY-MM-DD/{name}`, the partition directory.
fn day_path(parquet_path: &str, day: i32) -> String {
    let name = parquet_path.rsplit('/').next().unwrap_or(parquet_path);
    format!("data/event_day={}/{name}", day_label(day))
}

/// iceberg-rust renumbers nested field ids when it creates a table, so the Arrow
/// field ids from floe-cloudtrail can differ from the table's. Cast each column to the
/// table's Arrow type (same shape, table ids) so the Parquet writer finds every id.
fn onto_table_schema(
    batch: RecordBatch,
    table_schema: &iceberg::spec::SchemaRef,
) -> Result<RecordBatch, SinkError> {
    let target = Arc::new(iceberg::arrow::schema_to_arrow_schema(table_schema)?);
    let columns = batch
        .columns()
        .iter()
        .zip(target.fields())
        .map(|(col, field)| cast(col, field.data_type()))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new(target, columns)?)
}

/// Paths listed by iceberg-rust's "Cannot add files that are already referenced by table,
/// files: a, b" error. None for any other error.
fn referenced_paths(err: &iceberg::Error) -> Option<Vec<String>> {
    if err.kind() != ErrorKind::DataInvalid || !err.message().contains(ALREADY_REFERENCED) {
        return None;
    }
    let (_, list) = err.message().split_once("files: ")?;
    Some(list.split(", ").map(str::to_string).collect())
}

/// Delegates to the real catalog and counts `update_table` attempts and conflicts, which the
/// library retries internally and would otherwise be invisible.
#[derive(Debug)]
struct CountingCatalog {
    inner: Arc<dyn Catalog>,
    attempts: AtomicU64,
    conflicts: AtomicU64,
}

#[async_trait]
impl Catalog for CountingCatalog {
    async fn list_namespaces(
        &self,
        parent: Option<&NamespaceIdent>,
    ) -> iceberg::Result<Vec<NamespaceIdent>> {
        self.inner.list_namespaces(parent).await
    }
    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<Namespace> {
        self.inner.create_namespace(namespace, properties).await
    }
    async fn get_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<Namespace> {
        self.inner.get_namespace(namespace).await
    }
    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> iceberg::Result<bool> {
        self.inner.namespace_exists(namespace).await
    }
    async fn update_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> iceberg::Result<()> {
        self.inner.update_namespace(namespace, properties).await
    }
    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> iceberg::Result<()> {
        self.inner.drop_namespace(namespace).await
    }
    async fn list_tables(&self, namespace: &NamespaceIdent) -> iceberg::Result<Vec<TableIdent>> {
        self.inner.list_tables(namespace).await
    }
    async fn create_table(
        &self,
        namespace: &NamespaceIdent,
        creation: TableCreation,
    ) -> iceberg::Result<Table> {
        self.inner.create_table(namespace, creation).await
    }
    async fn load_table(&self, table: &TableIdent) -> iceberg::Result<Table> {
        self.inner.load_table(table).await
    }
    async fn drop_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.drop_table(table).await
    }
    async fn purge_table(&self, table: &TableIdent) -> iceberg::Result<()> {
        self.inner.purge_table(table).await
    }
    async fn table_exists(&self, table: &TableIdent) -> iceberg::Result<bool> {
        self.inner.table_exists(table).await
    }
    async fn rename_table(&self, src: &TableIdent, dest: &TableIdent) -> iceberg::Result<()> {
        self.inner.rename_table(src, dest).await
    }
    async fn register_table(
        &self,
        table: &TableIdent,
        metadata_location: String,
    ) -> iceberg::Result<Table> {
        self.inner.register_table(table, metadata_location).await
    }
    async fn update_table(&self, commit: TableCommit) -> iceberg::Result<Table> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        let out = self.inner.update_table(commit).await;
        if let Err(e) = &out
            && e.kind() == ErrorKind::CatalogCommitConflicts
        {
            self.conflicts.fetch_add(1, Ordering::Relaxed);
        }
        out
    }
}

/// S3 settings for OpenDAL. Local (`FLOE_S3_ENDPOINT`) uses path-style and the RustFS dev creds.
fn storage_props(cfg: &Config) -> HashMap<String, String> {
    let region = std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into());
    let mut props = HashMap::from([("s3.region".to_string(), region)]);
    if let Some(endpoint) = &cfg.s3_endpoint {
        props.insert("s3.endpoint".into(), endpoint.clone());
        props.insert("s3.path-style-access".into(), "true".into());
        props.insert(
            "s3.access-key-id".into(),
            std::env::var("AWS_ACCESS_KEY_ID").unwrap_or_else(|_| "admin".into()),
        );
        props.insert(
            "s3.secret-access-key".into(),
            std::env::var("AWS_SECRET_ACCESS_KEY").unwrap_or_else(|_| "password".into()),
        );
    }
    props
}

/// File name is fixed by the caller (`data/{sha256}.parquet`): same input, same path.
#[derive(Clone, Debug)]
struct FixedName(String);

impl FileNameGenerator for FixedName {
    fn generate_file_name(&self) -> String {
        self.0.clone()
    }
}

/// Puts the file under the table location; the table is unpartitioned.
#[derive(Clone, Debug)]
struct TableLocation(String);

impl LocationGenerator for TableLocation {
    fn generate_location(&self, _partition_key: Option<&PartitionKey>, file_name: &str) -> String {
        join_location(&self.0, file_name)
    }
}

/// Joins without doubling the slash: a location ending in `/` (Glue `location_uri`) gave `//`.
fn join_location(base: &str, file_name: &str) -> String {
    format!("{}/{}", base.trim_end_matches('/'), file_name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn referenced_paths_are_read_from_the_iceberg_error() {
        let e = iceberg::Error::new(
            ErrorKind::DataInvalid,
            "Cannot add files that are already referenced by table, files: s3://b/a.parquet, s3://b/c.parquet",
        );
        assert_eq!(
            referenced_paths(&e),
            Some(vec![
                "s3://b/a.parquet".to_string(),
                "s3://b/c.parquet".to_string()
            ])
        );
        let other = iceberg::Error::new(ErrorKind::DataInvalid, "something else");
        assert_eq!(referenced_paths(&other), None);
    }

    #[test]
    fn file_path_never_has_a_double_slash() {
        assert_eq!(
            join_location("s3://b/wh/floe/cloudtrail/", "data/x.parquet"),
            "s3://b/wh/floe/cloudtrail/data/x.parquet"
        );
        assert_eq!(
            join_location("s3://b/wh/floe/cloudtrail", "data/x.parquet"),
            "s3://b/wh/floe/cloudtrail/data/x.parquet"
        );
    }
}
