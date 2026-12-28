//! Iceberg sink: catalog, table bootstrap, deterministic Parquet write and `fast_append` commit.
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::stream::{self, StreamExt, TryStreamExt};

use arrow_array::cast::AsArray;
use arrow_array::types::TimestampMicrosecondType;
use arrow_array::{RecordBatch, new_null_array};
use arrow_cast::cast;
use arrow_schema::DataType;
use chrono::{Days, NaiveDate, NaiveTime};
use iceberg::expr::Reference;
use iceberg::spec::{
    DataFile, Datum, FormatVersion, Literal, ManifestEntry, ManifestFile, Operation, PartitionKey,
    SnapshotRef, Struct, Transform, UnboundPartitionSpec,
};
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
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use tokio::task::JoinSet;

use crate::{CatalogKind, Config};
use floe_cloudtrail::{Source, day_label};

/// Manifests read at the same time by a duplicate check.
const MANIFEST_READS: usize = 64;

/// Difference allowed between the clocks of two Lambdas: one claims, the other commits.
pub(crate) const CLOCK_SKEW_MS: i64 = 5 * 60 * 1000;

/// Table properties set at creation. `commit_batch` reads them and retries commit conflicts (Glue
/// `ConcurrentModificationException` = `CatalogCommitConflicts`) with exponential backoff. Library
/// defaults are 4 retries / 30 min total, which is too few retries for bursts and longer than a
/// Lambda can wait.
const COMMIT_RETRY_PROPS: [(&str, &str); 5] = [
    // Each commit writes the whole table metadata again; gzip makes it about 6 times smaller.
    ("write.metadata.compression-codec", "gzip"),
    ("commit.retry.num-retries", "10"),
    ("commit.retry.min-wait-ms", "100"),
    ("commit.retry.max-wait-ms", "10000"),
    ("commit.retry.total-timeout-ms", "120000"),
];

/// Table property that says which columns to expect (docs/table.md). Goes up when a column is added. A
/// table without it is from before 0.3 and has version 1.
const SCHEMA_VERSION: &str = "1";

#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    #[error("config: {0}")]
    Config(String),
    #[error("iceberg: {0}")]
    Iceberg(#[from] iceberg::Error),
    #[error("arrow: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),
    #[error("the table was dropped and recreated during this batch; a retry writes to the new one")]
    TableReplaced,
    #[error(
        "the table has no column {0}, so its rows cannot be written whole. Add it back with ALTER TABLE and redrive"
    )]
    MissingColumn(String),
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

/// Data files that enter the table together or not at all: the ones of one object, or the ones that
/// several small objects share.
#[derive(Debug, Clone, Default)]
pub struct FileSet {
    pub files: Vec<DataFile>,
    /// Names of other data files that would hold some of the same rows (docs/design.md 8.10). With
    /// any of them in the table, this set must stay out.
    pub others: Vec<String>,
    /// When an earlier attempt claimed the object (ms), if one did: it may have committed already.
    pub resumed: Option<i64>,
}

/// Why a `FileSet` was not added.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Found {
    /// Its own files are in the table: an earlier attempt committed them.
    Own,
    /// One of `others` is.
    Other,
}

/// Result of one batch commit.
#[derive(Debug, Default)]
pub struct BatchCommit {
    /// For each set, in order: what kept it out, or None when this commit added it.
    pub found: Vec<Option<Found>>,
    /// Commits sent to the catalog.
    pub attempts: u64,
    /// Of those, rejected because another writer committed first.
    pub conflicts: u64,
}

#[derive(Clone)]
pub struct Sink {
    catalog: Arc<dyn Catalog>,
    ident: TableIdent,
    source: Source,
    /// `FLOE_FULL_DUPLICATE_CHECK`: look for every file in the whole table, not only new commits.
    full_check: bool,
    /// Test-only: runs after the commit loads and checks the table, before it commits.
    pub before_commit: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Sink {
    /// Loads the catalog and creates namespace and table when missing (unpartitioned).
    pub async fn from_config(cfg: &Config) -> Result<Self, SinkError> {
        let factory = || Arc::new(OpenDalResolvingStorageFactory::new());
        let catalog: Arc<dyn Catalog> = match cfg.catalog {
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

        let ns = NamespaceIdent::new(cfg.namespace.clone());
        if !catalog.namespace_exists(&ns).await?
            && let Err(e) = catalog.create_namespace(&ns, HashMap::new()).await
            && !catalog.namespace_exists(&ns).await?
        {
            return Err(e.into()); // Not a cold start that created it first.
        }
        let ident = TableIdent::new(ns.clone(), cfg.table.clone());
        ensure_table(catalog.as_ref(), &ns, &ident, cfg.source).await?;
        Ok(Self {
            catalog,
            ident,
            source: cfg.source,
            full_check: cfg.full_duplicate_check,
            before_commit: None,
        })
    }

    /// Loads the table. If it is gone (dropped behind a warm Sink), creates it again once and
    /// loads that, the same bootstrap a cold start does.
    pub async fn load(&self) -> Result<Table, SinkError> {
        match self.catalog.load_table(&self.ident).await {
            Err(e) if e.kind() == ErrorKind::TableNotFound => {
                let ns = self.ident.namespace().clone();
                ensure_table(self.catalog.as_ref(), &ns, &self.ident, self.source).await?;
                Ok(self.catalog.load_table(&self.ident).await?)
            }
            other => Ok(other?),
        }
    }

    /// Test hook: drops the table behind a warm Sink (operator or another writer did it).
    pub async fn drop_table(&self) -> Result<(), SinkError> {
        Ok(self.catalog.drop_table(&self.ident).await?)
    }

    /// One `fast_append` for one object's files. "Already referenced" means an earlier attempt
    /// committed.
    pub async fn commit(&self, base: &Table, set: FileSet) -> Result<CommitOutcome, SinkError> {
        let out = self.commit_batch(base, false, &[set]).await?;
        Ok(match out.found[0] {
            None => CommitOutcome::Committed,
            Some(_) => CommitOutcome::AlreadyReferenced,
        })
    }

    /// One `fast_append` for every file of an SQS batch. Sets whose rows are already in the table
    /// are left out, so replaying any subset of a batch adds no duplicate.
    ///
    /// `base` is the table as loaded before the first ledger claim of the batch. Each attempt loads
    /// the table, checks that version for the files and commits against that same version: if anyone
    /// commits in between, the catalog rejects it, and the next attempt loads, checks and commits
    /// again (docs/design.md 8.8).
    ///
    /// `fresh`: `base` was loaded moments ago, so the first attempt uses it instead of loading again.
    /// Only a saving: if it is not the latest version, that attempt conflicts.
    pub async fn commit_batch(
        &self,
        base: &Table,
        fresh: bool,
        sets: &[FileSet],
    ) -> Result<BatchCommit, SinkError> {
        let props = base.metadata().table_properties();
        let retries = props.commit_num_retries()? as u64;
        let max_wait = Duration::from_millis(props.commit_max_retry_wait_ms()?);
        let deadline =
            Instant::now() + Duration::from_millis(props.commit_total_retry_timeout_ms()?);
        let mut wait = Duration::from_millis(props.commit_min_retry_wait_ms()?);
        let mut out = BatchCommit {
            found: vec![None; sets.len()],
            ..Default::default()
        };
        let mut first = fresh.then(|| base.clone());
        loop {
            let table = match first.take() {
                Some(table) => table,
                None => self.load().await?,
            };
            // Another table: `base` says nothing about it, and the files may be gone with the old one.
            if table.metadata().uuid() != base.metadata().uuid() {
                return Err(SinkError::TableReplaced);
            }
            self.already_in(&table, base, sets, &mut out.found).await?;
            let left = sets.iter().zip(&out.found).filter(|(_, f)| f.is_none());
            let files: Vec<DataFile> = left.flat_map(|(s, _)| s.files.clone()).collect();
            if files.is_empty() {
                return Ok(out);
            }
            if let Some(hook) = &self.before_commit {
                hook();
            }
            let tx = Transaction::new(&table);
            let append = tx.fast_append().with_check_duplicate(false);
            let tx = append.add_data_files(files).apply(tx)?;
            out.attempts += 1;
            let pinned = PinnedCatalog {
                inner: self.catalog.clone(),
                table,
            };
            match tx.commit(&pinned).await {
                Ok(_) => return Ok(out),
                Err(e) if e.kind() == ErrorKind::CatalogCommitConflicts => {
                    out.conflicts += 1;
                    if out.conflicts > retries || Instant::now() + wait > deadline {
                        return Err(e.into());
                    }
                    tokio::time::sleep(wait).await;
                    wait = max_wait.min(wait * 2);
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Fills `found` for the sets whose rows an earlier or concurrent attempt has already committed
    /// to `table`. Sets that already have an answer are not looked up again.
    ///
    /// A new claim has no attempt before it, so its files can only be in commits made after `base`:
    /// the walk reads the manifests added since then, and nothing when there are none. It follows
    /// the parent snapshots and counts removed entries too, so a file that was committed and then
    /// rewritten by `OPTIMIZE` in between is still found.
    ///
    /// A resumed file may be anywhere, so it takes every manifest of the current snapshot and, for
    /// each rewrite since its claim, the ones from before that rewrite. The forced check, and a v1
    /// table, which has no sequence numbers, also take the current snapshot.
    async fn already_in(
        &self,
        table: &Table,
        base: &Table,
        sets: &[FileSet],
        found: &mut [Option<Found>],
    ) -> Result<(), SinkError> {
        let since = base.metadata().last_sequence_number();
        let mut claimed_ms: Option<i64> = None;
        let mut wanted: HashMap<String, Vec<(usize, Found)>> = HashMap::new();
        for (i, set) in sets.iter().enumerate().filter(|(i, _)| found[*i].is_none()) {
            claimed_ms = claimed_ms.into_iter().chain(set.resumed).min();
            for path in set.files.iter().map(|f| f.file_path()) {
                let own = wanted.entry(path.to_string()).or_default();
                own.push((i, Found::Own));
                for name in &set.others {
                    let other = wanted.entry(sibling(path, name)).or_default();
                    other.push((i, Found::Other));
                }
            }
        }
        let every = self.full_check
            || base.metadata().format_version() == FormatVersion::V1
            || claimed_ms.is_some();

        let mut lists = Vec::new();
        for (i, snapshot) in lineage(table).enumerate() {
            let all = every && i == 0;
            if !all && snapshot.sequence_number() <= since {
                break;
            }
            lists.push((snapshot, if all { i64::MIN } else { since }));
        }
        let mut manifests = manifests(table, lists).await?;
        let current: HashSet<String> = manifests.keys().cloned().collect();
        if let Some(ms) = claimed_ms {
            let before = before_rewrites(table, ms - CLOCK_SKEW_MS);
            manifests.extend(self::manifests(table, before).await?);
        }

        for_each_entry(table, manifests, |manifest, entry| {
            for &(i, how) in wanted.get(entry.file_path()).into_iter().flatten() {
                // A removed file still counts when an attempt of this object put it there. Not for
                // a new claim under the forced check: the operator may have deleted the rows and
                // the ledger entry to ingest the object again.
                let counts = sets[i].resumed.is_some()
                    || manifest.sequence_number > since
                    || (entry.is_alive() && current.contains(&manifest.manifest_path));
                if counts && (how == Found::Own || found[i].is_none()) {
                    found[i] = Some(how);
                }
            }
        })
        .await
    }
}

/// The path of a data file called `name` in the same directory as `path`.
fn sibling(path: &str, name: &str) -> String {
    let dir = path.rsplit_once('/').map_or("", |(dir, _)| dir);
    format!("{dir}/{name}")
}

/// The current snapshot and its ancestors, newest first, as far back as the table retains them.
fn lineage(table: &Table) -> impl Iterator<Item = &SnapshotRef> {
    let meta = table.metadata();
    std::iter::successors(meta.current_snapshot(), |s| {
        s.parent_snapshot_id()
            .and_then(|id| meta.snapshot_by_id(id))
    })
}

/// The snapshots right before each rewrite (`OPTIMIZE` or any commit that is not an append) since
/// `since_ms`. An append keeps every entry there was, so the current snapshot shows all the files
/// ever added except the ones that a rewrite dropped, and these snapshots show those.
fn before_rewrites(table: &Table, since_ms: i64) -> Vec<(&SnapshotRef, i64)> {
    lineage(table)
        .filter(|s| s.summary().operation != Operation::Append && s.timestamp_ms() >= since_ms)
        .filter_map(|s| table.metadata().snapshot_by_id(s.parent_snapshot_id()?))
        .map(|s| (s, i64::MIN))
        .collect()
}

/// By path, the manifests of these snapshots with a sequence number over the given one.
async fn manifests(
    table: &Table,
    snapshots: Vec<(&SnapshotRef, i64)>,
) -> Result<HashMap<String, ManifestFile>, SinkError> {
    let read = |(snapshot, since): (&SnapshotRef, i64)| {
        let reader = table.manifest_list_reader(snapshot);
        async move { Ok::<_, SinkError>((reader.load().await?, since)) }
    };
    let reads: Vec<_> = snapshots.into_iter().map(read).collect();
    let mut lists = stream::iter(reads).buffer_unordered(MANIFEST_READS);
    let mut out = HashMap::new();
    while let Some((list, since)) = lists.try_next().await? {
        let newer = list.entries().iter().filter(|m| m.sequence_number > since);
        out.extend(newer.map(|m| (m.manifest_path.clone(), m.clone())));
    }
    Ok(out)
}

/// Calls `visit` with each entry of these manifests.
async fn for_each_entry(
    table: &Table,
    manifests: HashMap<String, ManifestFile>,
    mut visit: impl FnMut(&ManifestFile, &ManifestEntry),
) -> Result<(), SinkError> {
    let mut manifests = manifests.into_values();
    let mut reads = JoinSet::new();
    loop {
        while reads.len() < MANIFEST_READS
            && let Some(m) = manifests.next()
        {
            let reader = table.manifest_reader();
            reads.spawn(async move { (reader.read(&m).await, m) });
        }
        let Some(read) = reads.join_next().await else {
            return Ok(());
        };
        let (entries, manifest) = read.expect("manifest read task panicked");
        for entry in entries?.entries() {
            visit(&manifest, entry);
        }
    }
}

/// Which of these data file names (the last part of the path) the table holds, or held: an entry of
/// a removed file counts, because `OPTIMIZE` moved its rows to another file. Reads every manifest of
/// the current snapshot, once for all the names. If some name is not there, also the ones from
/// before each rewrite since `since_ms` that the table still retains.
pub async fn referenced_names(
    table: &Table,
    names: &HashSet<String>,
    since_ms: i64,
) -> Result<HashSet<String>, SinkError> {
    let mut found = HashSet::new();
    let Some(snapshot) = table.metadata().current_snapshot() else {
        return Ok(found);
    };
    let current = manifests(table, vec![(snapshot, i64::MIN)]).await?;
    let seen: HashSet<String> = current.keys().cloned().collect();
    let mut add = |entry: &ManifestEntry| {
        let name = entry.file_path().rsplit('/').next().unwrap_or_default();
        if names.contains(name) {
            found.insert(name.to_string());
        }
        found.len() == names.len()
    };
    let mut all = false;
    for_each_entry(table, current, |_, entry| all = add(entry)).await?;
    if !all {
        let mut older = manifests(table, before_rewrites(table, since_ms)).await?;
        older.retain(|path, _| !seen.contains(path));
        for_each_entry(table, older, |_, entry| all = add(entry)).await?;
    }
    Ok(found)
}

/// Events are delivered within minutes. The margin is for late ones: an object is only missed if every
/// event in it is older than this.
const DELIVERY_DAYS: Days = Days::new(7);

/// When the objects with these keys were ingested (µs), for the ones that have rows in the table now.
/// Unlike the names of the data files, the rows still tell after `OPTIMIZE`, and when several objects
/// share a file. Reads two columns, of the files that can hold these keys on the days around their
/// delivery.
pub async fn ingested_keys(
    table: &Table,
    keys: &[&str],
) -> Result<HashMap<String, i64>, SinkError> {
    let mut found = HashMap::new();
    if keys.is_empty() || table.metadata().current_snapshot().is_none() {
        return Ok(found);
    }
    let literals = keys.iter().map(Datum::string);
    let mut filter = Reference::new("_floe_source_key").is_in(literals);
    let days: Option<Vec<NaiveDate>> = keys.iter().map(|k| delivery_day(k)).collect();
    if let Some((first, last)) = days.and_then(|d| Some((*d.iter().min()?, *d.iter().max()?))) {
        let micros = |day: NaiveDate| day.and_time(NaiveTime::MIN).and_utc().timestamp_micros();
        let time = || Reference::new("event_time");
        let from = Datum::timestamp_micros(micros(first - DELIVERY_DAYS));
        let to = Datum::timestamp_micros(micros(last + Days::new(2)));
        let near = time().greater_than_or_equal_to(from);
        filter = filter.and(near).and(time().less_than(to));
    }
    let scan = table
        .scan()
        .select(["_floe_source_key", "_floe_ingested_at"])
        .with_filter(filter)
        .build()?;
    let mut batches = scan.to_arrow().await?;
    while let Some(batch) = batches.try_next().await? {
        let keys = cast(batch.column(0), &DataType::Utf8)?;
        let keys = keys.as_string::<i32>();
        let times = batch.column(1).as_primitive::<TimestampMicrosecondType>();
        for row in 0..batch.num_rows() {
            let at = found.entry(keys.value(row).to_string()).or_insert(i64::MIN);
            *at = times.value(row).max(*at);
        }
    }
    Ok(found)
}

/// The UTC day of the folder that the object was delivered to: `.../YYYY/MM/DD/<file>`.
fn delivery_day(key: &str) -> Option<NaiveDate> {
    let mut parts = key.rsplit('/').skip(1);
    let day = parts.next()?.parse().ok()?;
    let month = parts.next()?.parse().ok()?;
    NaiveDate::from_ymd_opt(parts.next()?.parse().ok()?, month, day)
}

/// The default spec's layout. Tables created by floe are `day(event_time)`; older ones may be
/// unpartitioned and keep working as they are (no migration).
pub fn layout(table: &Table) -> Result<Layout, SinkError> {
    let spec = table.metadata().default_partition_spec();
    if spec.is_unpartitioned() {
        return Ok(Layout::Unpartitioned);
    }
    match spec.fields() {
        [f] if matches!(f.transform, Transform::Day) => Ok(Layout::Day),
        _ => Err(SinkError::Config("unsupported partition spec".into())),
    }
}

/// Writes one Parquet file at `{table location}/{parquet_path}`. Overwrites an existing file.
pub async fn write_parquet(
    table: &Table,
    batches: Vec<RecordBatch>,
    parquet_path: &str,
) -> Result<Vec<DataFile>, SinkError> {
    write_file(table, batches, parquet_path, None).await
}

/// Day-partitioned table: one Parquet per day, with all its batches, under its partition directory.
/// The files are returned together so the caller commits them in one snapshot.
pub async fn write_day_partitions(
    table: &Table,
    parts: Vec<(i32, RecordBatch)>,
    parquet_path: &str,
) -> Result<Vec<DataFile>, SinkError> {
    let meta = table.metadata();
    let spec = meta.default_partition_spec().as_ref().clone();
    let schema = meta.current_schema().clone();
    let mut days: BTreeMap<i32, Vec<RecordBatch>> = BTreeMap::new();
    for (day, batch) in parts {
        days.entry(day).or_default().push(batch);
    }
    let mut files = Vec::new();
    for (day, batches) in days {
        let data = Struct::from_iter([Some(Literal::int(day))]);
        let key = PartitionKey::new(spec.clone(), schema.clone(), data);
        let path = day_path(parquet_path, day);
        files.extend(write_file(table, batches, &path, Some(key)).await?);
    }
    Ok(files)
}

/// Creates the table when it is missing. Used by the first load and by a reload after a drop.
async fn ensure_table(
    catalog: &dyn Catalog,
    ns: &NamespaceIdent,
    ident: &TableIdent,
    source: Source,
) -> Result<(), SinkError> {
    if catalog.table_exists(ident).await? {
        return Ok(());
    }
    // floe-cloudtrail owns the schema and its field ids; iceberg only converts it.
    let schema = iceberg::arrow::arrow_schema_to_schema(&source.schema())?;
    let time = schema
        .field_by_name("event_time")
        .expect("every source has event_time")
        .id;
    // Partition name = directory name (event_day=YYYY-MM-DD), as write_day_partitions builds it.
    let spec: UnboundPartitionSpec = UnboundPartitionSpec::builder()
        .with_spec_id(0)
        .add_partition_field(time, "event_day", Transform::Day)?
        .build();
    let created = catalog
        .create_table(
            ns,
            TableCreation::builder()
                .name(ident.name().to_string())
                .schema(schema)
                .partition_spec(spec)
                .properties(
                    COMMIT_RETRY_PROPS
                        .iter()
                        .chain([&("floe.schema-version", SCHEMA_VERSION)])
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect::<HashMap<_, _>>(),
                )
                .build(),
        )
        .await;
    // Two cold starts can both find it missing. The one that loses the race finds it there.
    match created {
        Err(e) if !catalog.table_exists(ident).await? => Err(e.into()),
        _ => Ok(()),
    }
}

/// zstd at its fastest level: on real objects higher levels take longer for the same size. No
/// statistics per page: a file is one object, usually smaller than one page.
pub fn writer_properties() -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .build()
}

async fn write_file(
    table: &Table,
    batches: Vec<RecordBatch>,
    path: &str,
    key: Option<PartitionKey>,
) -> Result<Vec<DataFile>, SinkError> {
    let meta = table.metadata();
    let rolling = RollingFileWriterBuilder::new(
        ParquetWriterBuilder::new(writer_properties(), meta.current_schema().clone()),
        usize::MAX,
        table.file_io().clone(),
        TableLocation(meta.location().to_string()),
        FixedName(path.to_string()),
    );
    let mut writer = DataFileWriterBuilder::new(rolling).build(key).await?;
    for batch in batches {
        let batch = onto_table_schema(batch, meta.current_schema())?;
        writer.write(batch).await?;
    }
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
///
/// Columns go by name: a table may have others, or another order (`ALTER TABLE`). One that only the
/// table has is NULL. One that the table lacks is an error, so no data is dropped in silence.
fn onto_table_schema(
    batch: RecordBatch,
    table_schema: &iceberg::spec::SchemaRef,
) -> Result<RecordBatch, SinkError> {
    let target = Arc::new(iceberg::arrow::schema_to_arrow_schema(table_schema)?);
    for field in batch.schema().fields() {
        if target.field_with_name(field.name()).is_err() {
            return Err(SinkError::MissingColumn(field.name().clone()));
        }
    }
    let columns = target
        .fields()
        .iter()
        .map(|field| match batch.column_by_name(field.name()) {
            Some(col) => cast(col, field.data_type()),
            None => Ok(new_null_array(field.data_type(), batch.num_rows())),
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(RecordBatch::try_new(target, columns)?)
}

/// The real catalog with one table version pinned. `Transaction::commit` reloads the table before
/// it builds the snapshot, and again on its own retries; this hands it the version that was checked
/// for duplicates instead. The commit carries that version's snapshot id as a requirement, so the
/// catalog rejects it when the table has moved. No error is retryable here: `commit_batch` retries.
#[derive(Debug)]
struct PinnedCatalog {
    inner: Arc<dyn Catalog>,
    table: Table,
}

#[async_trait]
impl Catalog for PinnedCatalog {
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
    async fn load_table(&self, _: &TableIdent) -> iceberg::Result<Table> {
        Ok(self.table.clone())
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
        let out = self.inner.update_table(commit).await;
        out.map_err(|e| e.with_retryable(false))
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
    fn delivery_day_is_the_folder_of_the_object() {
        let key = "AWSLogs/1/CloudTrail/us-east-1/2026/12/17/x.json.gz";
        assert_eq!(delivery_day(key), NaiveDate::from_ymd_opt(2026, 12, 17));
        for key in ["x.json.gz", "CloudTrail/x.json.gz", "a/2026/13/17/x"] {
            assert_eq!(delivery_day(key), None, "{key}");
        }
    }

    #[test]
    fn columns_go_by_name_and_not_by_position() {
        let json = include_bytes!("../../floe-cloudtrail/tests/fixtures/three_records.json");
        let ctx = floe_cloudtrail::RowContext {
            source_key: "k".into(),
            ingested_at_us: 1,
        };
        let batch = floe_cloudtrail::parse_cloudtrail(json, &ctx).unwrap();
        let table_of = |fields: Vec<arrow_schema::FieldRef>| {
            let schema = arrow_schema::Schema::new(fields);
            Arc::new(iceberg::arrow::arrow_schema_to_schema(&schema).unwrap())
        };
        let mut fields = batch.schema().fields().to_vec();

        // What `ALTER TABLE ... ADD COLUMNS` and a change of order do.
        let id = HashMap::from([("PARQUET:field_id".to_string(), "9000".to_string())]);
        let team = arrow_schema::Field::new("team", arrow_schema::DataType::Utf8, true);
        fields.reverse();
        fields.insert(3, Arc::new(team.with_metadata(id)));
        let out = onto_table_schema(batch.clone(), &table_of(fields.clone())).unwrap();
        assert_eq!(out.num_columns(), batch.num_columns() + 1);
        assert_eq!(out.column_by_name("team").unwrap().null_count(), 3);
        for name in ["event_id", "event_name", "aws_region", "_floe_source_key"] {
            let same = out.column_by_name(name).unwrap() == batch.column_by_name(name).unwrap();
            assert!(same, "{name}");
        }

        fields.retain(|f| f.name() != "event_name");
        let err = onto_table_schema(batch, &table_of(fields)).unwrap_err();
        assert!(err.to_string().contains("event_name"), "{err}");
    }

    #[test]
    fn sibling_is_another_name_in_the_same_directory() {
        assert_eq!(
            sibling("s3://b/data/d=1/a.parquet", "m"),
            "s3://b/data/d=1/m"
        );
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
