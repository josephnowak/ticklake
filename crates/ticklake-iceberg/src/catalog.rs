//! A catalog with the object store as its only state.
//!
//! * The metadata versions of a table are `<location>/metadata/vN.metadata.json`. A commit creates
//!   `v(N+1)` only if it does not exist: who creates it wins, and the others start again from it.
//!   Commits to different tables never meet.
//! * `version-hint.text` is written after a commit and is only a hint: readers start there and look
//!   for the next versions. Engines that read tables by path (Spark, DuckDB) use the same layout.
//! * `catalog.json` maps names to locations. It changes only when a table is created, renamed or
//!   dropped.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use iceberg::io::FileIO;
use iceberg::spec::{
    FormatVersion, PrimitiveType, Schema, SortOrder, TableMetadata, TableMetadataBuilder, Type, UnboundPartitionSpec,
};
use iceberg::table::Table;
use iceberg::{Runtime, TableCreation, TableIdent};
use serde::{Deserialize, Serialize};
use ticklake_core::{Clock, Error, Result, Rng};
use ticklake_store::{Condition, Ids, SharedStore, publish};
use tokio::time::sleep;
use uuid::Uuid;

use crate::convert::ours;
use crate::layout::{Divide, partition_spec};
use crate::manifests::{Cache, PARALLEL};
use crate::storage::{StoreStorage, key_of};

const CATALOG_KEY: &str = "catalog.json";
/// What the name of a table's list of series has after that of the table.
pub const LIST_SUFFIX: &str = "__series";

/// How long commits insist when others win.
#[derive(Clone, Copy, Debug)]
pub struct Retry {
    pub attempts: usize,
    /// The first wait. It doubles up to `max_wait`, and the real one is random below it.
    pub min_wait: Duration,
    pub max_wait: Duration,
}

impl Default for Retry {
    fn default() -> Self {
        Self { attempts: 100, min_wait: Duration::from_millis(5), max_wait: Duration::from_millis(250) }
    }
}

impl Retry {
    pub(crate) async fn wait(&self, ids: &Ids, attempt: usize) -> Result<()> {
        let limit = self.max_wait.min(self.min_wait.saturating_mul(1 << attempt.min(20)));
        let nanos = Rng::new(ids.next()? as u64).below(limit.as_nanos() as u64);
        sleep(Duration::from_nanos(nanos)).await;
        Ok(())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Namespace {
    #[serde(default)]
    pub(crate) properties: BTreeMap<String, String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Entry {
    pub(crate) location: String,
}

/// The content of `catalog.json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) struct Names {
    format_version: u32,
    #[serde(default)]
    pub(crate) namespaces: BTreeMap<String, Namespace>,
    /// By `namespace.table`.
    #[serde(default)]
    pub(crate) tables: BTreeMap<String, Entry>,
}

impl Default for Names {
    fn default() -> Self {
        Self { format_version: 1, namespaces: BTreeMap::new(), tables: BTreeMap::new() }
    }
}

/// A table to create.
#[derive(Debug)]
pub struct NewTable {
    pub schema: Schema,
    pub partition: UnboundPartitionSpec,
    pub sort: SortOrder,
    pub properties: HashMap<String, String>,
    pub format: FormatVersion,
}

impl NewTable {
    /// Without partitions or an order. The format is version 2 unless a column needs version 3.
    pub fn new(schema: Schema) -> Self {
        let nanos =
            |kind: &Type| matches!(kind, Type::Primitive(PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs));
        let needs_v3 = schema.as_struct().fields().iter().any(|field| nanos(&field.field_type));
        Self {
            schema,
            partition: UnboundPartitionSpec::default(),
            sort: SortOrder::unsorted_order(),
            properties: HashMap::new(),
            format: if needs_v3 { FormatVersion::V3 } else { FormatVersion::V2 },
        }
    }

    pub fn partition_by(mut self, by: &[Divide]) -> Result<Self> {
        self.partition = partition_spec(&self.schema, by)?;
        Ok(self)
    }
}

/// Tables under one root URL, in the store of that root.
#[derive(Clone, Debug)]
pub struct Catalog {
    pub(crate) store: SharedStore,
    pub(crate) root: Arc<str>,
    pub(crate) io: FileIO,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) ids: Ids,
    pub(crate) retry: Retry,
    pub(crate) cache: Cache,
}

impl Catalog {
    /// `store` must hold what is under `root` (`s3://bucket/prefix`), and must have passed
    /// `probe_conditional_writes`.
    pub fn new(store: SharedStore, root: &str, clock: Arc<dyn Clock>, ids: Ids, retry: Retry) -> Self {
        let root: Arc<str> = root.trim_end_matches('/').into();
        Self {
            io: StoreStorage::file_io(store.clone(), root.clone()),
            store,
            root,
            clock,
            ids,
            retry,
            cache: Cache::default(),
        }
    }

    pub fn now_us(&self) -> i64 {
        self.clock.now_us()
    }

    /// A table as it was at a time in microseconds: its newest snapshot is the last one of then.
    pub async fn load_as_of(&self, name: &str, time_us: i64) -> Result<Table> {
        let table = self.load(name).await?;
        let ms = time_us.div_euclid(1000);
        let then = table.metadata().snapshots().filter(|snapshot| snapshot.timestamp_ms() <= ms);
        let then = then.max_by_key(|snapshot| (snapshot.timestamp_ms(), snapshot.sequence_number()));
        let id = then.ok_or_else(|| Error::NotFound(format!("a snapshot of {name} as old as that")))?.snapshot_id();
        let changed = serde_json::to_value(table.metadata()).and_then(|mut json| {
            json["current-snapshot-id"] = id.into();
            json["refs"] = serde_json::json!({ "main": { "snapshot-id": id, "type": "branch" } });
            json["snapshot-log"] = serde_json::json!([]);
            serde_json::from_value::<TableMetadata>(json)
        });
        let metadata = changed.map_err(|error| Error::invalid(format!("table metadata: {error}")))?;
        self.table(name, metadata, table.metadata_location().unwrap_or_default().to_owned())
    }

    pub(crate) fn now_ms(&self) -> i64 {
        self.clock.now_us().div_euclid(1000)
    }

    // Names.

    pub(crate) async fn names(&self) -> Result<Names> {
        Ok(self.read_names().await?.0)
    }

    async fn read_names(&self) -> Result<(Names, Option<ticklake_store::ETag>)> {
        let found = match self.store.get(CATALOG_KEY).await {
            Ok(found) => found,
            Err(Error::NotFound(_)) => return Ok((Names::default(), None)),
            Err(error) => return Err(error),
        };
        let names: Names = serde_json::from_slice(&found.data)
            .map_err(|error| Error::invalid(format!("{CATALOG_KEY} is not readable: {error}")))?;
        if names.format_version != 1 {
            return Err(Error::invalid(format!("{CATALOG_KEY} has format version {}", names.format_version)));
        }
        Ok((names, Some(found.meta.etag)))
    }

    /// Apply `change` to the names. It returns false when there is nothing to write.
    ///
    /// Its second argument tells that an earlier write of this same change failed. That one may have
    /// applied, so a change that then finds exactly what it wanted succeeds.
    pub(crate) async fn rename(&self, mut change: impl FnMut(&mut Names, bool) -> Result<bool>) -> Result<()> {
        let mut again = false;
        for attempt in 0..self.retry.attempts {
            let (mut names, etag) = self.read_names().await?;
            if !change(&mut names, again)? {
                return Ok(());
            }
            let data = serde_json::to_vec_pretty(&names).map_err(|error| Error::invalid(error.to_string()))?;
            match publish(&*self.store, CATALOG_KEY, data.into(), etag.as_ref()).await {
                Ok(_) => return Ok(()),
                Err(error) if error.is_ambiguous_write() => again = true,
                Err(error) => return Err(error),
            }
            self.retry.wait(&self.ids, attempt).await?;
        }
        Err(Error::CommitConflict(format!("{CATALOG_KEY} kept changing")))
    }

    pub async fn create_namespace(&self, name: &str, properties: BTreeMap<String, String>) -> Result<()> {
        check_name(name)?;
        let wanted = Namespace { properties };
        self.rename(|names, again| match names.namespaces.get(name) {
            Some(found) if again && *found == wanted => Ok(false),
            Some(_) => Err(Error::AlreadyExists(format!("namespace {name}"))),
            None => Ok(names.namespaces.insert(name.into(), wanted.clone()).is_none()),
        })
        .await
    }

    /// Only an empty one.
    pub async fn drop_namespace(&self, name: &str) -> Result<()> {
        self.rename(|names, again| {
            if !names.namespaces.contains_key(name) {
                return if again { Ok(false) } else { Err(no_namespace(name)) };
            }
            if names.tables_in(name).next().is_some() {
                return Err(Error::invalid(format!("namespace {name} is not empty")));
            }
            Ok(names.namespaces.remove(name).is_some())
        })
        .await
    }

    pub async fn namespaces(&self) -> Result<Vec<String>> {
        Ok(self.names().await?.namespaces.into_keys().collect())
    }

    /// The tables of a namespace, as `namespace.table`.
    pub async fn tables(&self, namespace: &str) -> Result<Vec<String>> {
        let names = self.names().await?;
        if !names.namespaces.contains_key(namespace) {
            return Err(no_namespace(namespace));
        }
        Ok(names.tables_in(namespace).map(str::to_owned).collect())
    }

    /// The tables of series, as `namespace.table`, without the lists of their series.
    pub async fn live_tables(&self) -> Result<Vec<String>> {
        // By the name alone, because a list is there a moment before its table.
        Ok(self.names().await?.tables.into_keys().filter(|name| !name.ends_with(LIST_SUFFIX)).collect())
    }

    /// The URL of the lake.
    pub fn root(&self) -> &str {
        &self.root
    }

    /// The key in the store of a file under the root.
    pub fn key_of(&self, location: &str) -> Result<String> {
        key_of(&self.root, location)
    }

    /// The files under a table, as keys of the store, and its location.
    pub async fn files_of(&self, name: &str) -> Result<(Vec<String>, String)> {
        let location = self.location(name).await?;
        let found = self.store.list(&format!("{}/", self.key_of(&location)?)).await?;
        Ok((found.into_iter().map(|found| found.key).collect(), location))
    }

    /// Forget a table. Its files stay.
    pub async fn drop_table(&self, name: &str) -> Result<()> {
        split(name)?;
        self.rename(|names, again| match names.tables.remove(name) {
            Some(_) => Ok(true),
            None if again => Ok(false),
            None => Err(no_table(name)),
        })
        .await
    }

    /// Where a table is, or where one of this name would be made.
    pub async fn place_of(&self, name: &str) -> Result<String> {
        let (namespace, short) = split(name)?;
        let found = self.names().await?.tables.remove(name).map(|found| found.location);
        Ok(found.unwrap_or_else(|| format!("{}/{namespace}/{short}", self.root)))
    }

    /// Delete everything under the location of a table that has no name any more. The versions of its metadata go last, and
    /// as long as one is there no table can be made in this place. So it can stop anywhere and be done again. Returns how many
    /// files went.
    pub async fn delete_files(&self, location: &str) -> Result<usize> {
        let prefix = format!("{}/", self.key_of(location)?);
        for (name, entry) in self.names().await?.tables {
            let other = format!("{}/", self.key_of(&entry.location)?);
            if other.starts_with(&prefix) || prefix.starts_with(&other) {
                return Err(Error::invalid(format!("the files in {location} are also those of {name}")));
            }
        }
        let mut count = 0;
        // Again, for what was still on its way.
        for _ in 0..3 {
            let found = self.store.list(&prefix).await?.into_iter().map(|found| found.key);
            let (versions, rest): (Vec<_>, Vec<_>) = found.partition(|key| version_of(key).is_some());
            if versions.is_empty() && rest.is_empty() {
                break;
            }
            for keys in [rest, versions] {
                count += keys.len();
                let gone = keys.into_iter().map(|key| async move {
                    match self.store.delete(&key).await {
                        Err(Error::NotFound(_)) => Ok(()),
                        done => done,
                    }
                });
                stream::iter(gone).buffered(PARALLEL).try_collect::<Vec<()>>().await?;
            }
        }
        Ok(count)
    }

    /// The table keeps its location.
    pub async fn rename_table(&self, from: &str, to: &str) -> Result<()> {
        split(from)?;
        let (namespace, _) = split(to)?;
        let moved = Entry { location: self.location(from).await? };
        self.rename(|names, again| {
            if !names.tables.contains_key(from) {
                let done = again && names.tables.get(to) == Some(&moved);
                return if done { Ok(false) } else { Err(no_table(from)) };
            }
            names.check_free(namespace, to)?;
            names.tables.remove(from);
            Ok(names.tables.insert(to.into(), moved.clone()).is_none())
        })
        .await
    }

    pub async fn location(&self, name: &str) -> Result<String> {
        split(name)?;
        let found = self.names().await?.tables.remove(name);
        Ok(found.ok_or_else(|| no_table(name))?.location)
    }

    // Tables.

    /// Create `namespace.table`. The ids of its columns are assigned again, from 1.
    pub async fn create_table(&self, name: &str, new: NewTable) -> Result<Table> {
        let (namespace, short) = split(name)?;
        self.names().await?.check_free(namespace, name)?;
        let location = format!("{}/{namespace}/{short}", self.root);
        // Of a table that was dropped the first version may be gone, and later ones not.
        if self.latest_version(&location).await?.is_some() {
            return Err(Error::AlreadyExists(format!("table {name}: there is one in {location}")));
        }
        let creation = TableCreation::builder()
            .name(short.into())
            .location(location.clone())
            .schema(new.schema)
            .partition_spec(new.partition)
            .sort_order(new.sort)
            .properties(new.properties)
            .format_version(new.format)
            .build();
        let metadata = TableMetadataBuilder::from_table_creation(creation)
            .and_then(|builder| builder.assign_uuid(self.new_uuid()?).build())
            .map_err(ours)?
            .metadata;
        let metadata = self.stamp(&metadata)?;
        let table = match self.put_version(name, metadata, 1).await {
            Err(Error::PreconditionFailed(_)) => {
                return Err(Error::AlreadyExists(format!("table {name}: there is one in {location}")));
            }
            done => done?,
        };
        self.register(name, &location).await?;
        Ok(table)
    }

    fn new_uuid(&self) -> iceberg::Result<Uuid> {
        Ok(uuid::Builder::from_random_bytes(self.ids.next().map_err(crate::convert::theirs)?.to_be_bytes()).into_uuid())
    }

    /// Give new metadata the time of our clock. The builder takes the machine's, which is another one
    /// in a simulation.
    fn stamp(&self, metadata: &TableMetadata) -> Result<TableMetadata> {
        let stamped = serde_json::to_value(metadata).and_then(|mut json| {
            json["last-updated-ms"] = self.now_ms().into();
            serde_json::from_value(json)
        });
        stamped.map_err(|error| Error::invalid(format!("table metadata: {error}")))
    }

    /// Give a name to the table that is stored in `location`.
    pub async fn register(&self, name: &str, location: &str) -> Result<()> {
        let (namespace, _) = split(name)?;
        key_of(&self.root, location)?;
        self.rename(|names, again| {
            if again && names.tables.get(name).is_some_and(|found| found.location == location) {
                return Ok(false);
            }
            names.check_free(namespace, name)?;
            Ok(names.tables.insert(name.into(), Entry { location: location.into() }).is_none())
        })
        .await
    }

    /// The newest version of a table.
    pub async fn load(&self, name: &str) -> Result<Table> {
        let location = self.location(name).await?;
        // The hint is mostly right. So its version is read while somebody looks whether there is a newer one.
        if let Some(hinted) = self.hinted(&location).await? {
            let next = key_of(&self.root, &metadata_location(&location, hinted + 1))?;
            let found =
                futures_util::future::join(self.load_version(name, &location, hinted), self.exists(&next)).await;
            if let (Ok(table), Ok(false)) = found {
                return Ok(table);
            }
        }
        let version = self.latest_version(&location).await?.ok_or_else(|| no_table(name))?;
        self.load_version(name, &location, version).await
    }

    async fn load_version(&self, name: &str, location: &str, version: u64) -> Result<Table> {
        let at = metadata_location(location, version);
        let data = self.store.get(&key_of(&self.root, &at)?).await?.data;
        let metadata: TableMetadata =
            serde_json::from_slice(&data).map_err(|error| Error::invalid(format!("{at} is not readable: {error}")))?;
        self.table(name, metadata, at)
    }

    fn table(&self, name: &str, metadata: TableMetadata, metadata_location: String) -> Result<Table> {
        let runtime = Runtime::try_current().map_err(ours)?;
        let table = Table::builder()
            .identifier(TableIdent::from_strs(name.split('.')).map_err(ours)?)
            .metadata(metadata)
            .metadata_location(metadata_location)
            .file_io(self.io.clone())
            .disable_cache()
            .runtime(runtime);
        table.build().map_err(ours)
    }

    /// From the hint, or a listing when it is no help, and then forward.
    async fn latest_version(&self, location: &str) -> Result<Option<u64>> {
        let key = |version| key_of(&self.root, &metadata_location(location, version));
        let mut version = self.hinted(location).await?;
        if let Some(hinted) = version
            && !self.exists(&key(hinted)?).await?
        {
            version = None;
        }
        if version.is_none() {
            let prefix = key_of(&self.root, &format!("{location}/metadata/v"))?;
            version = self.store.list(&prefix).await?.iter().filter_map(|found| version_of(&found.key)).max();
        }
        let Some(mut version) = version else { return Ok(None) };
        while self.exists(&key(version + 1)?).await? {
            version += 1;
        }
        Ok(Some(version))
    }

    /// What the hint says, if there is one.
    async fn hinted(&self, location: &str) -> Result<Option<u64>> {
        match self.store.get(&self.hint_key(location)?).await {
            Ok(hint) => Ok(std::str::from_utf8(&hint.data).ok().and_then(|text| text.trim().parse().ok())),
            Err(Error::NotFound(_)) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn exists(&self, key: &str) -> Result<bool> {
        match self.store.head(key).await {
            Ok(_) => Ok(true),
            Err(Error::NotFound(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn hint_key(&self, location: &str) -> Result<String> {
        key_of(&self.root, &format!("{location}/metadata/version-hint.text"))
    }

    /// Commit metadata as version `version`. `PreconditionFailed` if somebody else did.
    pub(crate) async fn put_version(&self, name: &str, metadata: TableMetadata, version: u64) -> Result<Table> {
        let location = metadata.location();
        let at = metadata_location(location, version);
        let data = serde_json::to_vec(&metadata).map_err(|error| Error::invalid(format!("table metadata: {error}")))?;
        publish(&*self.store, &key_of(&self.root, &at)?, data.into(), None).await?;
        // Readers look forward from an old hint, so this may fail.
        let _ = self.store.put(&self.hint_key(location)?, Bytes::from(version.to_string()), Condition::Always).await;
        self.table(name, metadata, at)
    }

    /// Commit a change of the metadata alone: columns, partitions, properties. `change` starts from the
    /// newest version each time, and returns nothing when that already is as it should be.
    pub async fn alter(
        &self,
        name: &str,
        change: impl Fn(&TableMetadata, TableMetadataBuilder) -> iceberg::Result<Option<TableMetadataBuilder>>,
    ) -> Result<Table> {
        let mut last = None;
        for attempt in 0..self.retry.attempts {
            let table = self.load(name).await?;
            let metadata = table.metadata();
            let builder = without_times(metadata)?.into_builder(table.metadata_location().map(str::to_owned));
            let Some(changed) = change(metadata, builder).map_err(ours)? else { return Ok(table) };
            let next = with_times(&changed.build().map_err(ours)?.metadata, metadata, self.now_ms())?;
            match self.put_version(name, next, version_of_table(&table)? + 1).await {
                Err(error) if error.is_storage() || error.is_ambiguous_write() => last = Some(error),
                done => return done,
            }
            self.retry.wait(&self.ids, attempt).await?;
        }
        Err(gave_up(name, last))
    }

    /// Divide the files from now on by `by`. The files that exist keep their partitions.
    pub async fn repartition(&self, name: &str, by: &[Divide]) -> Result<Table> {
        self.alter(name, |metadata, builder| {
            let spec = partition_spec(metadata.current_schema(), by).map_err(crate::convert::theirs)?;
            let builder = builder.add_default_partition_spec(spec)?;
            Ok(Some(builder))
        })
        .await
    }
}

const LOGS: [&str; 2] = ["snapshot-log", "metadata-log"];
const AT: &str = "timestamp-ms";
const UPDATED: &str = "last-updated-ms";

fn unreadable(error: serde_json::Error) -> Error {
    Error::invalid(format!("table metadata: {error}"))
}

/// Metadata whose logs have places instead of times. The builder compares them with the clock of this machine, and refuses a
/// change if that is a minute behind the one of whoever wrote last. In a simulation it is any time behind.
fn without_times(metadata: &TableMetadata) -> Result<TableMetadata> {
    let mut json = serde_json::to_value(metadata).map_err(unreadable)?;
    for log in LOGS {
        for (at, entry) in json.get_mut(log).and_then(serde_json::Value::as_array_mut).into_iter().flatten().enumerate()
        {
            entry[AT] = at.into();
        }
    }
    // The builder makes this the time of a new entry, which is the last.
    json[UPDATED] = metadata.metadata_log().len().into();
    serde_json::from_value(json).map_err(unreadable)
}

/// Put the times back, and give the change the time of our clock, or that of the last one if that is later.
fn with_times(changed: &TableMetadata, before: &TableMetadata, now_ms: i64) -> Result<TableMetadata> {
    let old = serde_json::to_value(before).map_err(unreadable)?;
    let mut json = serde_json::to_value(changed).map_err(unreadable)?;
    for log in LOGS {
        for entry in json.get_mut(log).and_then(serde_json::Value::as_array_mut).into_iter().flatten() {
            let at = entry[AT].as_u64().unwrap_or(u64::MAX) as usize;
            entry[AT] = old[log].get(at).map_or_else(|| before.last_updated_ms().into(), |entry| entry[AT].clone());
        }
    }
    json[UPDATED] = now_ms.max(before.last_updated_ms()).into();
    serde_json::from_value(json).map_err(unreadable)
}

impl Names {
    fn tables_in(&self, namespace: &str) -> impl Iterator<Item = &str> {
        let of = move |name: &&str| name.split_once('.').is_some_and(|(found, _)| found == namespace);
        self.tables.keys().map(String::as_str).filter(of)
    }

    fn check_free(&self, namespace: &str, name: &str) -> Result<()> {
        if !self.namespaces.contains_key(namespace) {
            return Err(no_namespace(namespace));
        }
        if self.tables.contains_key(name) {
            return Err(Error::AlreadyExists(format!("table {name}")));
        }
        Ok(())
    }
}

pub(crate) fn gave_up(name: &str, last: Option<Error>) -> Error {
    let last = last.map_or_else(String::new, |error| format!(" ({error})"));
    Error::CommitConflict(format!("gave up on {name}{last}"))
}

pub(crate) fn no_namespace(name: &str) -> Error {
    Error::NotFound(format!("namespace {name}"))
}

pub(crate) fn no_table(name: &str) -> Error {
    Error::NotFound(format!("table {name}"))
}

fn check_name(name: &str) -> Result<()> {
    let fits = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    if name.is_empty() || name.starts_with('-') || !name.chars().all(fits) {
        return Err(Error::invalid(format!("{name:?} is no name for a table or a namespace")));
    }
    Ok(())
}

/// The namespace and the table of `namespace.table`.
fn split(name: &str) -> Result<(&str, &str)> {
    let both = name.split_once('.').ok_or_else(|| Error::invalid(format!("{name:?} is not namespace.table")))?;
    check_name(both.0)?;
    check_name(both.1)?;
    Ok(both)
}

fn metadata_location(location: &str, version: u64) -> String {
    format!("{location}/metadata/v{version}.metadata.json")
}

/// N of `.../vN.metadata.json`.
pub fn version_of(metadata_location: &str) -> Option<u64> {
    let name = metadata_location.rsplit('/').next()?;
    let digits = name.strip_prefix('v')?.strip_suffix(".metadata.json")?;
    digits.parse().ok().filter(|&version| version > 0 && !digits.starts_with(['0', '+']))
}

pub(crate) fn version_of_table(table: &Table) -> Result<u64> {
    let version = table.metadata_location().and_then(version_of);
    version.ok_or_else(|| Error::invalid(format!("{} is not from this catalog", table.identifier())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_and_versions_are_strict() {
        assert_eq!(split("lake.ticks-1"), Ok(("lake", "ticks-1")));
        for name in ["ticks", "a.b.c", ".a", "a.", "a.-b", "a.b c", "a.é"] {
            assert!(split(name).is_err(), "{name}");
        }
        assert_eq!(version_of("s3://b/t/metadata/v12.metadata.json"), Some(12));
        for name in ["v0.metadata.json", "v01.metadata.json", "v+1.metadata.json", "12.metadata.json", "v1.json"] {
            assert_eq!(version_of(name), None, "{name}");
        }
    }
}
