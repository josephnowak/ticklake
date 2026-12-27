//! A table together with the list of its series.
//!
//! The list is a second, small Iceberg table with one row for each series: the columns of its identity,
//! sorted by the key. It answers two questions that the data files answer badly:
//!
//! * **Which cluster has this key?** Files and nodes are ordered by cluster, so a key alone would have to
//!   ask all of them. With the list it is as cheap as giving both.
//! * **How many series are there?** Partitions by number of keys follow from it.
//!
//! A series is listed before its first rows are committed. So whoever loads the table first and the list
//! after it finds every series of the table. A listed series without rows, after a crash, costs nothing.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_ord::partition::partition;
use arrow_select::concat::concat_batches;
use futures_util::stream::BoxStream;
use futures_util::{StreamExt, TryStreamExt, stream};
use iceberg::arrow::ArrowReaderBuilder;
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataFile, Datum, NestedField, PrimitiveLiteral, PrimitiveType, Schema, Transform, Type};
use iceberg::table::Table;
use ticklake_core::{Component, Error, Placement, Result, SeriesKey, Span};
use ticklake_iceberg::{
    Catalog, Change, Committed, LIST_SUFFIX, LiveFile, Measured, Remove, iceberg, ours, typical_day, watermarks,
};
use ticklake_store::Ids;
use tokio::time::Instant;

use crate::bars::Bars;
use crate::encode::{batch, cores};
use crate::grid::{Input, numbers_of, time_at, time_of};
use crate::matrix::{self, Codec, Matrix};
use crate::spec::{column, missing};
use crate::tail::{Data, FileRef, Piece, Selection, Tail, read_files};
use crate::window::{Calendar, Life, Plan, Scan, Windows};
use crate::write::{Seen, arrow, arrow_schema, conform, last_of, newest, stamp, write_as};
use crate::{Lookup, TableSpec, write};

/// The property of a table that names its list.
const LIST: &str = "ticklake.series-table";
/// With this many files, the list is written again as one.
const JOIN_AT: usize = 32;
/// Writes between two looks at the size of partitions, after the first ones.
const TUNE_EVERY: usize = 64;

/// The series that this process knows to be listed.
#[derive(Debug, Default)]
struct Known {
    /// The snapshot of the list that was read last.
    snapshot: Option<i64>,
    /// Each series, and the producer that writes it live, if there is one. Series are never taken out of the
    /// list, and only a `Claim` changes the producer.
    series: HashMap<SeriesKey, Option<Arc<str>>>,
}

/// A producer that writes live rows. A key has one, so that two feeds of the same data cannot both store it.
#[derive(Clone, Debug)]
pub struct Claim {
    pub producer: Arc<str>,
    /// Take keys from another producer, whose next rows of them are refused then.
    pub take_over: bool,
}

/// The column of the list that names the producer.
const PRODUCER: &str = "_producer";
/// What it says of a key that was taken from its producer.
const NOBODY: &str = "";

/// Keep it between writes: it remembers the series that are listed.
#[derive(Debug)]
pub struct SeriesTable {
    catalog: Catalog,
    ids: Ids,
    name: String,
    list: String,
    known: Mutex<Known>,
    /// One change of the list at a time, so that of two producers that want a new key one gets it.
    /// Has when the list was last looked at.
    listing: tokio::sync::Mutex<Option<Instant>>,
    writes: AtomicUsize,
    /// What bars it has, and of which table. That never changes.
    pub(crate) bars: tokio::sync::OnceCell<Option<(Bars, String)>>,
}

impl SeriesTable {
    pub async fn create(catalog: &Catalog, ids: &Ids, name: &str, spec: &TableSpec, schema: Schema) -> Result<Self> {
        Self::create_with(catalog, ids, name, spec, schema, HashMap::new()).await
    }

    /// Create a table that has more properties from its first moment.
    pub(crate) async fn create_with(
        catalog: &Catalog,
        ids: &Ids,
        name: &str,
        spec: &TableSpec,
        schema: Schema,
        properties: HashMap<String, String>,
    ) -> Result<Self> {
        if name.ends_with(LIST_SUFFIX) {
            return Err(Error::invalid(format!("names that end with {LIST_SUFFIX} are for lists of series")));
        }
        let list = format!("{name}{LIST_SUFFIX}");
        // Sorted by the key first, because that is what it is asked for.
        let mut order: Vec<&str> = spec.key.iter().map(String::as_str).collect();
        order.extend(spec.cluster_by.iter().map(String::as_str).filter(|name| !spec.key.iter().any(|key| key == name)));
        let list_spec = TableSpec::new(&order, &[], None);
        let field = |(at, name): (usize, &&str)| {
            let kind = Type::Primitive(column(&schema, name)?.clone());
            Ok(Arc::new(NestedField::required(at as i32 + 1, *name, kind)))
        };
        let mut fields = order.iter().enumerate().map(field).collect::<Result<Vec<_>>>()?;
        let last = fields.len() as i32 + 1;
        fields.push(Arc::new(NestedField::optional(last, PRODUCER, Type::Primitive(PrimitiveType::String))));
        let list_schema = Schema::builder().with_fields(fields).build().map_err(ours)?;
        let mut new = spec.create(schema)?;
        new.properties.insert(LIST.into(), list.clone());
        new.properties.extend(properties);

        match catalog.create_table(&list, list_spec.create(list_schema)?).await {
            // Left by a crash before the table itself was created. If not, that one exists too.
            Err(Error::AlreadyExists(taken)) => {
                if TableSpec::of(catalog.load(&list).await?.metadata())? != list_spec {
                    return Err(Error::AlreadyExists(taken));
                }
            }
            created => drop(created?),
        }
        catalog.create_table(name, new).await?;
        Ok(Self::with(catalog, ids, name, list))
    }

    pub async fn open(catalog: &Catalog, ids: &Ids, name: &str) -> Result<Self> {
        let table = catalog.load(name).await?;
        let list = table.metadata().properties().get(LIST).cloned();
        let list = list.ok_or_else(|| Error::invalid(format!("{name} has no list of its series")))?;
        Ok(Self::with(catalog, ids, name, list))
    }

    fn with(catalog: &Catalog, ids: &Ids, name: &str, list: String) -> Self {
        Self {
            catalog: catalog.clone(),
            ids: ids.clone(),
            name: name.into(),
            list,
            known: Mutex::default(),
            listing: tokio::sync::Mutex::default(),
            writes: AtomicUsize::new(0),
            bars: tokio::sync::OnceCell::new(),
        }
    }

    fn known(&self) -> MutexGuard<'_, Known> {
        // Nothing in it is ever half done.
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    // Writes.

    /// Write rows and commit them with `change`, whose files this adds. From time to time it first
    /// looks whether the partitions still fit the goal of the table. See `load` for many rows.
    pub async fn write(&self, rows: &RecordBatch, change: Change) -> Result<Committed> {
        let (table, spec) = self.table_to_write(&change).await?;
        let rows = &stamp(conform(&table, rows)?, &spec, self.catalog.now_us())?;
        let seen = Seen::default();
        let files = write_as(&table, &self.ids, rows, false, Some(seen.clone())).await?;
        self.enlist_seen(&spec, &table, &seen).await?;
        self.commit(&table, files, change).await
    }

    /// Write the cells of a matrix that have a value, and commit them with `change`. The fields are those of
    /// the table. A value that a column cannot hold exactly is refused, and then nothing is written.
    pub async fn write_matrix(&self, matrix: Arc<Matrix>, change: Change) -> Result<Committed> {
        let (table, spec) = self.table_to_write(&change).await?;
        let planned = matrix::plan(table.metadata(), &spec, matrix).await?;
        self.enlist(&spec, table.metadata().current_schema(), planned.met.clone(), None).await?;
        self.commit(&table, planned.write(&table, &self.ids).await?, change).await
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn ids(&self) -> &Ids {
        &self.ids
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// The name of the list of its series, which is a table too.
    pub fn list_name(&self) -> &str {
        &self.list
    }

    pub async fn spec(&self) -> Result<TableSpec> {
        TableSpec::of(self.catalog.load(&self.name).await?.metadata())
    }

    pub async fn schema(&self) -> Result<Arc<Schema>> {
        Ok(self.catalog.load(&self.name).await?.metadata().current_schema().clone())
    }

    /// The rows of a tail alone, also those that the table has by now.
    pub async fn read_pieces(&self, selection: &Selection, tail: &Tail) -> Result<Vec<RecordBatch>> {
        let table = self.catalog.load(&self.name).await?;
        read_pieces(&table, selection, &tail.pieces).await
    }

    /// The same for each piece by itself, in their order, and several at once.
    pub async fn read_each(&self, selection: &Selection, pieces: &[Piece]) -> Result<Vec<Vec<RecordBatch>>> {
        let table = &self.catalog.load(&self.name).await?;
        let read = |piece| read_pieces(table, selection, std::slice::from_ref(piece));
        let reads: Vec<_> = pieces.iter().map(read).collect();
        stream::iter(reads).buffered(PIECES_AT_ONCE).try_collect().await
    }

    /// List these series, if they are not. It must be done before anybody is told that their rows were accepted: a read by
    /// key asks the list first.
    ///
    /// The keys then belong to the producer of `claim`. If some belong to others, nothing is done, and they are returned, with
    /// their producers.
    pub async fn enlist_series(
        &self,
        table: &Table,
        series: HashSet<SeriesKey>,
        claim: Option<&Claim>,
    ) -> Result<Vec<(SeriesKey, Arc<str>)>> {
        let spec = TableSpec::of(table.metadata())?;
        self.enlist(&spec, table.metadata().current_schema(), series, claim).await
    }

    /// Take series from their producers, so that anybody can write them live. They are given by their key, or by their whole
    /// identity. Their rows stay. Returns how many had a producer.
    pub async fn retire(&self, asked: &[SeriesKey]) -> Result<usize> {
        let table = self.catalog.load(&self.name).await?;
        let spec = TableSpec::of(table.metadata())?;
        let (identity, schema) = (spec.identity(), table.metadata().current_schema());
        let _one = self.listing.lock().await;
        let list = self.refresh(&identity, schema).await?;
        let places = spec.key.iter().map(|name| identity.iter().position(|column| column == name));
        let places = places.collect::<Option<Vec<_>>>().ok_or_else(|| Error::invalid("a key outside its identity"))?;
        let asked: HashSet<&SeriesKey> = asked.iter().collect();
        if let Some(odd) = asked.iter().find(|key| ![places.len(), identity.len()].contains(&key.components().len())) {
            return Err(Error::invalid(format!("{odd} is neither {:?} nor {identity:?}", spec.key)));
        }
        let mut free = Vec::new();
        for (series, owner) in &self.known().series {
            let key: Vec<_> = places.iter().map(|&at| series.components()[at].clone()).collect();
            if owner.is_some() && (asked.contains(series) || asked.contains(&SeriesKey::new(key)?)) {
                free.push((series.clone(), Some(Arc::from(NOBODY))));
            }
        }
        if free.is_empty() {
            return Ok(0);
        }
        free.sort_unstable();
        let add = write(&list, &self.ids, &rows_of(&free, &identity, schema)?).await?;
        self.catalog.commit(&self.list, &Change { add, ..Change::default() }).await?;
        self.known().series.extend(free.iter().map(|(series, _)| (series.clone(), None)));
        Ok(free.len())
    }

    /// Look at the list again before the next live row: keys that were elsewhere may have another producer now.
    pub fn forget_claims(&self) {
        *self.known() = Known::default();
    }

    /// Write rows as files that no snapshot has. Whoever calls it must publish them.
    /// `quick` files cost less now and are larger, for rows that a compaction will write again.
    pub async fn prepare(&self, rows: &RecordBatch, quick: bool) -> Result<Vec<FileRef>> {
        let table = self.catalog.load(&self.name).await?;
        let spec_id = table.metadata().default_partition_spec_id();
        let files = write_as(&table, &self.ids, rows, quick, None).await?;
        files.into_iter().map(|file| FileRef::new(&table, spec_id, file)).collect()
    }

    /// Add staged files in one commit. With `replace` they take the place of the partitions that they are in. The same
    /// files, or the same `id`, are added once however often this is called.
    pub async fn publish(&self, files: &[FileRef], replace: bool, id: Option<String>) -> Result<Committed> {
        let table = self.catalog.load(&self.name).await?;
        let (lists, files): (Vec<&FileRef>, Vec<&FileRef>) = files.iter().partition(|file| file.is_list);
        let spec_id = files.first().map(|file| file.spec_id);
        if files.iter().any(|file| Some(file.spec_id) != spec_id) {
            return Err(Error::invalid(
                "the table was divided differently while these files were written: stage them again",
            ));
        }
        let add = files.iter().map(|file| file.open(&table)).collect::<Result<_>>()?;
        // The series first: whoever sees a row must find its series.
        if !lists.is_empty() {
            let list = self.catalog.load(&self.list).await?;
            let add = lists.iter().map(|file| file.open(&list)).collect::<Result<_>>()?;
            let id = id.as_ref().map(|id| format!("{id}/series"));
            self.catalog.commit(&self.list, &Change { add, id, ..Change::default() }).await?;
            if lists.len() >= JOIN_AT {
                let spec = TableSpec::of(table.metadata())?;
                let _one = self.listing.lock().await;
                self.refresh(&spec.identity(), table.metadata().current_schema()).await?;
            }
        }
        let remove = if replace { Remove::Partitions { since: None } } else { Remove::Nothing };
        self.catalog.commit(&self.name, &Change { add, spec_id, remove, id, ..Change::default() }).await
    }

    /// What was known of some rows at a time, in the unit of the column that says it: rows that became known later are left
    /// out. Of several revisions of one series and time the newest is given, or with `all` every one.
    pub async fn read_known(&self, lookup: &Lookup, as_of: i64, all: bool, tail: &Tail) -> Result<RecordBatch> {
        let table = self.catalog.load(&self.name).await?;
        let spec = TableSpec::of(table.metadata())?;
        let name = spec.known_at.clone();
        let name = name.ok_or_else(|| Error::invalid(format!("{} does not say when rows became known", self.name)))?;
        let mut whole = lookup.clone();
        whole.columns = None;
        let schema = arrow_schema(table.metadata().current_schema())?;
        let found = self.read_table(&table, &whole, tail).await?;
        let found = found.iter().map(|rows| batch(&schema, rows.columns().to_vec())).collect::<Result<Vec<_>>>()?;
        let rows = concat_batches(&schema, &found).map_err(arrow)?;
        let known = rows.column_by_name(&name).ok_or_else(|| missing(&name))?;
        let keep = (0..known.len()).map(|row| known.is_valid(row) && time_at(known, row).is_some_and(|at| at <= as_of));
        let keep: arrow_array::BooleanArray = keep.map(Some).collect();
        let mut rows = arrow_select::filter::filter_record_batch(&rows, &keep).map_err(arrow)?;
        if !all {
            rows = newest(&rows, &spec, Some(&name))?;
        }
        lookup.columns.as_ref().map_or(Ok(rows.clone()), |names| project(&rows, names))
    }

    /// The newest row of each series.
    pub async fn last(&self, lookup: &Lookup, tail: &Tail) -> Result<RecordBatch> {
        let table = self.catalog.load(&self.name).await?;
        let spec = TableSpec::of(table.metadata())?;
        let time = spec.time.clone().ok_or_else(|| Error::invalid("the table has no time"))?;
        let mut whole = lookup.clone();
        whole.columns = None;
        let schema = arrow_schema(table.metadata().current_schema())?;
        let found = self.read_table(&table, &whole, tail).await?;
        let found = found.iter().map(|rows| batch(&schema, rows.columns().to_vec())).collect::<Result<Vec<_>>>()?;
        let rows = concat_batches(&schema, &found).map_err(arrow)?;
        let rows = last_of(&rows, &spec.identity(), Some(&time))?;
        lookup.columns.as_ref().map_or(Ok(rows.clone()), |names| project(&rows, names))
    }

    /// The first time of any row, by the bounds of files and in the rows of a tail.
    pub async fn first_time(&self, tail: &Tail) -> Result<Option<i64>> {
        let table = self.catalog.load(&self.name).await?;
        let spec = TableSpec::of(table.metadata())?;
        let time = spec.time.as_deref().ok_or_else(|| Error::invalid("the table has no time"))?;
        let id = table.metadata().current_schema().field_id_by_name(time).ok_or_else(|| missing(time))?;
        let live = self.catalog.live_files(&table, table.metadata().current_snapshot()).await?;
        let fresh = tail.fresh(&table)?;
        let files = live.iter().map(|file| file.entry.data_file()).chain(&fresh.files);
        let mut first = files.filter_map(|file| file.lower_bounds().get(&id).and_then(time_of)).min();
        for rows in &fresh.rows {
            first = first.into_iter().chain(times_of(rows, time)?).min();
        }
        Ok(first)
    }

    pub(crate) async fn table_to_write(&self, change: &Change) -> Result<(Table, TableSpec)> {
        if !change.add.is_empty() || change.spec_id.is_some() {
            return Err(Error::invalid("the files of this change are those of its rows"));
        }
        let count = self.writes.fetch_add(1, Ordering::Relaxed);
        let due = count.is_power_of_two() || count.is_multiple_of(TUNE_EVERY);
        let tuned = if due { self.tune().await? } else { None };
        let table = match tuned {
            Some(table) => table,
            None => self.catalog.load(&self.name).await?,
        };
        let spec = TableSpec::of(table.metadata())?;
        Ok((table, spec))
    }

    pub(crate) async fn commit(&self, table: &Table, add: Vec<DataFile>, change: Change) -> Result<Committed> {
        // Somebody may divide the table differently before the commit. These files stay as they are.
        let spec_id = Some(table.metadata().default_partition_spec_id());
        self.catalog.commit(&self.name, &Change { add, spec_id, ..change }).await
    }

    /// List the series of files that are written. It must be done before anybody can see their rows.
    pub(crate) async fn enlist_seen(&self, spec: &TableSpec, table: &Table, seen: &Seen) -> Result<()> {
        let series = std::mem::take(&mut *seen.lock().unwrap_or_else(PoisonError::into_inner));
        self.enlist(spec, table.metadata().current_schema(), series, None).await.map(|_| ())
    }

    /// The series of files that are written, as files of the list that nobody sees yet. Without those that it has.
    pub(crate) async fn stage_seen(&self, spec: &TableSpec, table: &Table, seen: &Seen) -> Result<Vec<FileRef>> {
        let mut new = std::mem::take(&mut *seen.lock().unwrap_or_else(PoisonError::into_inner));
        let (identity, schema) = (spec.identity(), table.metadata().current_schema());
        let list = {
            let _one = self.listing.lock().await;
            self.learn(&identity, schema, false).await?
        };
        new.retain(|series| !self.known().series.contains_key(series));
        if new.is_empty() {
            return Ok(Vec::new());
        }
        let new: Vec<_> = new.into_iter().map(|series| (series, None)).collect();
        let spec_id = list.metadata().default_partition_spec_id();
        let files = write(&list, &self.ids, &rows_of(&new, &identity, schema)?).await?;
        let each = files.into_iter().map(|file| Ok(FileRef { is_list: true, ..FileRef::new(&list, spec_id, file)? }));
        each.collect()
    }

    /// List those of these series that are not listed yet, or not as those of this producer.
    async fn enlist(
        &self,
        spec: &TableSpec,
        schema: &Schema,
        mut new: HashSet<SeriesKey>,
        claim: Option<&Claim>,
    ) -> Result<Vec<(SeriesKey, Arc<str>)>> {
        let identity = spec.identity();
        // Leaves what must be written, and returns the series of others.
        let look = |new: &mut HashSet<SeriesKey>| {
            let known = self.known();
            let mut others = Vec::new();
            new.retain(|series| match (known.series.get(series), claim) {
                (None, _) => true,
                (Some(_), None) => false,
                (Some(None), Some(_)) => true,
                (Some(Some(owner)), Some(claim)) => {
                    let own = *owner == claim.producer;
                    if !own && !claim.take_over {
                        others.push((series.clone(), owner.clone()));
                    }
                    !own
                }
            });
            others.sort_unstable();
            others
        };
        look(&mut new);
        if new.is_empty() {
            return Ok(Vec::new());
        }
        let asked = Instant::now();
        let mut looked = self.listing.lock().await;
        let all = new;
        let (new, others) = loop {
            // Those who waited while somebody looked need not look again, one after another: more would come than ever leave.
            // But what was known may have been forgotten meanwhile.
            let mut version = self.known().snapshot;
            if version.is_none() || looked.is_none_or(|at| at < asked) {
                let now = Instant::now();
                version = self.refresh(&identity, schema).await?.metadata().current_snapshot_id();
                *looked = Some(now);
            }
            let is_known = || self.known().snapshot == version;
            let (before, mut new) = (is_known(), all.clone());
            let others = look(&mut new);
            // Only whoever holds this lock learns something, so if it is known now, it was all the time.
            if before && is_known() {
                break (new, others);
            }
        };
        if new.is_empty() || !others.is_empty() {
            return Ok(others);
        }
        let list = self.catalog.load(&self.list).await?;
        let owner = claim.map(|claim| claim.producer.clone());
        let new: Vec<_> = new.into_iter().map(|series| (series, owner.clone())).collect();
        let add = write(&list, &self.ids, &rows_of(&new, &identity, schema)?).await?;
        self.catalog.commit(&self.list, &Change { add, ..Change::default() }).await?;
        self.known().series.extend(new);
        Ok(Vec::new())
    }

    /// Read the list if it has changed, and join its files if there are many.
    async fn refresh(&self, identity: &[&str], schema: &Schema) -> Result<Table> {
        self.learn(identity, schema, true).await
    }

    async fn learn(&self, identity: &[&str], schema: &Schema, join: bool) -> Result<Table> {
        let list = self.catalog.load(&self.list).await?;
        let snapshot = list.metadata().current_snapshot_id();
        if self.known().snapshot == snapshot && snapshot.is_some() {
            return Ok(list);
        }
        let mut series = HashMap::<SeriesKey, Option<Arc<str>>>::new();
        let (batches, newest) = read_in_order(&list, &Lookup::default()).await?;
        for batch in batches {
            let owners = batch.column_by_name(PRODUCER).ok_or_else(|| missing(PRODUCER))?;
            let owners = owners.as_string_opt::<i32>().ok_or_else(|| missing(PRODUCER))?;
            for (key, owner) in keys_of(&batch, identity)?.into_iter().zip(owners) {
                let known = series.entry(key).or_default();
                // The last producer counts. A bulk write lists series without one, and takes none away.
                if let Some(owner) = owner {
                    *known = (owner != NOBODY).then(|| owner.into());
                }
            }
        }
        let files = Lookup::default().files(&list).await?;
        if join && files.len() >= JOIN_AT {
            let all: Vec<_> = series.iter().map(|(key, owner)| (key.clone(), owner.clone())).collect();
            let add = write(&list, &self.ids, &rows_of(&all, identity, schema)?).await?;
            let remove = Remove::Files(files.into_iter().collect());
            // As old as what it joins: a claim that comes meanwhile is newer.
            let change = Change { add, remove, sequence: newest, ..Change::default() };
            match self.catalog.commit(&self.list, &change).await {
                Ok(_) | Err(Error::Outdated(_)) => {} // or another process has joined them
                Err(error) => return Err(error),
            }
        }
        *self.known() = Known { snapshot, series };
        Ok(list)
    }

    /// Divide the files to come differently if the table has outgrown its partitions. Returns the table
    /// if it did. It does nothing without a goal, and nothing to the files that exist.
    pub async fn tune(&self) -> Result<Option<Table>> {
        let table = self.catalog.load(&self.name).await?;
        let metadata = table.metadata();
        let spec = TableSpec::of(metadata)?;
        let Some(goal) = spec.goal else { return Ok(None) };
        let files = self.catalog.live_files(&table, metadata.current_snapshot()).await?;
        if files.is_empty() {
            return Ok(None);
        }
        let identity = spec.identity();
        self.refresh(&identity, metadata.current_schema()).await?;

        let (bytes, days) = match &spec.time {
            None => (files.iter().map(|file| file.entry.file_size_in_bytes()).sum(), 0),
            Some(time) => {
                let id = metadata.current_schema().field_id_by_name(time).ok_or_else(|| missing(time))?;
                typical_day(files.iter().filter_map(|file| days_of(file, id)))
            }
        };
        let (series, spread, values) = {
            let known = self.known();
            let count = |at: usize| {
                let values = known.series.keys().map(|series| &series.components()[at]);
                values.collect::<HashSet<_>>().len()
            };
            let in_key = |name: &str| spec.key.iter().any(|key| key == name);
            // Keep dividing by the column of today, and else by that of the key with the most values.
            let today = spec.partition.iter().find(|by| matches!(by.by, Transform::Bucket(_)));
            let today = today.and_then(|by| identity.iter().position(|name| *name == by.column));
            let widest = || (0..identity.len()).filter(|&at| in_key(identity[at])).max_by_key(|&at| count(at));
            let spread = today.or_else(widest);
            (known.series.len(), spread.map(|at| identity[at]), spread.map_or(1, count))
        };
        let measured = Measured { bytes, days, series: series as u64, values: values as u64 };
        match goal.adjust(&spec.partition, measured, spec.time.as_deref(), spread) {
            Some(by) => self.catalog.repartition(&self.name, &by).await.map(Some),
            None => Ok(None),
        }
    }

    // Reads.

    /// The series that a lookup asks for, if it gives the whole key and not the whole cluster. Load the
    /// table before calling it.
    async fn locate(&self, spec: &TableSpec, lookup: &Lookup) -> Result<Option<HashSet<SeriesKey>>> {
        let given = |name: &str| lookup.values(name).is_some();
        let identity = spec.identity();
        if !spec.key.iter().all(|name| given(name)) || identity.iter().all(|name| given(name)) {
            return Ok(None);
        }
        let mut asked = Lookup::default();
        for name in &identity {
            if let Some(values) = lookup.values(name) {
                asked = asked.with(name, values.iter().cloned());
            }
        }
        let mut found = HashSet::new();
        for batch in asked.read(&self.catalog.load(&self.list).await?).await? {
            found.extend(series_of(&batch, &identity)?);
        }
        Ok(Some(found))
    }

    /// The lookup with the clusters of its keys, or `None` if no series has these keys.
    pub(crate) async fn resolve(&self, table: &Table, lookup: &Lookup) -> Result<Option<Lookup>> {
        let spec = TableSpec::of(table.metadata())?;
        let Some(series) = self.locate(&spec, lookup).await? else { return Ok(Some(lookup.clone())) };
        if series.is_empty() {
            return Ok(None);
        }
        let mut full = lookup.clone();
        for (at, name) in spec.identity().into_iter().enumerate() {
            if lookup.values(name).is_none() {
                let kind = column(table.metadata().current_schema(), name)?;
                let values: BTreeSet<&Component> = series.iter().map(|series| &series.components()[at]).collect();
                let values = values.into_iter().map(|value| datum(kind, value));
                full = full.with(name, values.collect::<Result<Vec<_>>>()?);
            }
        }
        Ok(Some(full))
    }

    /// Where the series that a lookup asks for are placed, to ask only their nodes.
    pub async fn spans(&self, lookup: &Lookup) -> Result<Vec<Span>> {
        let spec = TableSpec::of(self.catalog.load(&self.name).await?.metadata())?;
        let Some(series) = self.locate(&spec, lookup).await? else { return lookup.spans(&spec) };
        let placement = spec.placement()?;
        let positions = series.iter().map(|series| placement.position(series)).collect::<Result<BTreeSet<_>>>()?;
        positions.into_iter().map(|position| Span::new(position, position)).collect()
    }

    /// The rows, in no order between files. In a table with unique rows, the newest of each series and time.
    pub async fn read(&self, lookup: &Lookup) -> Result<Vec<RecordBatch>> {
        self.read_with(lookup, &Tail::default()).await
    }

    /// The same, together with a tail that was taken before.
    pub async fn read_with(&self, lookup: &Lookup, tail: &Tail) -> Result<Vec<RecordBatch>> {
        Ok(self.read_marked(lookup, tail).await?.0)
    }

    /// The same, and how far the snapshot that was read has the data of each writer. It may be newer than the
    /// tail.
    pub async fn read_marked(&self, lookup: &Lookup, tail: &Tail) -> Result<(Vec<RecordBatch>, BTreeMap<String, u64>)> {
        let table = self.catalog.load(&self.name).await?;
        Ok((self.read_table(&table, lookup, tail).await?, watermarks(&table)?))
    }

    pub(crate) async fn sibling(&self, name: &str) -> Result<Self> {
        Self::open(&self.catalog, &self.ids, name).await
    }

    /// Read a version of this table that was loaded before.
    pub async fn read_table(&self, table: &Table, lookup: &Lookup, tail: &Tail) -> Result<Vec<RecordBatch>> {
        let Some(lookup) = self.resolve(table, lookup).await? else { return Ok(Vec::new()) };
        let spec = TableSpec::of(table.metadata())?;
        let fresh = tail.fresh(table)?;
        Self::gather(table, &spec, lookup, Some(table), fresh.files, fresh.rows).await
    }

    /// The rows of `stored`, if it is given, then those of files from old to new, and of batches. In a table with unique
    /// rows, the newest of each series and time.
    pub(crate) async fn gather(
        table: &Table,
        spec: &TableSpec,
        mut lookup: Lookup,
        stored: Option<&Table>,
        files: Vec<DataFile>,
        rows: Vec<RecordBatch>,
    ) -> Result<Vec<RecordBatch>> {
        let wanted = lookup.columns.clone();
        if let Some(columns) = lookup.columns.as_mut().filter(|_| spec.unique) {
            let keys = spec.identity().into_iter().chain(spec.time.as_deref());
            let more: Vec<_> = keys.filter(|name| !columns.iter().any(|column| column == name)).collect();
            columns.extend(more.into_iter().map(str::to_owned));
        }
        let mut found = match stored {
            Some(table) if spec.unique => read_in_order(table, &lookup).await?.0,
            Some(table) => lookup.read(table).await?,
            None => Vec::new(),
        };
        if spec.unique {
            for file in files {
                found.extend(read_files(table, vec![file], &lookup).await?);
            }
        } else {
            found.extend(read_files(table, files, &lookup).await?);
        }
        let selection = Selection::of(&lookup, spec);
        for rows in rows {
            let Some(rows) = selection.filter(&rows, spec)? else { continue };
            found.push(match &lookup.columns {
                None => rows,
                Some(names) => project(&rows, names)?,
            });
        }
        if !spec.unique || found.is_empty() {
            return Ok(found);
        }
        let schema = found[0].schema();
        let plain = found.iter().map(|rows| batch(&schema, rows.columns().to_vec())).collect::<Result<Vec<_>>>()?;
        let rows = newest(&concat_batches(&schema, &plain).map_err(arrow)?, spec, None)?;
        Ok(vec![wanted.map_or(Ok(rows.clone()), |names| project(&rows, &names))?])
    }

    /// The files that a read opens.
    pub async fn files(&self, lookup: &Lookup) -> Result<Vec<String>> {
        let table = self.catalog.load(&self.name).await?;
        match self.resolve(&table, lookup).await? {
            Some(lookup) => lookup.files(&table).await,
            None => Ok(Vec::new()),
        }
    }
}

impl SeriesTable {
    // Matrices.

    /// The values of some series at some times, given in the unit of the table's time column. The columns are
    /// the series that are asked for, in their order, or else all of the table. Newer data of a cell wins.
    pub async fn read_matrix(
        &self,
        times: Vec<i64>,
        series: Option<Vec<SeriesKey>>,
        fields: Option<Vec<String>>,
    ) -> Result<Matrix> {
        self.read_matrix_with(times, series, fields, &Tail::default()).await
    }

    /// The same, together with a tail that was taken before.
    pub async fn read_matrix_with(
        &self,
        times: Vec<i64>,
        series: Option<Vec<SeriesKey>>,
        fields: Option<Vec<String>>,
        tail: &Tail,
    ) -> Result<Matrix> {
        self.read_matrix_table(self.catalog.load(&self.name).await?, times, series, fields, tail).await
    }

    /// Read a matrix from a version of this table that was loaded before.
    pub async fn read_matrix_table(
        &self,
        table: Table,
        times: Vec<i64>,
        series: Option<Vec<SeriesKey>>,
        fields: Option<Vec<String>>,
        tail: &Tail,
    ) -> Result<Matrix> {
        let scan = Scan { series, fields, ..Scan::new(Calendar::Times(times), 1) };
        let plan = self.plan(table, &scan, tail).await?;
        let grids = plan.load(0..plan.times.len(), 0).await?;
        let names = plan.fields.into_iter().map(|(name, ..)| name);
        let fields = names.zip(grids.into_iter().map(Into::into)).collect();
        Ok(Matrix { times: plan.times, series: plan.names, fields })
    }

    /// Dense windows that roll over a calendar. See `Scan`.
    pub async fn scan_window(&self, scan: Scan) -> Result<Windows> {
        self.scan_window_with(scan, &Tail::default()).await
    }

    /// The same, together with a tail that was taken before.
    pub async fn scan_window_with(&self, scan: Scan, tail: &Tail) -> Result<Windows> {
        self.scan_window_table(self.catalog.load(&self.name).await?, scan, tail).await
    }

    /// Scan a version of this table that was loaded before.
    pub async fn scan_window_table(&self, table: Table, scan: Scan, tail: &Tail) -> Result<Windows> {
        if scan.size == 0 || scan.step == 0 {
            return Err(Error::invalid("the size and the step of a window are at least 1"));
        }
        let plan = self.plan(table, &scan, tail).await?;
        Ok(Windows::new(plan, scan.size, scan.step, scan.chunk_bytes))
    }

    async fn plan(&self, table: Table, scan: &Scan, tail: &Tail) -> Result<Plan> {
        let metadata = table.metadata();
        let schema = metadata.current_schema();
        let spec = TableSpec::of(metadata)?;
        let time = spec.time.as_deref().ok_or_else(|| Error::invalid("the table has no time"))?;
        let day = crate::spec::day_of(column(schema, time)?);
        let (times, unit) = match &scan.calendar {
            Calendar::Days(days) => (days.clone(), day),
            Calendar::Times(times) => (times.clone(), 1),
        };
        if times.is_empty() || times.windows(2).any(|pair| pair[0] >= pair[1]) {
            return Err(Error::invalid("a calendar is strictly increasing, and not empty"));
        }

        let identity = spec.identity();
        let id = |name: &str| schema.field_id_by_name(name).ok_or_else(|| missing(name));
        let own: Vec<_> = schema.as_struct().fields().iter().map(|field| field.name.clone()).collect();
        let is_field = |name: &str| name != time && !identity.contains(&name);
        let names = match &scan.fields {
            Some(names) => names.clone(),
            None => own.into_iter().filter(|name| is_field(name)).collect(),
        };
        let field = |name: String| {
            if !is_field(&name) {
                return Err(Error::invalid(format!("{name} is no field of a matrix")));
            }
            let codec = Codec::of(column(schema, &name)?, &name, &spec)?;
            Ok((name.clone(), id(&name)?, codec))
        };
        let fields = names.into_iter().map(field).collect::<Result<Vec<_>>>()?;

        let files = self.catalog.live_files(&table, metadata.current_snapshot()).await?;
        if self.catalog.has_row_deletes(&table).await? {
            return Err(Error::invalid(format!("{} has deletes of single rows: compact it first", self.name)));
        }
        let mut lives: Option<HashMap<&SeriesKey, Range<usize>>> = None;
        if let Some(given) = &scan.lives {
            let row = |time: i64| times.partition_point(|&row| row < time);
            let rows = |(from, until): &Life| from.map_or(0, row)..until.map_or(times.len(), row);
            lives = Some(given.iter().map(|(series, life)| (series, rows(life))).collect());
        }
        let asked = match (&scan.series, &scan.lives) {
            (Some(series), _) => Some(series.clone()),
            (None, Some(lives)) => Some(lives.iter().map(|(series, _)| series.clone()).collect()),
            (None, None) => None,
        };
        // The table was loaded first, so the list has every series of its files.
        let (names, columns) = self.columns(&spec, schema, asked).await?;
        let lives = lives.map(|lives| {
            let life =
                |series| lives.get(series).cloned().ok_or_else(|| Error::invalid(format!("{series} has no life")));
            names.iter().map(life).collect::<Result<Vec<_>>>()
        });
        Ok(Plan {
            input: Input { files, fresh: tail.fresh(&table)? },
            times,
            unit,
            columns,
            lives: lives.transpose()?,
            names,
            fields,
            identity: identity.iter().map(|name| id(name)).collect::<Result<_>>()?,
            time: id(time)?,
            table,
        })
    }

    /// The columns of a grid as they are asked for, and which whole identities go to each.
    async fn columns(
        &self,
        spec: &TableSpec,
        schema: &Schema,
        asked: Option<Vec<SeriesKey>>,
    ) -> Result<(Vec<SeriesKey>, Vec<(SeriesKey, u32)>)> {
        let identity = spec.identity();
        let number = |series: Vec<SeriesKey>| series.into_iter().zip(0..).collect::<Vec<_>>();
        let Some(asked) = asked else {
            self.refresh(&identity, schema).await?;
            let mut all: Vec<_> = self.known().series.keys().cloned().collect();
            all.sort_unstable();
            return Ok((all.clone(), number(all)));
        };
        let numbered: HashMap<&SeriesKey, u32> = asked.iter().zip(0..).collect();
        if numbered.len() != asked.len() {
            return Err(Error::invalid("a series is asked for twice"));
        }
        let width = |series: &SeriesKey| series.components().len();
        if asked.iter().all(|series| width(series) == identity.len()) {
            return Ok((asked.clone(), number(asked)));
        }
        if let Some(odd) = asked.iter().find(|series| width(series) != spec.key.len()) {
            return Err(Error::invalid(format!("{odd} is neither {:?} nor {identity:?}", spec.key)));
        }
        // By the key alone: the list tells its cluster.
        self.refresh(&identity, schema).await?;
        let places = spec.key.iter().map(|name| identity.iter().position(|column| column == name));
        let places = places.collect::<Option<Vec<_>>>().ok_or_else(|| Error::invalid("a key outside its identity"))?;
        let mut columns = Vec::new();
        for series in self.known().series.keys() {
            let key: Vec<_> = places.iter().map(|&at| series.components()[at].clone()).collect();
            if let Some(&column) = numbered.get(&SeriesKey::new(key)?) {
                columns.push((series.clone(), column));
            }
        }
        Ok((asked, columns))
    }
}

/// The rows of a table, one commit after another, so that newer ones come later. And the number of the newest.
async fn read_in_order(table: &Table, lookup: &Lookup) -> Result<(Vec<RecordBatch>, Option<i64>)> {
    let tasks: Vec<_> = lookup.scan(table)?.plan_files().await.map_err(ours)?.try_collect().await.map_err(ours)?;
    let mut by_commit = BTreeMap::<Option<i64>, Vec<_>>::new();
    for task in tasks {
        by_commit.entry(task.data_sequence_number()).or_default().push(task);
    }
    let newest = by_commit.keys().next_back().copied().flatten();
    let mut found = Vec::new();
    for tasks in by_commit.into_values() {
        found.extend(read_tasks(table, tasks).await?);
    }
    Ok((found, newest))
}

pub(crate) async fn read_tasks(table: &Table, tasks: Vec<FileScanTask>) -> Result<Vec<RecordBatch>> {
    stream_tasks(table, tasks, None)?.try_collect().await
}

/// The rows of files as they come, so many files at once.
pub(crate) fn stream_tasks(
    table: &Table,
    tasks: Vec<FileScanTask>,
    at_once: Option<usize>,
) -> Result<BoxStream<'static, Result<RecordBatch>>> {
    let runtime = iceberg::Runtime::try_current().map_err(ours)?;
    let reader = ArrowReaderBuilder::new(table.file_io().clone(), runtime)
        .with_data_file_concurrency_limit(at_once.unwrap_or_else(cores));
    let reader = reader.with_row_group_filtering_enabled(true).with_row_selection_enabled(true).build();
    let tasks = Box::pin(stream::iter(tasks.into_iter().map(Ok)));
    Ok(reader.read(tasks).map_err(ours)?.stream().map_err(ours).boxed())
}

pub(crate) fn project(rows: &RecordBatch, names: &[String]) -> Result<RecordBatch> {
    let place = |name: &String| rows.schema_ref().index_of(name).map_err(arrow);
    rows.project(&names.iter().map(place).collect::<Result<Vec<_>>>()?).map_err(arrow)
}

/// The files of a tail are small, and a read of one is mostly waiting for the store.
const PIECES_AT_ONCE: usize = 32;

async fn read_pieces(table: &Table, selection: &Selection, pieces: &[Piece]) -> Result<Vec<RecordBatch>> {
    let spec = TableSpec::of(table.metadata())?;
    let lookup = selection.lookup(&spec, table.metadata().current_schema())?;
    let (mut found, mut files) = (Vec::new(), Vec::new());
    for piece in pieces {
        match &piece.data {
            Data::Rows(rows) => found.extend(selection.filter(rows, &spec)?),
            Data::Files(more) => {
                for file in more {
                    files.push(file.open(table)?);
                }
            }
        }
    }
    found.extend(read_files(table, files, &lookup).await?);
    Ok(found)
}

/// The distinct series of some rows. It is quick if those of one series come together.
pub fn series_of(rows: &RecordBatch, identity: &[&str]) -> Result<HashSet<SeriesKey>> {
    if rows.num_rows() == 0 {
        return Ok(HashSet::new());
    }
    let columns = identity.iter().map(|name| rows.column_by_name(name).cloned().ok_or_else(|| missing(name)));
    let columns = columns.collect::<Result<Vec<ArrayRef>>>()?;
    let runs = partition(&columns).map_err(arrow)?.ranges();
    let series = runs.into_iter().map(|run| {
        let parts = columns.iter().zip(identity).map(|(column, name)| value(column, run.start, name));
        SeriesKey::new(parts.collect::<Result<Vec<_>>>()?)
    });
    series.collect()
}

/// The series of each row.
fn keys_of(rows: &RecordBatch, identity: &[&str]) -> Result<Vec<SeriesKey>> {
    let columns = identity.iter().map(|name| rows.column_by_name(name).ok_or_else(|| missing(name)));
    let columns = columns.collect::<Result<Vec<_>>>()?;
    let key = |row| {
        let parts = columns.iter().zip(identity).map(|(column, name)| value(column, row, name));
        SeriesKey::new(parts.collect::<Result<Vec<_>>>()?)
    };
    (0..rows.num_rows()).map(key).collect()
}

/// The rows of each series, in the order in which they come.
pub fn rows_by_series(rows: &[RecordBatch], identity: &[&str]) -> Result<BTreeMap<SeriesKey, RecordBatch>> {
    let Some(first) = rows.first() else { return Ok(BTreeMap::new()) };
    let same = rows.iter().map(|rows| batch(&first.schema(), rows.columns().to_vec())).collect::<Result<Vec<_>>>()?;
    let rows = concat_batches(&first.schema(), &same).map_err(arrow)?;
    let mut places = BTreeMap::<SeriesKey, Vec<u64>>::new();
    for (row, series) in keys_of(&rows, identity)?.into_iter().enumerate() {
        places.entry(series).or_default().push(row as u64);
    }
    let take = |places: Vec<u64>| arrow_select::take::take_record_batch(&rows, &arrow_array::UInt64Array::from(places));
    places.into_iter().map(|(series, places)| Ok((series, take(places).map_err(arrow)?))).collect()
}

/// The newest time of any row in a version of a table and in some more files, by the bounds of the files.
pub async fn newest_time(catalog: &Catalog, table: &Table, more: &[DataFile]) -> Result<Option<i64>> {
    let spec = TableSpec::of(table.metadata())?;
    let time = spec.time.as_deref().ok_or_else(|| Error::invalid("the table has no time"))?;
    let id = table.metadata().current_schema().field_id_by_name(time).ok_or_else(|| missing(time))?;
    let live = catalog.live_files(table, table.metadata().current_snapshot()).await?;
    let mut newest = None;
    for file in live.iter().map(|file| file.entry.data_file()).chain(more) {
        // Without a bound it can be any time.
        let last = file.upper_bounds().get(&id).and_then(time_of).unwrap_or(i64::MAX);
        newest = newest.max(Some(last));
    }
    Ok(newest)
}

/// The times of rows, in the unit of their column.
pub fn times_of(rows: &RecordBatch, name: &str) -> Result<Vec<i64>> {
    let times = rows.column_by_name(name).ok_or_else(|| missing(name))?;
    (0..times.len()).map(|row| time_at(times, row).ok_or_else(|| missing(name))).collect()
}

/// The same without a copy if it can be.
pub fn time_values<'a>(rows: &'a RecordBatch, name: &str) -> Result<Cow<'a, [i64]>> {
    let times = rows.column_by_name(name).ok_or_else(|| missing(name))?;
    numbers_of(times).filter(|_| times.null_count() == 0).ok_or_else(|| missing(name))
}

/// One row with the identity of a series.
pub fn series_row(series: &SeriesKey, identity: &[&str], schema: &Schema) -> Result<RecordBatch> {
    let rows = rows_of(&[(series.clone(), None)], identity, schema)?;
    rows.project(&(0..identity.len()).collect::<Vec<_>>()).map_err(arrow)
}

/// Where each row is placed.
pub fn positions(rows: &RecordBatch, identity: &[&str], placement: &Placement) -> Result<Vec<u64>> {
    let mut places = Vec::with_capacity(rows.num_rows());
    if rows.num_rows() == 0 {
        return Ok(places);
    }
    let columns = identity.iter().map(|name| rows.column_by_name(name).cloned().ok_or_else(|| missing(name)));
    let columns = columns.collect::<Result<Vec<ArrayRef>>>()?;
    let mut known = HashMap::new();
    for run in partition(&columns).map_err(arrow)?.ranges() {
        let parts = columns.iter().zip(identity).map(|(column, name)| value(column, run.start, name));
        let series = SeriesKey::new(parts.collect::<Result<Vec<_>>>()?)?;
        let place = match known.get(&series) {
            Some(&place) => place,
            None => *known.entry(series.clone()).or_insert(placement.position(&series)?),
        };
        places.resize(run.end, place);
    }
    Ok(places)
}

pub(crate) fn value(column: &ArrayRef, row: usize, name: &str) -> Result<Component> {
    if column.is_null(row) {
        return Err(Error::invalid(format!("{name} is null: it is part of the identity")));
    }
    if let Some(column) = column.as_primitive_opt::<Int64Type>() {
        Ok(column.value(row).into())
    } else if let Some(column) = column.as_primitive_opt::<Int32Type>() {
        Ok(i64::from(column.value(row)).into())
    } else if let Some(column) = column.as_string_opt::<i32>() {
        Ok(column.value(row).into())
    } else {
        Err(Error::invalid(format!("{name} is {}: keys are integers or text", column.data_type())))
    }
}

/// One row for each series.
fn rows_of(series: &[(SeriesKey, Option<Arc<str>>)], identity: &[&str], schema: &Schema) -> Result<RecordBatch> {
    let columns = identity.iter().enumerate().map(|(at, name)| {
        let values = series.iter().map(|(series, _)| datum(column(schema, name)?, &series.components()[at]));
        let values = values.collect::<Result<Vec<_>>>()?;
        let numbers = || {
            values.iter().filter_map(|value| match value.literal() {
                PrimitiveLiteral::Int(value) => Some(i64::from(*value)),
                PrimitiveLiteral::Long(value) => Some(*value),
                _ => None,
            })
        };
        let column: ArrayRef = match column(schema, name)? {
            PrimitiveType::Int => Arc::new(Int32Array::from_iter_values(numbers().map(|value| value as i32))),
            PrimitiveType::Long => Arc::new(Int64Array::from_iter_values(numbers())),
            _ => Arc::new(StringArray::from_iter_values(values.iter().filter_map(|value| match value.literal() {
                PrimitiveLiteral::String(value) => Some(value.as_str()),
                _ => None,
            }))),
        };
        Ok((*name, column))
    });
    let mut columns = columns.collect::<Result<Vec<(&str, ArrayRef)>>>()?;
    let owners: StringArray = series.iter().map(|(_, owner)| owner.as_deref()).collect();
    columns.push((PRODUCER, Arc::new(owners)));
    RecordBatch::try_from_iter(columns).map_err(arrow)
}

/// A part of a key as a value of its column.
pub(crate) fn datum(kind: &PrimitiveType, value: &Component) -> Result<Datum> {
    match (kind, value) {
        (PrimitiveType::Long, Component::Int(value)) => Ok(Datum::long(*value)),
        (PrimitiveType::Int, Component::Int(value)) => {
            i32::try_from(*value).map(Datum::int).map_err(|_| Error::invalid(format!("{value} does not fit an int")))
        }
        (PrimitiveType::String, Component::Str(value)) => Ok(Datum::string(value)),
        _ => Err(Error::invalid(format!("{value:?} is no {kind}"))),
    }
}

/// The bytes of a file, and its first and last day by the bounds of its time.
fn days_of(file: &LiveFile, time: i32) -> Option<(u64, i64, i64)> {
    let day = |bound: &Datum| match (bound.data_type(), bound.literal()) {
        (PrimitiveType::Date, PrimitiveLiteral::Int(days)) => Some(i64::from(*days)),
        (PrimitiveType::Timestamp | PrimitiveType::Timestamptz, PrimitiveLiteral::Long(micros)) => {
            Some(micros.div_euclid(86_400_000_000))
        }
        (PrimitiveType::TimestampNs | PrimitiveType::TimestamptzNs, PrimitiveLiteral::Long(nanos)) => {
            Some(nanos.div_euclid(86_400_000_000_000))
        }
        _ => None,
    };
    let data = file.entry.data_file();
    let (first, last) = (data.lower_bounds().get(&time)?, data.upper_bounds().get(&time)?);
    Some((file.entry.file_size_in_bytes(), day(first)?, day(last)?))
}
