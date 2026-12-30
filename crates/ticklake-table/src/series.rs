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
use iceberg::transform::create_transform_function;
use ticklake_core::{Component, Error, Placement, Result, SeriesKey, Span};
use ticklake_iceberg::{
    Catalog, Change, Committed, Held, LIST_SUFFIX, LiveFile, Measured, Remove, iceberg, ours, typical_day, watermarks,
};
use ticklake_store::Ids;
use tokio::time::Instant;

use crate::bars::Bars;
use crate::encode::{batch, cores};
use crate::grid::{Input, numbers_of, time_at, time_of};
use crate::matrix::{self, Codec, Matrix, time_datum};
use crate::scan::{Batches, Calendar, Life, MatrixRead, Plan};
use crate::spec::{column, missing};
use crate::tail::{Data, FileRef, Piece, Selection, Tail, read_files};
use crate::write::{
    RowGroup, Seen, arrow, arrow_schema, conform, is_by_series, last_of, newest, partitions_of, stamp, write_as,
    write_in_order,
};
use crate::{Lookup, TableSpec, write};

/// The property of a table that names its list.
const LIST: &str = "ticklake.series-table";
/// So many small files of the list are written again as one.
const JOIN_AT: usize = 32;
/// Files of the list with so many rows are not small, and stay. So what a join costs does not grow with the table.
const LARGE_ROWS: u64 = 100_000;
/// If new series have at most so many values in one column, only those are looked up in the list, and not all of it.
const FEW_VALUES: usize = 64;
/// Writes between two looks at the size of partitions, after the first ones.
const TUNE_EVERY: usize = 64;
/// Answers of the list that are kept, and how many series each may have.
const ANSWERS: usize = 16;
const LARGE_ANSWER: usize = 1000;

/// The series that this process knows to be listed.
#[derive(Debug, Default)]
struct Known {
    /// The list that this is about. Another table may get the name of one that was dropped.
    list: Option<u128>,
    /// The snapshot of the list that was read last.
    snapshot: Option<i64>,
    /// The files of that snapshot. As long as they are all still there, only the others have something new.
    files: BTreeSet<String>,
    /// Each series, and the producer that writes it live, if there is one. Series are never taken out of the
    /// list, and only a `Claim` changes the producer.
    series: HashMap<SeriesKey, Option<Arc<str>>>,
    /// More that are listed. Nobody has looked whose they are.
    listed: HashSet<SeriesKey>,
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

/// The series that a snapshot of the list has for some values.
#[derive(Debug)]
struct Answer {
    snapshot: i64,
    asked: Vec<(String, Vec<Datum>)>,
    series: HashSet<SeriesKey>,
}

/// Keep it between writes: it remembers the series that are listed.
#[derive(Debug)]
pub struct SeriesTable {
    catalog: Catalog,
    ids: Ids,
    name: String,
    list: String,
    known: Mutex<Known>,
    /// The last ones. A read asks the same twice: for the nodes, and again for the table that it loads after them.
    answers: Mutex<Vec<Answer>>,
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
                let there = match catalog.load(&list).await {
                    Err(Error::NotFound(_)) => {
                        return Err(Error::AlreadyExists(format!(
                            "the files of a table {name} that was dropped: drop it again with its files to use the name"
                        )));
                    }
                    there => there?,
                };
                if TableSpec::of(there.metadata())? != list_spec {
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
            answers: Mutex::default(),
            listing: tokio::sync::Mutex::default(),
            writes: AtomicUsize::new(0),
            bars: tokio::sync::OnceCell::new(),
        }
    }

    fn known(&self) -> MutexGuard<'_, Known> {
        // Nothing in it is ever half done.
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Load the list of series, and forget what was known if it is another one now.
    async fn load_list(&self) -> Result<Table> {
        let list = self.catalog.load(&self.list).await?;
        let own = Some(list.metadata().uuid().as_u128());
        let mut known = self.known();
        if known.list != own {
            *known = Known { list: own, ..Known::default() };
        }
        drop(known);
        Ok(list)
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

    /// The numbers of the partitions of some rows, for `prepare_in_order`. `None` if rows of this table cannot go there.
    pub async fn partitions(&self, rows: &RecordBatch) -> Result<Option<Vec<u32>>> {
        let table = self.catalog.load(&self.name).await?;
        let metadata = table.metadata();
        if is_by_series(metadata)? { partitions_of(metadata, rows).map(Some) } else { Ok(None) }
    }

    /// The same for rows of one partition that are in the order of the table already.
    pub async fn prepare_in_order(&self, groups: Vec<RowGroup>) -> Result<Vec<FileRef>> {
        let table = self.catalog.load(&self.name).await?;
        let spec_id = table.metadata().default_partition_spec_id();
        let files = write_in_order(&table, &self.ids, groups).await?;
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
            let spec = TableSpec::of(table.metadata())?;
            self.join_list(&spec.identity(), table.metadata().current_schema()).await?;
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
            self.drop_listed(&identity, schema, &mut new).await?
        };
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
        if claim.is_none() {
            // Whose they are does not matter, so nobody needs the whole list.
            let _one = self.listing.lock().await;
            let list = self.drop_listed(&identity, schema, &mut new).await?;
            if !new.is_empty() {
                let rows: Vec<_> = new.iter().map(|series| (series.clone(), None)).collect();
                let add = write(&list, &self.ids, &rows_of(&rows, &identity, schema)?).await?;
                self.catalog.commit(&self.list, &Change { add, ..Change::default() }).await?;
                self.known().listed.extend(new);
                self.join_list(&identity, schema).await?;
            }
            return Ok(Vec::new());
        }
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

    /// Take those out of `new` that are listed. Only the part of the list is read that can have them. Returns the list.
    async fn drop_listed(&self, identity: &[&str], schema: &Schema, new: &mut HashSet<SeriesKey>) -> Result<Table> {
        let drop_known = |new: &mut HashSet<SeriesKey>| {
            let known = self.known();
            new.retain(|series| !known.listed.contains(series) && !known.series.contains_key(series));
        };
        let list = self.load_list().await?;
        drop_known(new);
        let snapshot = list.metadata().current_snapshot_id();
        if new.is_empty() || snapshot.is_none() || self.known().snapshot == snapshot {
            return Ok(list);
        }
        // The column in which they have the fewest values: the index, or the underlying.
        let values = |at: usize| {
            let mut found = BTreeSet::new();
            for series in new.iter() {
                found.insert(&series.components()[at]);
                if found.len() > FEW_VALUES {
                    return None;
                }
            }
            Some((found.len(), at, found))
        };
        let fewest = (0..identity.len()).filter_map(values).min_by_key(|(count, at, _)| (*count, *at));
        let Some((_, at, values)) = fewest else {
            let list = self.learn(identity, schema, false).await?;
            drop_known(new);
            return Ok(list);
        };
        let kind = column(schema, identity[at])?;
        let values = values.into_iter().map(|value| datum(kind, value)).collect::<Result<Vec<_>>>()?;
        let mut there = Vec::new();
        for batch in Lookup::default().with(identity[at], values).select(identity).read(&list).await? {
            there.extend(keys_of(&batch, identity)?.into_iter().filter(|series| new.contains(series)));
        }
        self.known().listed.extend(there);
        drop_known(new);
        Ok(list)
    }

    /// Join the small files of the list that are newer than its last large one, if there are many. Between two files that are
    /// joined there is none that stays: of two producers of a key the newer one counts, and so they keep their order.
    async fn join_list(&self, identity: &[&str], schema: &Schema) -> Result<()> {
        let list = self.catalog.load(&self.list).await?;
        let mut files = self.catalog.live_files(&list, list.metadata().current_snapshot()).await?;
        files.sort_by_cached_key(|file| {
            (std::cmp::Reverse(file.entry.sequence_number()), file.entry.file_path().to_owned())
        });
        let small = files.iter().take_while(|file| file.entry.data_file().record_count() < LARGE_ROWS);
        let small: Vec<_> = small.collect();
        if small.len() < JOIN_AT {
            return Ok(());
        }
        let sequence = small.first().and_then(|file| file.entry.sequence_number());
        let paths: BTreeSet<String> = small.iter().map(|file| file.entry.file_path().to_owned()).collect();
        let (batches, _) = read_in_order(&list, &Lookup::default(), Some(&paths)).await?;
        let mut series = HashMap::new();
        for batch in batches {
            last_owners(&batch, identity, &mut series)?;
        }
        let mut all: Vec<_> = series.into_iter().collect();
        all.sort_unstable();
        let add = write(&list, &self.ids, &rows_of(&all, identity, schema)?).await?;
        // As old as what it joins: a claim that comes meanwhile is newer.
        let change = Change { add, remove: Remove::Files(paths), sequence, ..Change::default() };
        match self.catalog.commit(&self.list, &change).await {
            Ok(_) | Err(Error::Outdated(_)) => Ok(()), // or another process has joined them
            Err(error) => Err(error),
        }
    }

    /// Read the list if it has changed, and join its files if there are many.
    async fn refresh(&self, identity: &[&str], schema: &Schema) -> Result<Table> {
        self.learn(identity, schema, true).await
    }

    async fn learn(&self, identity: &[&str], schema: &Schema, join: bool) -> Result<Table> {
        loop {
            let list = self.load_list().await?;
            let snapshot = list.metadata().current_snapshot_id();
            let (before, old) = {
                let known = self.known();
                (known.snapshot, known.files.clone())
            };
            if before == snapshot && snapshot.is_some() {
                return Ok(list);
            }
            let mut tasks = tasks_of(&list, &Lookup::default()).await?;
            let files: BTreeSet<String> = tasks.iter().map(|task| task.data_file_path().to_owned()).collect();
            // Files that come are newer than all that were there. Only a join takes some away, and what it writes is as old as
            // they were: then everything is read again.
            let goes_on = before.is_some() && old.is_subset(&files);
            if goes_on {
                tasks.retain(|task| !old.contains(task.data_file_path()));
            }
            let mut found = HashMap::new();
            for batch in read_by_commit(&list, tasks).await? {
                last_owners(&batch, identity, &mut found)?;
            }
            if join && files.len() >= JOIN_AT {
                self.join_list(identity, schema).await?;
            }
            let mut known = self.known();
            if !goes_on {
                known.series.clear();
            } else if known.snapshot != before {
                continue; // it was forgotten, or somebody else has learned more
            }
            for (series, owner) in found {
                match owner {
                    // A bulk write names nobody, and takes nothing away.
                    None => drop(known.series.entry(series).or_default()),
                    Some(owner) => drop(known.series.insert(series, Some(owner).filter(|owner| &**owner != NOBODY))),
                }
            }
            (known.snapshot, known.files) = (snapshot, files);
            drop(known);
            return Ok(list);
        }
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
        let asked = identity.iter().filter_map(|name| Some(((*name).to_owned(), lookup.values(name)?.to_vec())));
        let asked: Vec<(String, Vec<Datum>)> = asked.collect();
        let list = self.catalog.load(&self.list).await?;
        let snapshot = list.metadata().current_snapshot_id();
        let answers = || self.answers.lock().unwrap_or_else(PoisonError::into_inner);
        let same = |answer: &&Answer| Some(answer.snapshot) == snapshot && answer.asked == asked;
        if let Some(known) = answers().iter().find(same) {
            return Ok(Some(known.series.clone()));
        }
        let ask = asked.iter().fold(Lookup::default(), |ask, (name, values)| ask.with(name, values.iter().cloned()));
        let mut series = HashSet::new();
        for batch in ask.read(&list).await? {
            series.extend(series_of(&batch, &identity)?);
        }
        if let Some(snapshot) = snapshot.filter(|_| series.len() <= LARGE_ANSWER) {
            let mut answers = answers();
            if answers.len() >= ANSWERS {
                answers.remove(0);
            }
            answers.push(Answer { snapshot, asked, series: series.clone() });
        }
        Ok(Some(series))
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
        Ok(self.aim(lookup).await?.1)
    }

    /// The same, with the spec of the table, which it needs anyway.
    pub async fn aim(&self, lookup: &Lookup) -> Result<(TableSpec, Vec<Span>)> {
        let spec = TableSpec::of(self.catalog.load(&self.name).await?.metadata())?;
        let spans = match self.locate(&spec, lookup).await? {
            None => lookup.spans(&spec)?,
            Some(series) => {
                let placement = spec.placement()?;
                let places = series.iter().map(|series| placement.position(series)).collect::<Result<BTreeSet<_>>>()?;
                places.into_iter().map(|place| Span::new(place, place)).collect::<Result<_>>()?
            }
        };
        Ok((spec, spans))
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
            Some(table) if spec.unique => read_in_order(table, &lookup, None).await?.0,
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

    /// Dense grids over a calendar, batch after batch. See `MatrixRead`.
    pub async fn iter_matrix(&self, scan: MatrixRead) -> Result<Batches> {
        self.iter_matrix_with(scan, &Tail::default()).await
    }

    /// The same, together with a tail that was taken before.
    pub async fn iter_matrix_with(&self, scan: MatrixRead, tail: &Tail) -> Result<Batches> {
        self.iter_matrix_table(self.catalog.load(&self.name).await?, scan, tail).await
    }

    /// Scan a version of this table that was loaded before.
    pub async fn iter_matrix_table(&self, table: Table, scan: MatrixRead, tail: &Tail) -> Result<Batches> {
        Batches::new(self.plan(table, &scan, tail).await?, scan.size, scan.overlap, scan.prefetch)
    }

    async fn plan(&self, table: Table, scan: &MatrixRead, tail: &Tail) -> Result<Plan> {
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
        let asked = Asked::new(schema, &identity, &columns, (id(time)?, &times, unit));
        let wanted = |held: &[Held]| held.iter().all(|one| asked.may_be_in(one));
        let (files, row_deletes) = self.catalog.live_files_in(&table, metadata.current_snapshot(), wanted).await?;
        if row_deletes {
            return Err(Error::invalid(format!("{} has deletes of single rows: compact it first", self.name)));
        }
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
            names: names.into(),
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

/// The rows of a table, one commit after another, so that newer ones come later. And of how many files. With `only`, of these.
async fn read_in_order(
    table: &Table,
    lookup: &Lookup,
    only: Option<&BTreeSet<String>>,
) -> Result<(Vec<RecordBatch>, usize)> {
    let mut tasks = tasks_of(table, lookup).await?;
    tasks.retain(|task| only.is_none_or(|only| only.contains(task.data_file_path())));
    let count = tasks.len();
    Ok((read_by_commit(table, tasks).await?, count))
}

async fn tasks_of(table: &Table, lookup: &Lookup) -> Result<Vec<FileScanTask>> {
    lookup.scan(table)?.plan_files().await.map_err(ours)?.try_collect().await.map_err(ours)
}

/// The rows of files, those of the oldest commit first.
async fn read_by_commit(table: &Table, tasks: Vec<FileScanTask>) -> Result<Vec<RecordBatch>> {
    let mut by_commit = BTreeMap::<Option<i64>, Vec<_>>::new();
    for task in tasks {
        by_commit.entry(task.data_sequence_number()).or_default().push(task);
    }
    let mut found = Vec::new();
    for tasks in by_commit.into_values() {
        found.extend(read_tasks(table, tasks).await?);
    }
    Ok(found)
}

/// The last producer that rows of the list name for each series, or `NOBODY` if it was taken from it. A bulk write lists series
/// without one, and takes none away.
fn last_owners(rows: &RecordBatch, identity: &[&str], series: &mut HashMap<SeriesKey, Option<Arc<str>>>) -> Result<()> {
    let owners = rows.column_by_name(PRODUCER).ok_or_else(|| missing(PRODUCER))?;
    let owners = owners.as_string_opt::<i32>().ok_or_else(|| missing(PRODUCER))?;
    for (key, owner) in keys_of(rows, identity)?.into_iter().zip(owners) {
        let known = series.entry(key).or_default();
        if let Some(owner) = owner {
            *known = Some(owner.into());
        }
    }
    Ok(())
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

/// What a scan asks for, as far as partitions can tell whether they have it.
struct Asked {
    /// For each column of the identity, its values if they are few.
    few: HashMap<i32, Vec<Datum>>,
    /// The id of the time, and its first and last value.
    time: (i32, Option<(Datum, Datum)>),
}

impl Asked {
    fn new(
        schema: &Schema,
        identity: &[&str],
        series: &[(SeriesKey, u32)],
        (time, times, unit): (i32, &[i64], i64),
    ) -> Self {
        let few = identity.iter().enumerate().filter_map(|(at, name)| {
            let mut values = BTreeSet::new();
            for (series, _) in series {
                values.insert(&series.components()[at]);
                if values.len() > FEW_VALUES {
                    return None;
                }
            }
            let kind = column(schema, name).ok()?;
            let values = values.into_iter().map(|value| datum(kind, value).ok()).collect::<Option<Vec<_>>>()?;
            Some((schema.field_id_by_name(name)?, values))
        });
        let bounds = || {
            let kind = column(schema, schema.name_by_field_id(time)?).ok()?;
            let end = times.last()?.checked_add(1)?.checked_mul(unit)?;
            let first = times.first()?.checked_mul(unit)?;
            Some((time_datum(kind, first).ok()?, time_datum(kind, end - 1).ok()?))
        };
        Self { few: few.collect(), time: (time, bounds()) }
    }

    /// False only if it is sure.
    fn may_be_in(&self, held: &Held) -> bool {
        use Transform::{Day, Hour, Identity, Month, Year};
        let Ok(transform) = create_transform_function(&held.by) else { return true };
        let of = |value: &Datum| Some(transform.transform_literal(value).ok()??.literal().clone());
        let (low, high) = &held.range;
        if held.source_id == self.time.0 {
            // The other transforms do not keep the order of times.
            let ordered = matches!(held.by, Identity | Year | Month | Day | Hour);
            let Some((first, last)) = self.time.1.as_ref().filter(|_| ordered) else { return true };
            let (Some(first), Some(last)) = (of(first), of(last)) else { return true };
            return !(last < *low || first > *high);
        }
        let Some(values) = self.few.get(&held.source_id) else { return true };
        values.iter().any(|value| of(value).is_none_or(|value| !(value < *low || value > *high)))
    }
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
